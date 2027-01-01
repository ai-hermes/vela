package store

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type AdmissionSuspended struct{ Scope string }

func (e *AdmissionSuspended) Error() string { return "request admission is suspended" }

var (
	ErrEmergencyRetryNotAllowed    = errors.New("aggregate is not in emergency_failed state")
	ErrEmergencyRecoveryNotAllowed = errors.New("aggregate is not in a recoverable emergency state")
	ErrEmergencyLeaseActive        = errors.New("emergency stop lease is still active")
)

type EmergencySwitch struct {
	SuspendedAt      *time.Time `json:"suspendedAt"`
	Changed          bool       `json:"changed"`
	AffectedRequests int64      `json:"affectedRequests"`
}

type EmergencyForceResetResult struct {
	Record             domain.AggregateBindingRecord
	PreviousBinding    domain.Binding
	PreviousGeneration int
	AffectedRequests   int64
	ActorStopped       bool
	OrphanTracked      bool
}

// EmergencyOrphanActor is an immutable old binding persisted by emergency
// force_reset so the worker can keep deleting it by pinned UID after the
// aggregate has moved to a new generation.
type EmergencyOrphanActor struct {
	BindingID    uuid.UUID
	TenantID     string
	AgentID      uuid.UUID
	AggregateID  string
	ClusterID    string
	Atespace     string
	ActorName    string
	ActorUID     string
	AttemptCount int
	LastError    string
}

// EmergencyOrphanClaim pins one orphan cleanup attempt to a worker lease.
type EmergencyOrphanClaim struct {
	Orphan EmergencyOrphanActor
	Owner  string
}

func lockEmergencyScope(ctx context.Context, tx pgx.Tx, tenantID string, exclusive bool) error {
	key := "emergency:global"
	if tenantID != "" {
		key = "emergency:tenant:" + tenantID
	}
	query := "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"
	if exclusive {
		query = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
	}
	if _, err := tx.Exec(ctx, query, key); err != nil {
		return fmt.Errorf("lock emergency scope: %w", err)
	}
	return nil
}

// Take the gates in global -> tenant order and hold them until the insert
// commits. Switch transactions take the matching exclusive gate before setting
// their cutoff, so every admitted request is either covered or rejected.
func lockEmergencyAdmission(ctx context.Context, tx pgx.Tx, tenantID string) error {
	if err := lockEmergencyScope(ctx, tx, "", false); err != nil {
		return err
	}
	return lockEmergencyScope(ctx, tx, tenantID, false)
}

func checkEmergencyAdmission(ctx context.Context, conn db.DBTX, tenantID string) error {
	var global, tenant bool
	err := conn.QueryRow(ctx, `SELECT g.suspended_at IS NOT NULL, t.suspended_at IS NOT NULL
		FROM vela.global_kill_switch g CROSS JOIN vela.tenants t WHERE t.id = $1`, tenantID).Scan(&global, &tenant)
	if err != nil {
		return fmt.Errorf("read emergency switch: %w", err)
	}
	if global {
		return &AdmissionSuspended{Scope: "global"}
	}
	if tenant {
		return &AdmissionSuspended{Scope: "tenant"}
	}
	return nil
}

func (s *Store) CheckEmergencyAdmission(ctx context.Context, tenantID string) error {
	return checkEmergencyAdmission(ctx, s.pool, tenantID)
}

// A clear releases admission while the cutoff stays durable until a subsequent
// suspension. The canceler can finish batches after a clear or worker restart.
func (s *Store) SetEmergencySwitch(ctx context.Context, tenantID string, enable bool, reason, operator string) (result EmergencySwitch, err error) {
	event := emergencySwitchAuditEvent(tenantID, enable)
	attributable := tenantID == ""
	if s.businessAudit {
		defer func() {
			s.recordEmergencyAdminFailure(ctx, tenantID, event, operator, attributable, err, emergencyAdminAuditAttrs(reason))
		}()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := lockEmergencyScope(ctx, tx, tenantID, true); err != nil {
		return result, err
	}
	target := "vela.global_kill_switch WHERE singleton AND $1 = ''"
	if tenantID != "" {
		target = "vela.tenants WHERE id = $1"
	}
	// Both target clauses are fixed SQL. Values are bound separately.
	if err := tx.QueryRow(ctx, "SELECT suspended_at FROM "+target, tenantID).Scan(&result.SuspendedAt); err != nil {
		return result, fmt.Errorf("read emergency switch: %w", err)
	}
	attributable = true
	result.Changed = enable != (result.SuspendedAt != nil)
	if result.Changed {
		var suspendedReason, suspendedBy *string
		if enable {
			var now time.Time
			if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
				return result, fmt.Errorf("read emergency cutoff: %w", err)
			}
			result.SuspendedAt = &now
			suspendedReason, suspendedBy = &reason, &operator
		} else {
			result.SuspendedAt = nil
		}
		update := `UPDATE vela.global_kill_switch SET suspended_at = $2, suspended_reason = $3,
			suspended_by = $4, kill_cutoff = COALESCE($2, kill_cutoff) WHERE singleton AND $1 = ''`
		if tenantID != "" {
			update = `UPDATE vela.tenants SET suspended_at = $2, suspended_reason = $3,
				suspended_by = $4, kill_cutoff = COALESCE($2, kill_cutoff) WHERE id = $1`
		}
		if _, err := tx.Exec(ctx, update, tenantID, result.SuspendedAt, suspendedReason, suspendedBy); err != nil {
			return result, fmt.Errorf("update emergency switch: %w", err)
		}
		if enable {
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM vela.agent_requests
				WHERE ($1 = '' OR tenant_id = $1) AND status IN ('queued', 'admitted')`, tenantID).Scan(&result.AffectedRequests); err != nil {
				return result, fmt.Errorf("count emergency requests: %w", err)
			}
		}
	}
	if s.businessAudit {
		attrs := emergencyAdminAuditAttrs(reason)
		attrs["changed"], attrs["affectedRequests"] = result.Changed, result.AffectedRequests
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, event, audit.ResultSuccess, operator, attrs); err != nil {
			return result, err
		}
	}
	return result, s.commitEmergencyAudit(ctx, tx, event)
}

func emergencyCancellationPending(ctx context.Context, conn db.DBTX, tenantID string, createdAt time.Time) (bool, error) {
	var covered bool
	err := conn.QueryRow(ctx, `SELECT COALESCE($2 <= GREATEST(g.kill_cutoff, t.kill_cutoff), false)
		FROM vela.global_kill_switch g CROSS JOIN vela.tenants t WHERE t.id = $1`, tenantID, createdAt).Scan(&covered)
	return covered, err
}

func (s *Store) EmergencyCancellationPending(ctx context.Context, request domain.Request) (bool, error) {
	return emergencyCancellationPending(ctx, s.pool, request.TenantID, request.CreatedAt)
}

// BeginEmergencyAwareDispatch records that a dedicated runtime may receive a
// submit even if cancellation settles the queued row before the RPC returns.
func (s *Store) BeginEmergencyAwareDispatch(ctx context.Context, request domain.Request, dedicated bool) (bool, error) {
	if !dedicated {
		covered, err := emergencyCancellationPending(ctx, s.pool, request.TenantID, request.CreatedAt)
		return !covered, err
	}
	rows, err := s.pool.Exec(ctx, `UPDATE vela.agent_requests r SET dedicated_dispatch_started = true
		FROM vela.tenants t CROSS JOIN vela.global_kill_switch g
		WHERE r.id = $1 AND t.id = r.tenant_id AND r.status = 'queued' AND r.cancel_requested_at IS NULL
		AND COALESCE(r.created_at > GREATEST(g.kill_cutoff, t.kill_cutoff), true)`, request.ID)
	return rows.RowsAffected() == 1, err
}

func (s *Store) CancelEmergencyRequests(ctx context.Context, batch int) error {
	_, err := s.pool.Exec(ctx, `WITH due AS (
		SELECT r.id FROM vela.agent_requests r JOIN vela.tenants t ON t.id = r.tenant_id
		CROSS JOIN vela.global_kill_switch g
		WHERE r.status IN ('queued', 'admitted') AND r.cancel_requested_at IS NULL AND r.created_at <= GREATEST(g.kill_cutoff, t.kill_cutoff)
		ORDER BY r.created_at, r.id LIMIT $1 FOR UPDATE OF r SKIP LOCKED
	) UPDATE vela.agent_requests r SET cancel_requested_at = clock_timestamp(),
		cancel_reason = 'emergency_stop', updated_at = clock_timestamp() FROM due WHERE r.id = due.id`, batch)
	if err != nil {
		return fmt.Errorf("mark emergency cancel intents: %w", err)
	}
	return nil
}

// An unconfirmed cancel or submit can leave live work after local settlement.
const emergencyStopDue = `EXISTS (
	SELECT 1 FROM vela.agent_requests r
	JOIN vela.tenants t ON t.id = r.tenant_id CROSS JOIN vela.global_kill_switch g
	CROSS JOIN LATERAL (SELECT LEAST(g.suspended_at, t.suspended_at) AS since) e
	WHERE r.binding_id = a.active_binding_id AND r.created_at <= e.since
	  AND e.since <= statement_timestamp() - ($2::bigint * interval '1 microsecond')
	  AND ((r.actor_submission_id IS NOT NULL AND (
	      (r.status = 'admitted' AND r.harvest_state IS DISTINCT FROM 'pending')
	      OR (r.status = 'failed' AND r.last_error = 'cancel_unconfirmed' AND r.updated_at >= e.since)
	    )) OR (r.dedicated_dispatch_started AND r.actor_submission_id IS NULL
	      AND (r.status = 'queued' OR (r.status = 'failed' AND r.updated_at >= e.since))))
)`

const ordinaryEmergencyStates = `a.state IN ('active', 'suspended', 'suspending', 'provisioning', 'deleting', 'config_switching')`
const expiredEmergencyLease = `a.state = 'emergency_stopping' AND a.lease_expires_at <= clock_timestamp()`
const pinnedEmergencyActor = ` JOIN vela.actor_bindings b ON b.id = a.active_binding_id
		AND b.tenant_id = a.tenant_id AND b.agent_id = a.agent_id AND b.aggregate_id = a.aggregate_id
		AND b.actor_uid <> ''`

func (s *Store) ListEmergencyStops(ctx context.Context, after uuid.UUID, grace time.Duration, limit int) ([]domain.AggregateBindingRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT a.tenant_id, a.agent_id, a.aggregate_id, a.active_binding_id
		FROM vela.aggregate_bindings a `+pinnedEmergencyActor+` WHERE a.active_binding_id > $1
		AND ((`+expiredEmergencyLease+`)
		OR (`+ordinaryEmergencyStates+`
		AND (EXISTS (SELECT 1 FROM vela.tenants WHERE suspended_at IS NOT NULL)
		  OR EXISTS (SELECT 1 FROM vela.global_kill_switch WHERE suspended_at IS NOT NULL))
		AND `+emergencyStopDue+`))
		ORDER BY a.active_binding_id LIMIT $3`, after, grace.Microseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list emergency Actor stops: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.AggregateBindingRecord, error) {
		var record domain.AggregateBindingRecord
		err := row.Scan(&record.TenantID, &record.AgentID, &record.AggregateID, &record.ActiveBindingID)
		return record, err
	})
}

// ClaimEmergencyStop fences the old generation before any delete RPC can start.
// Expired attempts keep the fence and can be retried even after a switch clear.
func (s *Store) ClaimEmergencyStop(ctx context.Context, candidate domain.AggregateBindingRecord, grace, lease time.Duration) (*domain.EmergencyStopClaim, error) {
	if candidate.ActiveBindingID == nil {
		return nil, nil
	}
	micros, err := leaseMicros(lease)
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var state string
	var generation int
	err = tx.QueryRow(ctx, `SELECT a.state, a.generation FROM vela.aggregate_bindings a `+pinnedEmergencyActor+`
		WHERE a.tenant_id = $1 AND a.agent_id = $2 AND a.aggregate_id = $3 AND a.active_binding_id = $4
		AND (`+ordinaryEmergencyStates+` OR (`+expiredEmergencyLease+`))
		FOR NO KEY UPDATE OF a SKIP LOCKED`,
		candidate.TenantID, candidate.AgentID, candidate.AggregateID, candidate.ActiveBindingID).Scan(&state, &generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lock emergency aggregate: %w", err)
	}
	if state != "emergency_stopping" {
		if err := lockEmergencyAdmission(ctx, tx, candidate.TenantID); err != nil {
			return nil, err
		}
		var due bool
		err = tx.QueryRow(ctx, `SELECT `+emergencyStopDue+` FROM vela.aggregate_bindings a
			WHERE a.active_binding_id = $1`, candidate.ActiveBindingID, grace.Microseconds()).Scan(&due)
		if err != nil || !due {
			return nil, err
		}
	}
	binding, err := s.queries.WithTx(tx).GetBinding(ctx, *candidate.ActiveBindingID)
	if err != nil {
		return nil, fmt.Errorf("load emergency Actor binding: %w", err)
	}
	claim := &domain.EmergencyStopClaim{
		Binding: bindingFromDB(binding), Generation: generation, Owner: uuid.NewString(),
	}
	if claim.Binding.AggregateID != candidate.AggregateID || claim.Binding.ActorUID == "" {
		return nil, errors.New("emergency stop requires a dedicated binding with an Actor UID")
	}
	if err := tx.QueryRow(ctx, `UPDATE vela.aggregate_bindings SET state = 'emergency_stopping',
		lease_owner = $5, lease_expires_at = clock_timestamp() + ($6::bigint * interval '1 microsecond'),
		config_fence_epoch = config_fence_epoch + 1,
		switch_kind = NULL, switch_phase = NULL, config_prepared_epoch = NULL, updated_at = clock_timestamp()
		WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3 AND active_binding_id = $4
		RETURNING config_fence_epoch`,
		candidate.TenantID, candidate.AgentID, candidate.AggregateID, candidate.ActiveBindingID, claim.Owner, micros).Scan(&claim.FenceEpoch); err != nil {
		return nil, fmt.Errorf("persist emergency stop claim: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit emergency stop claim: %w", err)
	}
	return claim, nil
}

func (s *Store) CheckEmergencyStopLease(ctx context.Context, claim domain.EmergencyStopClaim) error {
	current, err := emergencyStopLeaseCurrent(ctx, s.pool, claim)
	if err == nil && !current {
		return domain.ErrAggregateStateChanged
	}
	return err
}

func emergencyStopLeaseCurrent(ctx context.Context, conn db.DBTX, claim domain.EmergencyStopClaim) (bool, error) {
	var current bool
	err := conn.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM vela.aggregate_bindings a `+pinnedEmergencyActor+`
		WHERE a.active_binding_id = $1 AND a.lease_owner = $2 AND a.config_fence_epoch = $3
		  AND a.generation = $4 AND b.actor_uid = $5 AND a.state = 'emergency_stopping'
		  AND a.lease_expires_at > clock_timestamp())`, claim.Binding.ID, claim.Owner, claim.FenceEpoch, claim.Generation, claim.Binding.ActorUID).Scan(&current)
	return current, err
}

// RecordEmergencyStopFailure persists a failed DeleteActor attempt while the
// caller still owns the claim. Reaching either threshold moves the binding to
// emergency_failed and clears the lease so the row is no longer auto-claimed.
func (s *Store) RecordEmergencyStopFailure(ctx context.Context, claim domain.EmergencyStopClaim, message string, maxFailures int, maxFailureAge time.Duration) (bool, error) {
	message = boundedEmergencyStopError(message)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	binding := claim.Binding
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: binding.AggregateID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load emergency aggregate: %w", err)
	}
	if current, err := emergencyStopLeaseCurrent(ctx, tx, claim); err != nil || !current {
		return false, err
	}
	if s.businessAudit {
		// The same lease can survive a failed delete and a retry of its settlement.
		var recorded bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM vela.audit_outbox WHERE source_id = $1)`,
			emergencyAttemptSource(binding.ID, claim.Owner)).Scan(&recorded); err != nil {
			s.reportBusinessAuditFailure(emergencyStopAuditEvent)
			return false, err
		}
		if recorded {
			return false, nil
		}
	}
	var failures int
	var firstFailed pgtype.Timestamptz
	if err := tx.QueryRow(ctx, `SELECT emergency_stop_failures, emergency_stop_first_failed_at
		FROM vela.aggregate_bindings
		WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3`,
		binding.TenantID, binding.AgentID, binding.AggregateID).Scan(&failures, &firstFailed); err != nil {
		return false, fmt.Errorf("read emergency stop failures: %w", err)
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return false, fmt.Errorf("read emergency stop failure clock: %w", err)
	}
	failures++
	firstFailedAt := now
	if firstFailed.Valid {
		firstFailedAt = firstFailed.Time
	}
	reached := (maxFailures > 0 && failures >= maxFailures) ||
		(maxFailureAge > 0 && now.Sub(firstFailedAt) >= maxFailureAge)
	nextState := "emergency_stopping"
	var leaseOwner *string
	var leaseExpires *time.Time
	if reached {
		nextState = "emergency_failed"
	} else {
		if row.LeaseOwner.Valid {
			value := row.LeaseOwner.String
			leaseOwner = &value
		}
		if row.LeaseExpiresAt.Valid {
			value := row.LeaseExpiresAt.Time
			leaseExpires = &value
		}
	}
	updated, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings
		SET emergency_stop_failures = $1,
		    emergency_stop_first_failed_at = $2,
		    last_error = $3,
		    state = $4,
		    lease_owner = $5,
		    lease_expires_at = $6,
		    updated_at = $7
		WHERE tenant_id = $8 AND agent_id = $9 AND aggregate_id = $10
		  AND active_binding_id = $11 AND state = 'emergency_stopping'
		  AND lease_owner = $12 AND generation = $13 AND config_fence_epoch = $14
		  AND lease_expires_at > clock_timestamp()`,
		failures, firstFailedAt, message, nextState, leaseOwner, leaseExpires, now,
		binding.TenantID, binding.AgentID, binding.AggregateID, binding.ID, claim.Owner, claim.Generation, claim.FenceEpoch)
	if err != nil {
		return false, fmt.Errorf("record emergency stop failure: %w", err)
	}
	if updated.RowsAffected() != 1 {
		return false, nil
	}
	if s.businessAudit {
		attrs := map[string]any{"state": nextState}
		if err := s.enqueueEmergencyAttempt(ctx, tx, binding, claim.Owner, "stop", audit.ResultFailure, attrs); err != nil {
			return false, err
		}
	}
	if err := s.commitEmergencyAudit(ctx, tx, emergencyStopAuditEvent); err != nil {
		return false, fmt.Errorf("commit emergency stop failure: %w", err)
	}
	return reached, nil
}

// RetryEmergencyStop makes an emergency_failed binding immediately claimable
// again. The existing generation and pinned binding remain fenced.
func (s *Store) RetryEmergencyStop(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, operator, reason string) (err error) {
	var attributable bool
	var attrs map[string]any
	if s.businessAudit {
		attrs = emergencyRecoveryAuditAttrs(agentID, aggregateID, "retry", reason)
		defer func() {
			s.recordEmergencyAdminFailure(ctx, tenantID, emergencyStopAuditEvent, operator, attributable, err, attrs)
		}()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return err
	}
	attributable = true
	if s.businessAudit && row.ActiveBindingID.Valid {
		attrs["binding_id"] = row.ActiveBindingID.UUID
	}
	if row.State != "emergency_failed" {
		return ErrEmergencyRetryNotAllowed
	}
	owner := "admin-retry:" + uuid.NewString()
	updated, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings
		SET state = 'emergency_stopping',
		    emergency_stop_failures = 0,
		    emergency_stop_first_failed_at = NULL,
		    last_error = NULL,
		    lease_owner = $4,
		    lease_expires_at = clock_timestamp(),
		    updated_at = clock_timestamp()
		WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
		  AND state = 'emergency_failed'`,
		tenantID, agentID, aggregateID, owner)
	if err != nil {
		return fmt.Errorf("retry emergency stop: %w", err)
	}
	if updated.RowsAffected() != 1 {
		return ErrEmergencyRetryNotAllowed
	}
	if s.businessAudit {
		attrs["affectedRequests"] = int64(0)
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, emergencyStopAuditEvent, audit.ResultSuccess, operator, attrs); err != nil {
			return err
		}
	}
	return s.commitEmergencyAudit(ctx, tx, emergencyStopAuditEvent)
}

// ForceResetEmergencyAggregate fences off an emergency_failed binding, or an
// emergency_stopping binding whose lease has expired, without waiting for
// DeleteActor. Rotating the generation makes any surviving old Actor
// unreachable by the next request, and the same transaction persists the old
// binding so the worker keeps retrying deletion by pinned UID.
func (s *Store) ForceResetEmergencyAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, operator, reason string) (result EmergencyForceResetResult, err error) {
	const event = "aggregate.reset"
	var attributable bool
	var attrs map[string]any
	if s.businessAudit {
		attrs = emergencyRecoveryAuditAttrs(agentID, aggregateID, "force_reset", reason)
		defer func() {
			s.recordEmergencyAdminFailure(ctx, tenantID, event, operator, attributable, err, attrs)
		}()
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return result, err
	}
	attributable = true
	if s.businessAudit && row.ActiveBindingID.Valid {
		attrs["binding_id"] = row.ActiveBindingID.UUID
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return result, fmt.Errorf("read emergency recovery clock: %w", err)
	}
	switch row.State {
	case "emergency_failed":
	case "emergency_stopping":
		if row.LeaseExpiresAt.Valid && row.LeaseExpiresAt.Time.After(now) {
			return result, ErrEmergencyLeaseActive
		}
	default:
		return result, ErrEmergencyRecoveryNotAllowed
	}
	if !row.ActiveBindingID.Valid {
		return result, fmt.Errorf("emergency force reset requires an active binding: %w", ErrEmergencyRecoveryNotAllowed)
	}
	binding, err := q.GetBinding(ctx, row.ActiveBindingID.UUID)
	if err != nil {
		return result, fmt.Errorf("load emergency reset Actor binding: %w", err)
	}
	previousBinding := bindingFromDB(binding)
	if s.businessAudit {
		addEmergencyBindingEvidence(attrs, previousBinding)
	}
	if previousBinding.ActorUID == "" || previousBinding.AggregateID != aggregateID {
		return result, fmt.Errorf("emergency force reset requires a dedicated binding with an Actor UID: %w", ErrEmergencyRecoveryNotAllowed)
	}
	previousGeneration := int(row.Generation)
	updated, settled, quotaCharged, err := s.resetAggregateBindingTx(ctx, tx, q, row, "aggregate_reset", "aggregate reset")
	if err != nil {
		return result, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO vela.emergency_orphan_actors
		(binding_id, tenant_id, agent_id, aggregate_id, cluster_id, atespace, actor_name, actor_uid)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		previousBinding.ID, previousBinding.TenantID, previousBinding.AgentID, previousBinding.AggregateID,
		previousBinding.ClusterID, previousBinding.Atespace, previousBinding.ActorName, previousBinding.ActorUID); err != nil {
		return result, fmt.Errorf("track emergency orphan Actor: %w", err)
	}
	if s.businessAudit {
		attrs := maps.Clone(attrs)
		attrs["affectedRequests"] = settled
		attrs["previous_actor_name"], attrs["actor_name"] = previousBinding.ActorName, updated.DesiredActorName
		attrs["actor_stopped"], attrs["orphan_tracked"], attrs["generation"] = false, true, updated.Generation
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, event, audit.ResultSuccess, operator, attrs); err != nil {
			return result, err
		}
	}
	if err := s.commitEmergencyAudit(ctx, tx, event); err != nil {
		return result, err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	result.Record = updated
	result.PreviousBinding = previousBinding
	result.PreviousGeneration = previousGeneration
	result.AffectedRequests = settled
	result.ActorStopped = false
	result.OrphanTracked = true
	return result, nil
}

// ClaimDueEmergencyOrphans leases due force-reset orphan rows. The RPC is
// always executed after this transaction commits.
func (s *Store) ClaimDueEmergencyOrphans(ctx context.Context, owner string, lease time.Duration, limit int) ([]EmergencyOrphanClaim, error) {
	if limit <= 0 {
		limit = 20
	}
	micros, err := leaseMicros(lease)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `WITH due AS (
			SELECT binding_id FROM vela.emergency_orphan_actors
			WHERE next_attempt_at <= statement_timestamp()
			  AND (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())
			ORDER BY next_attempt_at, binding_id
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE vela.emergency_orphan_actors o
			SET lease_owner = $1,
			    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 microsecond'),
			    updated_at = clock_timestamp()
			FROM due
			WHERE o.binding_id = due.binding_id
			RETURNING o.binding_id, o.tenant_id, o.agent_id, o.aggregate_id, o.cluster_id,
			          o.atespace, o.actor_name, o.actor_uid, o.attempt_count,
			          COALESCE(o.last_error, '') AS last_error
		)
		SELECT binding_id, tenant_id, agent_id, aggregate_id, cluster_id,
		       atespace, actor_name, actor_uid, attempt_count, last_error
		FROM claimed ORDER BY binding_id`, owner, micros, limit)
	if err != nil {
		return nil, fmt.Errorf("claim due emergency orphan Actors: %w", err)
	}
	defer rows.Close()
	claims := make([]EmergencyOrphanClaim, 0, limit)
	for rows.Next() {
		var orphan EmergencyOrphanActor
		if err := rows.Scan(&orphan.BindingID, &orphan.TenantID, &orphan.AgentID, &orphan.AggregateID,
			&orphan.ClusterID, &orphan.Atespace, &orphan.ActorName, &orphan.ActorUID,
			&orphan.AttemptCount, &orphan.LastError); err != nil {
			return nil, fmt.Errorf("scan emergency orphan Actor: %w", err)
		}
		claims = append(claims, EmergencyOrphanClaim{Orphan: orphan, Owner: owner})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read emergency orphan Actors: %w", err)
	}
	return claims, nil
}

// CompleteEmergencyOrphan removes a cleanup row only while the caller still
// owns its lease. The caller must already have confirmed the old UID is gone.
func (s *Store) CompleteEmergencyOrphan(ctx context.Context, bindingID uuid.UUID, owner string) (bool, error) {
	return s.settleEmergencyOrphan(ctx, bindingID, owner, audit.ResultSuccess, `DELETE FROM vela.emergency_orphan_actors
		WHERE binding_id = $1 AND lease_owner = $2`, bindingID, owner)
}

// RescheduleEmergencyOrphan records a failed cleanup attempt, applies the
// caller's capped backoff, and releases the lease while retaining ownership
// fencing on the update.
func (s *Store) RescheduleEmergencyOrphan(ctx context.Context, bindingID uuid.UUID, owner string, retryAfter time.Duration, message string) (bool, error) {
	message = boundedEmergencyStopError(message)
	micros := retryMicros(retryAfter)
	return s.settleEmergencyOrphan(ctx, bindingID, owner, audit.ResultFailure, `UPDATE vela.emergency_orphan_actors
		SET attempt_count = attempt_count + 1,
		    next_attempt_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
		    last_error = $4,
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    updated_at = clock_timestamp()
		WHERE binding_id = $1 AND lease_owner = $2`, bindingID, owner, micros, message)
}

func (s *Store) CountEmergencyOrphans(ctx context.Context) (int64, error) {
	var count int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM vela.emergency_orphan_actors`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count emergency orphan Actors: %w", err)
	}
	return count, nil
}

func (s *Store) CompleteEmergencyStop(ctx context.Context, claim domain.EmergencyStopClaim) (bool, int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	binding := claim.Binding
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: binding.AggregateID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, fmt.Errorf("load emergency aggregate: %w", err)
	}
	if current, err := emergencyStopLeaseCurrent(ctx, tx, claim); err != nil || !current {
		return false, 0, err
	}
	_, settled, charged, err := s.resetAggregateBindingTx(ctx, tx, q, row, "emergency_actor_stopped", "dedicated Actor stopped by emergency switch")
	if err != nil {
		return false, 0, err
	}
	if s.businessAudit {
		if err := s.enqueueEmergencyAttempt(ctx, tx, binding, claim.Owner, "stop", audit.ResultSuccess,
			map[string]any{"affectedRequests": settled}); err != nil {
			return false, 0, err
		}
	}
	if err := s.commitEmergencyAudit(ctx, tx, emergencyStopAuditEvent); err != nil {
		return false, 0, err
	}
	metrics.AddTenantTokensUsed(charged)
	return true, settled, nil
}

func boundedEmergencyStopError(message string) string {
	text := strings.Join(strings.Fields(message), " ")
	if text == "" {
		return "delete emergency Actor failed"
	}
	const maxRunes = 1000
	runes := []rune(text)
	if len(runes) > maxRunes {
		return string(runes[:maxRunes])
	}
	return text
}
