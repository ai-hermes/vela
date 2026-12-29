package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type AdmissionSuspended struct{ Scope string }

func (e *AdmissionSuspended) Error() string { return "request admission is suspended" }

type EmergencySwitch struct {
	SuspendedAt      *time.Time `json:"suspendedAt"`
	Changed          bool       `json:"changed"`
	AffectedRequests int64      `json:"affectedRequests"`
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
func (s *Store) SetEmergencySwitch(ctx context.Context, tenantID string, enable bool, reason, operator string) (EmergencySwitch, error) {
	var result EmergencySwitch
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
	return result, tx.Commit(ctx)
}

func emergencyCancellationPending(ctx context.Context, conn db.DBTX, tenantID string, createdAt time.Time) (bool, error) {
	var covered bool
	err := conn.QueryRow(ctx, `SELECT COALESCE($2 <= GREATEST(g.kill_cutoff, t.kill_cutoff), false)
		FROM vela.global_kill_switch g CROSS JOIN vela.tenants t WHERE t.id = $1`, tenantID, createdAt).Scan(&covered)
	return covered, err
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

func (s *Store) ListEmergencyStops(ctx context.Context, after uuid.UUID, grace time.Duration, limit int) ([]domain.AggregateBindingRecord, error) {
	rows, err := s.pool.Query(ctx, `SELECT a.tenant_id, a.agent_id, a.aggregate_id, a.active_binding_id
		FROM vela.aggregate_bindings a WHERE a.active_binding_id > $1
		AND a.state IN ('active', 'suspended')
		AND (EXISTS (SELECT 1 FROM vela.tenants WHERE suspended_at IS NOT NULL)
		  OR EXISTS (SELECT 1 FROM vela.global_kill_switch WHERE suspended_at IS NOT NULL))
		AND `+emergencyStopDue+`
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

// StopEmergencyAggregate serializes deletion with resume and pins it to the
// old generation. If the RPC succeeds and the transaction fails, retrying the
// same delete treats NotFound as success and rotates the binding once.
func (s *Store) StopEmergencyAggregate(ctx context.Context, candidate domain.AggregateBindingRecord, grace time.Duration,
	deleteActor func(context.Context, domain.Binding) error) (bool, int64, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var due bool
	err = tx.QueryRow(ctx, `SELECT true FROM vela.aggregate_bindings a
		WHERE a.active_binding_id = $1 AND a.state IN ('active', 'suspended')
		FOR NO KEY UPDATE SKIP LOCKED`, *candidate.ActiveBindingID).Scan(&due)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, fmt.Errorf("lock emergency aggregate: %w", err)
	}
	if err := lockEmergencyAdmission(ctx, tx, candidate.TenantID); err != nil {
		return false, 0, err
	}
	err = tx.QueryRow(ctx, `SELECT `+emergencyStopDue+` FROM vela.aggregate_bindings a
		WHERE a.active_binding_id = $1`, *candidate.ActiveBindingID, grace.Microseconds()).Scan(&due)
	if err != nil || !due {
		return false, 0, err
	}
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: candidate.TenantID, AgentID: candidate.AgentID, AggregateID: candidate.AggregateID,
	})
	if err != nil {
		return false, 0, fmt.Errorf("load emergency aggregate: %w", err)
	}
	binding, err := q.GetBinding(ctx, *candidate.ActiveBindingID)
	if err != nil {
		return false, 0, fmt.Errorf("load emergency Actor binding: %w", err)
	}
	if err := deleteActor(ctx, bindingFromDB(binding)); err != nil {
		return false, 0, err
	}
	_, settled, charged, err := s.resetAggregateBindingTx(ctx, q, row, "emergency_actor_stopped", "dedicated Actor stopped by emergency switch")
	if err != nil {
		return false, 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, 0, err
	}
	metrics.AddTenantTokensUsed(charged)
	return true, settled, nil
}
