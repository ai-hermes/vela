package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) ListAggregateBindings(ctx context.Context, tenantID string, agentID uuid.UUID) ([]domain.AggregateBinding, error) {
	rows, err := s.queries.ListAggregateBindings(ctx, db.ListAggregateBindingsParams{
		TenantID: tenantID, AgentID: agentID,
	})
	if err != nil {
		return nil, err
	}
	result := make([]domain.AggregateBinding, 0, len(rows))
	for _, row := range rows {
		binding := domain.AggregateBinding{
			TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID,
			State: row.State, ActorName: row.DesiredActorName, Generation: int(row.Generation),
		}
		if row.ActorUid.Valid {
			binding.ActorUID = row.ActorUid.String
		}
		if row.ActiveBindingID.Valid {
			value := row.ActiveBindingID.UUID
			binding.BindingID = &value
		}
		if row.HarnessID.Valid {
			binding.HarnessID = row.HarnessID.String
		}
		if row.LastActivityAt.Valid {
			value := row.LastActivityAt.Time
			binding.LastActivityAt = &value
		}
		if row.LastError.Valid {
			binding.LastError = row.LastError.String
		}
		if row.CreatedAt.Valid {
			binding.CreatedAt = row.CreatedAt.Time
		}
		if row.UpdatedAt.Valid {
			binding.UpdatedAt = row.UpdatedAt.Time
		}
		result = append(result, binding)
	}
	return result, nil
}

func aggregateBindingRecordFromDB(row db.VelaAggregateBinding) domain.AggregateBindingRecord {
	record := domain.AggregateBindingRecord{
		TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID,
		DesiredActorName: row.DesiredActorName, Generation: int(row.Generation), State: row.State,
	}
	if row.ActiveBindingID.Valid {
		value := row.ActiveBindingID.UUID
		record.ActiveBindingID = &value
	}
	if row.LeaseOwner.Valid {
		value := row.LeaseOwner.String
		record.LeaseOwner = &value
	}
	if row.LeaseExpiresAt.Valid {
		value := row.LeaseExpiresAt.Time
		record.LeaseExpiresAt = &value
	}
	if row.LastActivityAt.Valid {
		value := row.LastActivityAt.Time
		record.LastActivityAt = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		record.LastError = &value
	}
	if row.CreatedAt.Valid {
		record.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		record.UpdatedAt = row.UpdatedAt.Time
	}
	record.RetryCount = int(row.RetryCount)
	if row.NextRetryAt.Valid {
		value := row.NextRetryAt.Time
		record.NextRetryAt = &value
	}
	if row.EgressTemplateHash.Valid {
		value := row.EgressTemplateHash.String
		record.EgressTemplateHash = &value
	}
	if row.SuspendedAt.Valid {
		value := row.SuspendedAt.Time
		record.SuspendedAt = &value
	}
	return record
}

// ClaimAggregateBinding creates or locks the aggregate mapping row in a short
// transaction. It never holds the row lock across ate-api RPCs. Quota checks
// run under a per-agent advisory transaction lock so concurrent claims cannot
// exceed the configured aggregate limit.
func (s *Store) ClaimAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, desiredActorName, owner string, lease time.Duration, maxAggregates int) (domain.AggregateClaim, error) {
	if lease <= 0 {
		return domain.AggregateClaim{}, errors.New("provision lease must be positive")
	}
	micros := lease.Microseconds()
	if micros <= 0 {
		micros = 1
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", tenantID+":"+agentID.String()); err != nil {
		return domain.AggregateClaim{}, err
	}
	q := s.queries.WithTx(tx)
	params := db.GetAggregateBindingForUpdateParams{TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID}
	row, err := q.GetAggregateBindingForUpdate(ctx, params)
	if errors.Is(err, pgx.ErrNoRows) {
		if maxAggregates > 0 {
			count, countErr := q.CountNonRetiredAggregateBindings(ctx, db.CountNonRetiredAggregateBindingsParams{
				TenantID: tenantID, AgentID: agentID,
			})
			if countErr != nil {
				return domain.AggregateClaim{}, countErr
			}
			if int(count) >= maxAggregates {
				return domain.AggregateClaim{}, domain.ErrAggregateQuota
			}
		}
		if err := q.InsertAggregateBindingPlaceholder(ctx, db.InsertAggregateBindingPlaceholderParams{
			TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
			DesiredActorName: desiredActorName, LeaseOwner: owner, LeaseMicros: micros,
		}); err != nil {
			return domain.AggregateClaim{}, err
		}
		row, err = q.GetAggregateBindingForUpdate(ctx, params)
	}
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	if row.DesiredActorName != desiredActorName {
		return domain.AggregateClaim{}, fmt.Errorf("aggregate binding actor name mismatch: stored %q expected %q", row.DesiredActorName, desiredActorName)
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return domain.AggregateClaim{}, err
	}
	record := aggregateBindingRecordFromDB(row)
	switch row.State {
	case "active", "config_switching":
		if !row.ActiveBindingID.Valid {
			return domain.AggregateClaim{}, fmt.Errorf("aggregate binding state %s has no active binding", row.State)
		}
		if err := q.TouchAggregateBinding(ctx, db.GetAggregateBindingParams{
			TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		}); err != nil {
			return domain.AggregateClaim{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.AggregateClaim{}, err
		}
		return domain.AggregateClaim{Outcome: domain.AggregateClaimReuse, BindingID: row.ActiveBindingID.UUID, Record: record}, nil
	case "suspended":
		if !row.ActiveBindingID.Valid {
			return domain.AggregateClaim{}, fmt.Errorf("aggregate binding state %s has no active binding", row.State)
		}
		leaseValid := row.LeaseExpiresAt.Valid && row.LeaseExpiresAt.Time.After(now) &&
			row.LeaseOwner.Valid && row.LeaseOwner.String != "" && row.LeaseOwner.String != owner
		if leaseValid {
			if err := tx.Commit(ctx); err != nil {
				return domain.AggregateClaim{}, err
			}
			return domain.AggregateClaim{Outcome: domain.AggregateClaimWait, BindingID: row.ActiveBindingID.UUID, Record: record}, nil
		}
		resumed, err := q.ClaimAggregateResumeLease(ctx, db.ClaimAggregateResumeLeaseParams{
			TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
			LeaseOwner: owner, LeaseMicros: micros,
		})
		if err != nil {
			return domain.AggregateClaim{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.AggregateClaim{}, err
		}
		record.LeaseOwner = &owner
		record.LeaseExpiresAt = &resumed.LeaseExpiresAt.Time
		record.UpdatedAt = resumed.UpdatedAt.Time
		return domain.AggregateClaim{
			Outcome: domain.AggregateClaimResume, BindingID: row.ActiveBindingID.UUID,
			Record: record, FenceEpoch: resumed.ConfigFenceEpoch,
		}, nil
	case "provisioning":
		leaseValid := row.LeaseExpiresAt.Valid && row.LeaseExpiresAt.Time.After(now) &&
			row.LeaseOwner.Valid && row.LeaseOwner.String != "" && row.LeaseOwner.String != owner
		if leaseValid {
			if err := tx.Commit(ctx); err != nil {
				return domain.AggregateClaim{}, err
			}
			return domain.AggregateClaim{Outcome: domain.AggregateClaimWait, Record: record}, nil
		}
	case "failed", "retired":
		if maxAggregates > 0 {
			count, countErr := q.CountOtherNonRetiredAggregateBindings(ctx, db.CountOtherNonRetiredAggregateBindingsParams{
				TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
			})
			if countErr != nil {
				return domain.AggregateClaim{}, countErr
			}
			if int(count) >= maxAggregates {
				return domain.AggregateClaim{}, domain.ErrAggregateQuota
			}
		}
	case "suspending":
		if !row.ActiveBindingID.Valid {
			return domain.AggregateClaim{}, fmt.Errorf("aggregate binding state %s has no active binding", row.State)
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.AggregateClaim{}, err
		}
		return domain.AggregateClaim{Outcome: domain.AggregateClaimWait, BindingID: row.ActiveBindingID.UUID, Record: record}, nil
	case "deleting":
		return domain.AggregateClaim{}, errors.New("aggregate binding is being deleted")
	case "emergency_stopping", "emergency_failed":
		return domain.AggregateClaim{}, domain.ErrAggregateStateChanged
	default:
		return domain.AggregateClaim{}, fmt.Errorf("aggregate binding has unknown state %q", row.State)
	}
	claimed, err := q.ClaimAggregateBinding(ctx, db.ClaimAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		LeaseOwner: owner, LeaseMicros: micros,
	})
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.AggregateClaim{}, err
	}
	return domain.AggregateClaim{Outcome: domain.AggregateClaimClaimed, Record: aggregateBindingRecordFromDB(claimed)}, nil
}

// ClaimAggregateSuspending atomically fences an active aggregate into the
// transient suspending state before prepare-sleep/external suspend. It only
// succeeds when the aggregate is still active, pinned to bindingID, has the
// same observed last_activity_at (candidate not invalidated by a touch), and
// satisfies the R2 idle predicate (no queued/running/cancel-intent/pending
// delivery requests). Zero rows means a delivery or queue won the race.
func (s *Store) ClaimAggregateSuspending(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID, owner string, lease time.Duration, seen *time.Time) (bool, error) {
	micros, err := leaseMicros(lease)
	if err != nil {
		return false, err
	}
	if owner == "" {
		owner = "suspend"
	}
	seenParam := pgtype.Timestamptz{}
	if seen != nil {
		seenParam = pgtype.Timestamptz{Time: *seen, Valid: true}
	}
	rows, err := s.queries.ClaimAggregateSuspending(ctx, db.ClaimAggregateSuspendingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		LeaseOwner: owner, LeaseMicros: micros,
		ActiveBindingID: bindingID, LastActivityAt: seenParam,
	})
	if err != nil {
		return false, err
	}
	return rows == 1, nil
}

func (s *Store) RestoreAggregateSuspending(ctx context.Context, l domain.AggregateLease) (bool, error) {
	var rows int64
	err := s.writeUnderAggregateLease(ctx, l, func(q *db.Queries) (err error) {
		rows, err = q.RestoreAggregateSuspending(ctx, db.RestoreAggregateSuspendingParams{
			TenantID: l.TenantID, AgentID: l.AgentID, AggregateID: l.AggregateID,
			ActiveBindingID: *l.BindingID, LeaseOwner: l.Owner,
		})
		return err
	})
	return rows == 1, err
}

func (s *Store) CommitAggregateSuspending(ctx context.Context, l domain.AggregateLease) (int64, error) {
	var rows int64
	err := s.writeUnderAggregateLease(ctx, l, func(q *db.Queries) (err error) {
		rows, err = q.CommitAggregateSuspending(ctx, db.CommitAggregateSuspendingParams{
			TenantID: l.TenantID, AgentID: l.AgentID, AggregateID: l.AggregateID,
			ActiveBindingID: *l.BindingID, LeaseOwner: l.Owner,
		})
		return err
	})
	return rows, err
}

func (s *Store) ReclaimExpiredSuspending(ctx context.Context) (int, error) {
	rows, err := s.queries.ReclaimExpiredSuspending(ctx)
	return int(rows), err
}

// TouchAggregateActivity refreshes last_activity_at only while the aggregate is
// active and still points at bindingID. A false result means the aggregate is
// suspending/suspended (or moved to another binding) and the caller must check
// its state before calling the runtime.
func (s *Store) TouchAggregateActivity(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID) (bool, error) {
	rows, err := s.queries.TouchAggregateActivity(ctx, db.TouchAggregateActivityParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID, ActiveBindingID: bindingID,
	})
	if err != nil {
		return false, err
	}
	return rows == 1, nil
}

func (s *Store) CancelAggregateRequests(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, reason string) (int64, error) {
	if reason == "" {
		reason = "aggregate_deleted"
	}
	return s.queries.CancelAggregateRequests(ctx, db.CancelAggregateRequestsParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		Reason: nullableText(reason),
	})
}

func (s *Store) GetAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	row, err := s.queries.GetAggregateBinding(ctx, db.GetAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	return aggregateBindingRecordFromDB(row), nil
}

// CommitAggregateBinding inserts the immutable aggregate binding row and
// points aggregate_bindings at it in one transaction. The stored
// desired_actor_name must match both the committed Actor name and the current
// generation's deterministic name. When switching away from an older active
// binding, queued/admitted requests pinned to that old binding are explicitly
// failed so they cannot retry forever.
func (s *Store) CommitAggregateBinding(ctx context.Context, binding domain.Binding, l domain.AggregateLease, egressTemplateHash string) (uuid.UUID, error) {
	if binding.AggregateID == "" || binding.TenantID != l.TenantID || binding.AgentID != l.AgentID ||
		binding.AggregateID != l.AggregateID || l.State != "provisioning" {
		return uuid.Nil, domain.ErrAggregateStateChanged
	}
	aggregateID := binding.AggregateID
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: aggregateID,
	})
	if err != nil {
		return uuid.Nil, err
	}
	if row.DesiredActorName != binding.ActorName {
		return uuid.Nil, fmt.Errorf("aggregate binding actor name mismatch: stored %q expected %q", row.DesiredActorName, binding.ActorName)
	}
	generation := int(row.Generation)
	if generation <= 0 {
		generation = 1
	}
	expectedName := domain.DedicatedActorNameForGeneration(
		binding.ClusterID, binding.Atespace, binding.TenantID, binding.AgentID, aggregateID, generation)
	if row.DesiredActorName != expectedName || binding.ActorName != expectedName {
		return uuid.Nil, fmt.Errorf("aggregate binding generation name mismatch: stored %q committed %q expected %q (generation %d)",
			row.DesiredActorName, binding.ActorName, expectedName, generation)
	}
	if err := checkAggregateLease(ctx, tx, l, false); err != nil {
		return uuid.Nil, err
	}
	if binding.ID == uuid.Nil {
		binding.ID = uuid.New()
	}
	if err := q.InsertBinding(ctx, db.InsertBindingParams{
		ID: binding.ID, TenantID: binding.TenantID, AgentID: binding.AgentID,
		ClusterID: binding.ClusterID, Atespace: binding.Atespace, ActorName: binding.ActorName,
		ActorUid: binding.ActorUID, HarnessID: binding.HarnessID, CredentialRef: binding.CredentialRef,
		AggregateID: pgtype.Text{String: aggregateID, Valid: true},
	}); err != nil {
		return uuid.Nil, fmt.Errorf("insert aggregate binding: %w", err)
	}
	if !binding.ConfigGate.MeasuredAt.IsZero() {
		if err := observeBindingConfigGate(ctx, tx, binding, binding.ConfigGate); err != nil {
			return uuid.Nil, err
		}
	}
	var quotaCharged int64
	if row.ActiveBindingID.Valid && row.ActiveBindingID.UUID != binding.ID {
		_, charged, settleErr := s.settleBindingRequestsTx(ctx, q, row.ActiveBindingID.UUID,
			failureResult("actor_replaced"), "aggregate actor replaced")
		if settleErr != nil {
			return uuid.Nil, fmt.Errorf("fail old binding requests: %w", settleErr)
		}
		quotaCharged = charged
	}
	if err := checkAggregateLease(ctx, tx, l, false); err != nil {
		return uuid.Nil, err
	}
	if err := q.SetAggregateBindingActive(ctx, db.SetAggregateBindingActiveParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: aggregateID,
		ActiveBindingID:    binding.ID,
		EgressTemplateHash: egressTemplateHash,
	}); err != nil {
		return uuid.Nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return binding.ID, nil
}

func failureResult(reason string) []byte {
	payload, err := json.Marshal(map[string]string{"status": "actor_failed", "reason": reason})
	if err != nil {
		return []byte(`{"status":"actor_failed"}`)
	}
	return payload
}

func retryMicros(value time.Duration) int64 {
	micros := value.Microseconds()
	if micros <= 0 {
		micros = 1
	}
	return micros
}

func (s *Store) FailAggregateBinding(ctx context.Context, l domain.AggregateLease, message string, retryBase, retryMax time.Duration) error {
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	return s.writeUnderAggregateLease(ctx, l, func(q *db.Queries) error {
		_, err := q.FailAggregateBinding(ctx, db.FailAggregateBindingParams{
			TenantID: l.TenantID, AgentID: l.AgentID, AggregateID: l.AggregateID,
			LeaseOwner: l.Owner, LastError: message,
			RetryBaseMicros: retryMicros(retryBase), RetryMaxMicros: retryMicros(retryMax),
		})
		return err
	})
}

func (s *Store) CheckAggregateResumeLease(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, owner string, bindingID uuid.UUID, epoch int64) error {
	live, err := s.queries.CheckAggregateResumeLease(ctx, db.CheckAggregateResumeLeaseParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		ActiveBindingID: bindingID, LeaseOwner: owner, ConfigFenceEpoch: epoch,
	})
	if err != nil {
		return fmt.Errorf("check aggregate resume lease: %w", err)
	}
	if !live {
		return domain.ErrAggregateStateChanged
	}
	return nil
}

func (s *Store) FailAggregateResume(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, owner string, bindingID uuid.UUID, epoch int64, message string) error {
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	_, err := s.queries.FailAggregateResume(ctx, db.FailAggregateResumeParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		ActiveBindingID: bindingID, LeaseOwner: owner, ConfigFenceEpoch: epoch, LastError: message,
	})
	return err
}

func (s *Store) CommitAggregateResume(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, owner string, bindingID uuid.UUID, epoch int64) error {
	rows, err := s.queries.CommitAggregateResume(ctx, db.CommitAggregateResumeParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		ActiveBindingID: bindingID, LeaseOwner: owner, ConfigFenceEpoch: epoch,
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return errors.New("aggregate resume lease was lost or state changed")
	}
	return nil
}

func (s *Store) ReclaimExpiredProvisioning(ctx context.Context, retryBase, retryMax time.Duration) (int, error) {
	rows, err := s.queries.ReclaimExpiredProvisioning(ctx, db.ReclaimExpiredProvisioningParams{
		RetryBaseMicros: retryMicros(retryBase), RetryMaxMicros: retryMicros(retryMax),
	})
	return int(rows), err
}

func aggregateBindingRecordsFromDB(rows []db.VelaAggregateBinding) []domain.AggregateBindingRecord {
	records := make([]domain.AggregateBindingRecord, 0, len(rows))
	for _, row := range rows {
		records = append(records, aggregateBindingRecordFromDB(row))
	}
	return records
}

func (s *Store) ListRetryableFailed(ctx context.Context, now time.Time, maxAttempts, limit int) ([]domain.AggregateBindingRecord, error) {
	if maxAttempts <= 0 {
		return nil, nil
	}
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queries.ListRetryableFailed(ctx, db.ListRetryableFailedParams{
		MaxRetryCount: int32(maxAttempts),
		Now:           pgtype.Timestamptz{Time: now, Valid: true},
		Limit:         int32(limit),
	})
	if err != nil {
		return nil, err
	}
	return aggregateBindingRecordsFromDB(rows), nil
}

func (s *Store) ListIdleActive(ctx context.Context, olderThan time.Time, limit int) ([]domain.AggregateBindingRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queries.ListIdleActive(ctx, db.ListIdleActiveParams{
		OlderThan: pgtype.Timestamptz{Time: olderThan, Valid: true},
		Limit:     int32(limit),
	})
	if err != nil {
		return nil, err
	}
	return aggregateBindingRecordsFromDB(rows), nil
}

func (s *Store) ListEgressCandidates(ctx context.Context, limit int) ([]domain.AggregateBindingRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queries.ListEgressCandidates(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	return aggregateBindingRecordsFromDB(rows), nil
}

func (s *Store) SuspendAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID) (int64, error) {
	return s.queries.SuspendAggregateBinding(ctx, db.SuspendAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID, ActiveBindingID: bindingID,
	})
}

func (s *Store) UpdateAggregateEgressHash(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID, hash string) (int64, error) {
	return s.queries.UpdateAggregateEgressHash(ctx, db.UpdateAggregateEgressHashParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		ActiveBindingID: bindingID, EgressTemplateHash: hash,
	})
}

// FailBindingRequests settles queued/admitted requests pinned to a binding as
// failed through the single SettleRequest transition so waits are cleaned and
// parent/cancel propagation stays consistent.
func (s *Store) FailBindingRequests(ctx context.Context, bindingID uuid.UUID, result json.RawMessage, lastError string) (int64, error) {
	if len(result) == 0 {
		result = failureResult("actor_failed")
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, fmt.Errorf("begin fail binding requests transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	settled, quotaCharged, err := s.settleBindingRequestsTx(ctx, q, bindingID, result, lastError)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit fail binding requests: %w", err)
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return settled, nil
}

func (s *Store) AggregateHasInFlight(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (bool, error) {
	return s.queries.AggregateHasInFlight(ctx, db.AggregateHasInFlightParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
}

func (s *Store) GetAggregateBindingView(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBinding, error) {
	row, err := s.queries.GetAggregateBindingView(ctx, db.GetAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBinding{}, err
	}
	return aggregateBindingFromView(domain.AggregateBinding{
		TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID,
		State: row.State, ActorName: row.DesiredActorName, Generation: int(row.Generation),
	}, row.ActorUid, row.ActiveBindingID, row.HarnessID, row.LastActivityAt, row.LastError, row.CreatedAt, row.UpdatedAt), nil
}

func aggregateBindingFromView(binding domain.AggregateBinding, actorUID pgtype.Text, activeBindingID uuid.NullUUID, harnessID pgtype.Text, lastActivityAt pgtype.Timestamptz, lastError pgtype.Text, createdAt, updatedAt pgtype.Timestamptz) domain.AggregateBinding {
	if actorUID.Valid {
		binding.ActorUID = actorUID.String
	}
	if activeBindingID.Valid {
		value := activeBindingID.UUID
		binding.BindingID = &value
	}
	if harnessID.Valid {
		binding.HarnessID = harnessID.String
	}
	if lastActivityAt.Valid {
		value := lastActivityAt.Time
		binding.LastActivityAt = &value
	}
	if lastError.Valid {
		binding.LastError = lastError.String
	}
	if createdAt.Valid {
		binding.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		binding.UpdatedAt = updatedAt.Time
	}
	return binding
}

// RetireAggregateBinding marks the aggregate retired while keeping its active
// binding for audit/history. It is idempotent and rejects in-flight requests.
func (s *Store) RetireAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	params := db.GetAggregateBindingForUpdateParams{TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID}
	row, err := q.GetAggregateBindingForUpdate(ctx, params)
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	if row.State == "config_switching" || row.State == "emergency_stopping" || row.State == "emergency_failed" {
		return domain.AggregateBindingRecord{}, domain.ErrAggregateStateChanged
	}
	if row.State == "retired" {
		if err := tx.Commit(ctx); err != nil {
			return domain.AggregateBindingRecord{}, err
		}
		return aggregateBindingRecordFromDB(row), nil
	}
	inFlight, err := q.AggregateHasInFlight(ctx, db.AggregateHasInFlightParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	if inFlight {
		return domain.AggregateBindingRecord{}, domain.ErrAggregateInFlight
	}
	updated, err := q.RetireAggregateBinding(ctx, db.GetAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	return aggregateBindingRecordFromDB(updated), nil
}

// ResetAggregateBinding increments generation, derives the new deterministic
// actor name, clears live state, and fails any raced requests on the old active
// binding with reason aggregate_reset. Historical bindings are untouched.
func (s *Store) ResetAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	if row.State == "config_switching" || row.State == "emergency_stopping" || row.State == "emergency_failed" {
		return domain.AggregateBindingRecord{}, domain.ErrAggregateStateChanged
	}
	updated, _, quotaCharged, err := s.resetAggregateBindingTx(ctx, tx, q, row, "aggregate_reset", "aggregate reset")
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return updated, nil
}

func (s *Store) resetAggregateBindingTx(ctx context.Context, tx pgx.Tx, q *db.Queries, row db.VelaAggregateBinding, reason, message string) (domain.AggregateBindingRecord, int64, int64, error) {
	agentBinding, err := q.GetAgentBinding(ctx, db.GetAgentBindingParams{TenantID: row.TenantID, AgentID: row.AgentID})
	if err != nil {
		return domain.AggregateBindingRecord{}, 0, 0, fmt.Errorf("load agent binding for reset: %w", err)
	}
	generation := max(1, int(row.Generation)) + 1
	newName := domain.DedicatedActorNameForGeneration(
		agentBinding.ClusterID, agentBinding.Atespace, row.TenantID, row.AgentID, row.AggregateID, generation)
	var settled, quotaCharged int64
	if row.ActiveBindingID.Valid {
		settled, quotaCharged, err = s.settleBindingRequestsTx(ctx, q, row.ActiveBindingID.UUID, failureResult(reason), message)
		if err != nil {
			return domain.AggregateBindingRecord{}, 0, 0, fmt.Errorf("fail reset binding requests: %w", err)
		}
	}
	updated, err := q.ResetAggregateBinding(ctx, db.ResetAggregateBindingParams{
		TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID, DesiredActorName: newName,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, 0, 0, err
	}
	if _, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings
		SET emergency_stop_failures = 0, emergency_stop_first_failed_at = NULL
		WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3`,
		row.TenantID, row.AgentID, row.AggregateID); err != nil {
		return domain.AggregateBindingRecord{}, 0, 0, fmt.Errorf("clear emergency stop failure metadata: %w", err)
	}
	return aggregateBindingRecordFromDB(updated), settled, quotaCharged, nil
}

// MarkAggregateBindingLost marks an active/suspended aggregate failed after
// Actor loss or UID drift, schedules the normal failed-retry backoff, and
// fails queued/admitted requests on that old binding in the same transaction.
func (s *Store) MarkAggregateBindingLost(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string, bindingID uuid.UUID, resultReason, message string, retryBase, retryMax time.Duration) (int64, error) {
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	rows, err := q.FailLostAggregateBinding(ctx, db.FailLostAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		ActiveBindingID: bindingID, LastError: message,
		RetryBaseMicros: retryMicros(retryBase), RetryMaxMicros: retryMicros(retryMax),
	})
	if err != nil {
		return 0, err
	}
	if rows == 0 {
		return 0, nil
	}
	_, quotaCharged, settleErr := s.settleBindingRequestsTx(ctx, q, bindingID,
		failureResult(resultReason), message)
	if settleErr != nil {
		return 0, fmt.Errorf("fail lost binding requests: %w", settleErr)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	metrics.AddTenantTokensUsed(quotaCharged)
	return rows, nil
}

func (s *Store) ListIdentityCandidates(ctx context.Context, limit int) ([]domain.AggregateBindingRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queries.ListIdentityCandidates(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	return aggregateBindingRecordsFromDB(rows), nil
}

func (s *Store) ListDeleteCandidates(ctx context.Context, olderThan time.Time, limit int) ([]domain.AggregateBindingRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.queries.ListDeleteCandidates(ctx, db.ListDeleteCandidatesParams{
		OlderThan: pgtype.Timestamptz{Time: olderThan, Valid: true},
		Limit:     int32(limit),
	})
	if err != nil {
		return nil, err
	}
	return aggregateBindingRecordsFromDB(rows), nil
}

// ClaimAggregateDeleting writes cancel intent for queued/admitted requests
// belonging to the aggregate before attempting the suspended -> deleting
// transition. It only returns 1 once no in-flight requests remain, so the
// canceler converges them first and a later scan can delete the Actor.
func (s *Store) ClaimAggregateDeleting(ctx context.Context, l domain.AggregateLease, ttl time.Duration) (int64, error) {
	tenantID, agentID, aggregateID, bindingID := l.TenantID, l.AgentID, l.AggregateID, *l.BindingID
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !row.ActiveBindingID.Valid || row.ActiveBindingID.UUID != bindingID {
		return 0, nil
	}
	if row.State != "deleting" && row.State != "suspended" {
		return 0, nil
	}
	var busy bool
	if err := tx.QueryRow(ctx, `SELECT COALESCE(lease_expires_at > clock_timestamp(), false)
		FROM vela.aggregate_bindings WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3`,
		tenantID, agentID, aggregateID).Scan(&busy); err != nil || busy {
		return 0, err
	}
	if _, err := q.CancelAggregateRequests(ctx, db.CancelAggregateRequestsParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		Reason: nullableText("aggregate_deleted"),
	}); err != nil {
		return 0, err
	}
	rows, err := q.ClaimAggregateDeleting(ctx, db.ClaimAggregateDeletingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID, ActiveBindingID: bindingID,
	})
	if err != nil {
		return 0, err
	}
	if rows != 0 {
		if _, err := tx.Exec(ctx, `UPDATE vela.aggregate_bindings SET lease_owner = $4,
			lease_expires_at = clock_timestamp() + ($5::bigint * interval '1 microsecond')
			WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3`,
			tenantID, agentID, aggregateID, l.Owner, ttl.Microseconds()); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return rows, nil
}

func (s *Store) MarkAggregateRetired(ctx context.Context, l domain.AggregateLease) (int64, error) {
	var rows int64
	err := s.writeUnderAggregateLease(ctx, l, func(q *db.Queries) (err error) {
		rows, err = q.RetireAggregateBindingAfterDelete(ctx, db.RetireAggregateBindingAfterDeleteParams{
			TenantID: l.TenantID, AgentID: l.AgentID, AggregateID: l.AggregateID, ActiveBindingID: *l.BindingID,
		})
		return err
	})
	return rows, err
}

func (s *Store) FailAggregateDelete(ctx context.Context, l domain.AggregateLease, message string) error {
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	return s.writeUnderAggregateLease(ctx, l, func(q *db.Queries) error {
		_, err := q.FailAggregateDelete(ctx, db.FailAggregateDeleteParams{
			TenantID: l.TenantID, AgentID: l.AgentID, AggregateID: l.AggregateID,
			ActiveBindingID: *l.BindingID, LastError: boundedEmergencyStopError(message),
		})
		if err != nil {
			return err
		}
		return nil
	})
}
