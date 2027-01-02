package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// SuspendWorkerRecord is the worker captured before the latest suspension,
// tied to the Actor UID and the suspending lease that wrote it.
type SuspendWorkerRecord struct {
	Worker     string
	ActorUID   string
	LeaseOwner string
	LeaseEpoch int64
}

// SetSuspendWorker records the worker hosting the Actor for the active
// suspending lease. An empty worker clears any previous suspension's record so
// a failed capture can never leave a stale worker for guarded Revert.
func (s *Store) SetSuspendWorker(ctx context.Context, lease domain.AggregateLease, bindingID uuid.UUID,
	actorUID, worker string) error {
	if bindingID == uuid.Nil || lease.BindingID == nil || *lease.BindingID != bindingID {
		return errors.New("set suspend worker requires the leased binding")
	}
	if worker != "" && actorUID == "" {
		return errors.New("set suspend worker requires the actor UID")
	}
	var uid, owner pgtype.Text
	var epoch pgtype.Int8
	if worker != "" {
		uid, owner = nullableText(actorUID), nullableText(lease.Owner)
		epoch = pgtype.Int8{Int64: lease.Epoch, Valid: true}
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := checkAggregateLease(ctx, tx, lease, true); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO vela.binding_rollback_states
    (binding_id, suspend_worker, suspend_worker_uid, suspend_lease_owner, suspend_lease_epoch)
VALUES ($1, $2, $3, $4, $5) ON CONFLICT (binding_id) DO UPDATE
SET suspend_worker = EXCLUDED.suspend_worker, suspend_worker_uid = EXCLUDED.suspend_worker_uid,
    suspend_lease_owner = EXCLUDED.suspend_lease_owner, suspend_lease_epoch = EXCLUDED.suspend_lease_epoch,
    updated_at = clock_timestamp()`, bindingID, nullableText(worker), uid, owner, epoch)
		if err != nil {
			return fmt.Errorf("record suspend worker: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("set suspend worker: %w", err)
	}
	return nil
}

// SuspendWorker returns the worker recorded for the latest suspension.
func (s *Store) SuspendWorker(ctx context.Context, bindingID uuid.UUID) (SuspendWorkerRecord, error) {
	var record SuspendWorkerRecord
	var worker, uid, owner pgtype.Text
	var epoch pgtype.Int8
	err := s.pool.QueryRow(ctx, `SELECT suspend_worker, suspend_worker_uid, suspend_lease_owner, suspend_lease_epoch
FROM vela.binding_rollback_states WHERE binding_id = $1`, bindingID).Scan(&worker, &uid, &owner, &epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return record, nil
	}
	if err != nil {
		return record, fmt.Errorf("load suspend worker: %w", err)
	}
	record.Worker, record.ActorUID, record.LeaseOwner = worker.String, uid.String, owner.String
	record.LeaseEpoch = epoch.Int64
	return record, nil
}

// MarkRevertPending records that a guarded Revert RPC is about to be issued and
// returns whether a previous unknown result was already marked. Callers must not
// clear an earlier unknown result merely because a retry guard rejected.
func (s *Store) MarkRevertPending(ctx context.Context, lease ConfigSwitchLease, bindingID uuid.UUID) (bool, error) {
	if bindingID == uuid.Nil || bindingID != lease.BindingID {
		return false, errors.New("revert pending marker requires the leased binding")
	}
	var previous bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT revert_pending FROM vela.binding_rollback_states
WHERE binding_id = $1 FOR UPDATE`, bindingID).Scan(&previous)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("load revert pending marker: %w", err)
		}
		_, err = tx.Exec(ctx, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = true, updated_at = clock_timestamp()`, bindingID)
		if err != nil {
			return fmt.Errorf("set revert pending marker: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("mark revert pending marker: %w", err)
	}
	return previous, nil
}

// SetRevertPending records that a guarded Revert RPC is about to be issued
// under the recovery lease. The marker survives an interrupted Revert or epoch
// write so a later takeover completes the rollback instead of reopening
// dispatch with unverified references; BeginRollbackEpoch clears it in the same
// transaction that advances the epoch.
func (s *Store) SetRevertPending(ctx context.Context, lease ConfigSwitchLease, bindingID uuid.UUID, pending bool) error {
	if bindingID == uuid.Nil || bindingID != lease.BindingID {
		return errors.New("revert pending marker requires the leased binding")
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, $2) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = EXCLUDED.revert_pending, updated_at = clock_timestamp()`,
			bindingID, pending)
		if err != nil {
			return fmt.Errorf("set revert pending marker: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("set revert pending marker: %w", err)
	}
	return nil
}

// RevertPending reports whether a guarded Revert RPC is in flight or was
// interrupted before its rollback epoch was persisted.
func (s *Store) RevertPending(ctx context.Context, bindingID uuid.UUID) (bool, error) {
	var pending bool
	err := s.pool.QueryRow(ctx, `SELECT revert_pending FROM vela.binding_rollback_states WHERE binding_id = $1`, bindingID).Scan(&pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load revert pending marker: %w", err)
	}
	return pending, nil
}

// BeginRollbackEpoch advances the binding's Revert epoch once under the active
// recovery lease and captures every runtime reference that existed at Revert.
// References are keyed by (binding, revert_epoch, submission_id), so objects
// created after recovery cannot be mistaken for an earlier epoch. The
// pending-revert marker is cleared in the same transaction: a committed epoch
// means the Revert was durable and no takeover needs to redo it.
func (s *Store) BeginRollbackEpoch(ctx context.Context, lease ConfigSwitchLease, bindingID uuid.UUID) (int64, error) {
	if bindingID == uuid.Nil || bindingID != lease.BindingID {
		return 0, errors.New("rollback epoch requires the leased binding")
	}
	var epoch int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO vela.binding_rollback_states (binding_id, revert_epoch)
VALUES ($1, 1) ON CONFLICT (binding_id) DO UPDATE
SET revert_epoch = vela.binding_rollback_states.revert_epoch + 1,
    revert_pending = false, updated_at = clock_timestamp()
RETURNING revert_epoch`, bindingID).Scan(&epoch); err != nil {
			return fmt.Errorf("advance rollback epoch: %w", err)
		}
		for _, statement := range rollbackCaptureSQL {
			if _, err := tx.Exec(ctx, statement, bindingID, epoch); err != nil {
				return fmt.Errorf("capture rollback references: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("begin rollback epoch: %w", err)
	}
	return epoch, nil
}

var rollbackCaptureSQL = []string{
	`INSERT INTO vela.rollback_runtime_refs
    (binding_id, revert_epoch, submission_id, kind, request_uuid)
SELECT $1, $2, r.actor_submission_id, 'request', r.id
FROM vela.agent_requests r
WHERE r.binding_id = $1 AND r.actor_submission_id IS NOT NULL
ON CONFLICT DO NOTHING`,
	`INSERT INTO vela.rollback_runtime_refs
    (binding_id, revert_epoch, submission_id, kind, request_uuid, wait_id, pending_id)
SELECT $1, $2, w.submission_id, 'wait', w.request_uuid, w.id, w.pending_id
FROM vela.request_waits w JOIN vela.agent_requests r ON r.id = w.request_uuid
WHERE r.binding_id = $1 AND w.subject_type = 'submission_input' AND w.submission_id IS NOT NULL
  AND w.pending_id IS NOT NULL AND w.state = 'accepted' AND w.accepted_at IS NOT NULL
ON CONFLICT DO NOTHING`,
	`INSERT INTO vela.rollback_runtime_refs
    (binding_id, revert_epoch, submission_id, kind, request_uuid, receipt_id, created_submission_id)
SELECT $1, $2, i.created_submission_id, 'child_submission', i.request_uuid, i.id, i.created_submission_id
FROM vela.request_input_receipts i JOIN vela.agent_requests r ON r.id = i.request_uuid
WHERE r.binding_id = $1 AND i.wait_id IS NULL AND i.kind = 'message' AND i.state = 'accepted'
  AND i.accepted_at IS NOT NULL AND i.created_submission_id IS NOT NULL
ON CONFLICT DO NOTHING`,
	`INSERT INTO vela.rollback_runtime_refs
    (binding_id, revert_epoch, submission_id, kind, request_uuid, receipt_id)
SELECT $1, $2, r.actor_submission_id, 'message', i.request_uuid, i.id
FROM vela.request_input_receipts i JOIN vela.agent_requests r ON r.id = i.request_uuid
WHERE r.binding_id = $1 AND r.actor_submission_id IS NOT NULL
  AND i.wait_id IS NULL AND i.kind = 'message' AND i.state = 'accepted'
  AND i.accepted_at IS NOT NULL AND i.created_submission_id IS NULL
ON CONFLICT DO NOTHING`,
}

// ListRollbackReferences returns the captured references for one Revert epoch.
func (s *Store) ListRollbackReferences(ctx context.Context, lease ConfigSwitchLease, epoch int64) ([]domain.RollbackReference, error) {
	if epoch <= 0 {
		return nil, errors.New("list rollback references requires an epoch")
	}
	refs := make([]domain.RollbackReference, 0)
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id, binding_id, revert_epoch, submission_id, kind,
    request_uuid, receipt_id, wait_id, pending_id, created_submission_id, outcome, failure_kind, failure_reason
FROM vela.rollback_runtime_refs WHERE binding_id = $1 AND revert_epoch = $2 ORDER BY id`,
			lease.BindingID, epoch)
		if err != nil {
			return fmt.Errorf("list rollback references: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var ref domain.RollbackReference
			var requestID, receiptID, waitID uuid.NullUUID
			var pendingID, failureKind, failureReason pgtype.Text
			var createdID pgtype.Int8
			if err := rows.Scan(&ref.ID, &ref.BindingID, &ref.RevertEpoch, &ref.SubmissionID, &ref.Kind,
				&requestID, &receiptID, &waitID, &pendingID, &createdID, &ref.Outcome, &failureKind, &failureReason); err != nil {
				return fmt.Errorf("scan rollback reference: %w", err)
			}
			uuidPtr := func(value uuid.NullUUID) *uuid.UUID {
				if !value.Valid {
					return nil
				}
				item := value.UUID
				return &item
			}
			textPtr := func(value pgtype.Text) *string {
				if !value.Valid {
					return nil
				}
				return &value.String
			}
			ref.RequestID, ref.ReceiptID, ref.WaitID = uuidPtr(requestID), uuidPtr(receiptID), uuidPtr(waitID)
			ref.PendingID, ref.FailureKind, ref.FailureReason = textPtr(pendingID), textPtr(failureKind), textPtr(failureReason)
			if createdID.Valid {
				value := createdID.Int64
				ref.CreatedSubmissionID = &value
			}
			refs = append(refs, ref)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("list rollback references: %w", err)
	}
	return refs, nil
}

// MarkRollbackReference records the verified GET outcome for one reference.
func (s *Store) MarkRollbackReference(ctx context.Context, lease ConfigSwitchLease, refID int64, outcome, failureKind, failureReason string) error {
	switch outcome {
	case domain.RollbackOutcomeAlive, domain.RollbackOutcomeMissing, domain.RollbackOutcomeSkipped:
	default:
		return fmt.Errorf("invalid rollback reference outcome %q", outcome)
	}
	if refID <= 0 {
		return errors.New("mark rollback reference requires a reference")
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE vela.rollback_runtime_refs
SET outcome = $3, failure_kind = $4, failure_reason = $5, checked_at = clock_timestamp()
WHERE id = $1 AND binding_id = $2 AND outcome = 'pending'`,
			refID, lease.BindingID, outcome, nullableText(failureKind), nullableText(failureReason))
		if err != nil {
			return fmt.Errorf("mark rollback reference: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("mark rollback reference: %w", err)
	}
	return nil
}

func (s *Store) ClaimSuspendedRecovery(ctx context.Context, b domain.Binding, owner string, ttl time.Duration) (ConfigSwitchLease, error) {
	l := ConfigSwitchLease{BindingID: b.ID, Owner: owner}
	err := s.pool.QueryRow(ctx, `UPDATE vela.aggregate_bindings a
SET state = 'config_switching', switch_kind = 'recover', switch_phase = 'recovering',
    config_fence_epoch = config_fence_epoch + 1, lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE a.active_binding_id = $1 AND a.tenant_id = $4 AND a.agent_id = $5 AND a.aggregate_id = $6
  AND a.state = 'suspended' AND a.lease_owner = $2 AND a.lease_expires_at > clock_timestamp()
RETURNING a.config_fence_epoch`, b.ID, owner, ttl.Microseconds(), b.TenantID, b.AgentID, b.AggregateID).Scan(&l.Epoch)
	if err != nil {
		return ConfigSwitchLease{}, aggregateLeaseError(err)
	}
	return l, nil
}

func (s *Store) CheckRollbackLease(ctx context.Context, lease ConfigSwitchLease) error {
	var valid bool
	err := s.pool.QueryRow(ctx, `SELECT true FROM vela.aggregate_bindings a WHERE `+switchDrainOwner,
		lease.BindingID, lease.Owner, lease.Epoch).Scan(&valid)
	return aggregateLeaseError(err)
}

func (s *Store) FinishSuspendedRecovery(ctx context.Context, lease ConfigSwitchLease) error {
	rows, err := s.pool.Exec(ctx, `UPDATE vela.aggregate_bindings a SET state = 'active',
    switch_kind = NULL, switch_phase = NULL, lease_owner = NULL, lease_expires_at = NULL,
    recovery_dispatch_request_id = NULL, last_error = NULL, suspended_at = NULL,
    last_activity_at = clock_timestamp(), updated_at = clock_timestamp()
WHERE `+switchDrainOwner+` AND a.switch_kind = 'recover'
  AND NOT EXISTS (SELECT FROM vela.binding_rollback_states st
    WHERE st.binding_id = a.active_binding_id
      AND (st.revert_pending OR st.revert_epoch > st.reconciled_epoch))`,
		lease.BindingID, lease.Owner, lease.Epoch)
	if err == nil && rows.RowsAffected() != 1 {
		return domain.ErrAggregateStateChanged
	}
	return err
}

func (s *Store) CurrentRollbackEpoch(ctx context.Context, bindingID uuid.UUID) (int64, bool, error) {
	var epoch int64
	var pending bool
	err := s.pool.QueryRow(ctx, `SELECT st.revert_epoch,
    st.revert_epoch > st.reconciled_epoch OR EXISTS (
        SELECT FROM vela.rollback_runtime_refs r
        WHERE r.binding_id = st.binding_id AND r.revert_epoch = st.revert_epoch AND r.outcome = 'pending')
FROM vela.binding_rollback_states st WHERE st.binding_id = $1`, bindingID).Scan(&epoch, &pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("load current rollback epoch: %w", err)
	}
	return epoch, pending, nil
}

func (s *Store) SettleRollbackMissingRequest(ctx context.Context, lease ConfigSwitchLease, epoch int64,
	requestID uuid.UUID, submissionID int64) (bool, error) {
	if epoch <= 0 || requestID == uuid.Nil || submissionID <= 0 {
		return false, errors.New("settle missing rollback request requires an epoch, request and submission")
	}
	const event = "request.snapshot_rollback"
	settled := false
	var tenantID string
	var quotaCharged int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		var status string
		var actorSubmissionID pgtype.Int8
		if err := tx.QueryRow(ctx, `SELECT tenant_id, status, actor_submission_id
FROM vela.agent_requests WHERE id = $1 AND binding_id = $2 FOR UPDATE`, requestID, lease.BindingID).
			Scan(&tenantID, &status, &actorSubmissionID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("load missing rollback request: %w", err)
		}
		if status != "admitted" || !actorSubmissionID.Valid || actorSubmissionID.Int64 != submissionID {
			return nil
		}
		result, err := json.Marshal(map[string]string{"status": "unknown_submission", "reason": domain.RollbackReasonSnapshot})
		if err != nil {
			return err
		}
		charged, err := s.settleRequestTx(ctx, s.queries.WithTx(tx), domain.SettleRequestInput{
			ID: requestID, Status: "failed", Result: result, LastError: "actor no longer has this submission",
		}, nil, false)
		if err != nil {
			return err
		}
		quotaCharged, settled = charged, true
		if !s.businessAudit {
			return nil
		}
		return s.enqueueBusinessAudit(ctx, tx, fmt.Sprintf("%s:%d:%s", event, epoch, requestID),
			AuditEvent{TenantID: &tenantID, Event: event, Result: audit.ResultSuccess, Actor: "recovery"},
			rollbackAuditAttrs(lease.BindingID, epoch, map[string]any{
				"request_id": requestID, "submission_id": submissionID,
			}))
	})
	if err != nil {
		return false, fmt.Errorf("settle missing rollback request: %w", err)
	}
	if settled {
		metrics.AddTenantTokensUsed(quotaCharged)
		if !s.businessAudit {
			audit.Log(s.logger(), event, audit.ResultSuccess, "binding_id", lease.BindingID,
				"request_id", requestID, "submission_id", submissionID, "revert_epoch", epoch)
		}
	}
	return settled, nil
}

func (s *Store) RecordRollbackChildLoss(ctx context.Context, lease ConfigSwitchLease, epoch int64,
	receiptID uuid.UUID, createdSubmissionID int64) (bool, error) {
	if epoch <= 0 || receiptID == uuid.Nil || createdSubmissionID <= 0 {
		return false, errors.New("rollback child loss requires an epoch, receipt and submission")
	}
	const event = "request.input.snapshot_rollback"
	added := false
	var tenantID string
	var requestID uuid.UUID
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		var agentID uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT r.tenant_id, r.agent_id, r.id
FROM vela.request_input_receipts i JOIN vela.agent_requests r ON r.id = i.request_uuid
WHERE r.binding_id = $1 AND i.id = $2 AND i.wait_id IS NULL AND i.kind = 'message'
  AND i.state = 'accepted' AND i.accepted_at IS NOT NULL AND i.created_submission_id = $3
FOR UPDATE OF r`, lease.BindingID, receiptID, createdSubmissionID).Scan(&tenantID, &agentID, &requestID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("load rollback child receipt: %w", err)
		}
		created := createdSubmissionID
		count, err := insertRollbackNotice(ctx, tx, tenantID, agentID, requestID, lease.BindingID, epoch,
			domain.RollbackNotice{ReceiptID: &receiptID, CreatedSubmissionID: &created, Reason: domain.RollbackReasonSnapshot})
		if err != nil || count == 0 {
			return err
		}
		added = true
		if _, err := tx.Exec(ctx, `UPDATE vela.agent_requests SET updated_at = clock_timestamp() WHERE id = $1`, requestID); err != nil {
			return fmt.Errorf("advance request updatedAt: %w", err)
		}
		if !s.businessAudit {
			return nil
		}
		return s.enqueueBusinessAudit(ctx, tx, fmt.Sprintf("%s:%d:%s:%d", event, epoch, receiptID, createdSubmissionID),
			AuditEvent{TenantID: &tenantID, Event: event, Result: audit.ResultSuccess, Actor: "recovery"},
			rollbackAuditAttrs(lease.BindingID, epoch, map[string]any{
				"request_id": requestID, "receipt_id": receiptID, "created_submission_id": createdSubmissionID,
			}))
	})
	if err != nil {
		return false, fmt.Errorf("record rollback child loss: %w", err)
	}
	if added && !s.businessAudit {
		audit.Log(s.logger(), event, audit.ResultSuccess, "binding_id", lease.BindingID, "request_id", requestID,
			"receipt_id", receiptID, "created_submission_id", createdSubmissionID, "revert_epoch", epoch)
	}
	return added, nil
}

func (s *Store) CompleteRollbackReconciliation(ctx context.Context, lease ConfigSwitchLease, epoch int64) (int, error) {
	if epoch <= 0 {
		return 0, errors.New("completing rollback reconciliation requires an epoch")
	}
	inserted, marked := 0, 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `WITH inserted AS (
    INSERT INTO vela.request_rollback_notices
        (tenant_id, agent_id, request_uuid, binding_id, revert_epoch, reason)
    SELECT r.tenant_id, r.agent_id, r.id, $1, $2, $3
    FROM vela.agent_requests r
    WHERE r.binding_id = $1 AND (
        r.status IN ('queued', 'admitted')
        OR EXISTS (SELECT FROM vela.rollback_runtime_refs f
                   WHERE f.binding_id = $1 AND f.revert_epoch = $2
                     AND f.kind = 'request' AND f.request_uuid = r.id))
    ON CONFLICT DO NOTHING RETURNING request_uuid
), touched AS (
    UPDATE vela.agent_requests SET updated_at = clock_timestamp()
    WHERE id IN (SELECT request_uuid FROM inserted) RETURNING id
), complete AS (
    UPDATE vela.binding_rollback_states
    SET reconciled_epoch = GREATEST(reconciled_epoch, $2), updated_at = clock_timestamp()
    WHERE binding_id = $1 AND revert_epoch >= $2 AND NOT EXISTS (
        SELECT FROM vela.rollback_runtime_refs p
        WHERE p.binding_id = $1 AND p.revert_epoch = $2 AND p.outcome = 'pending')
    RETURNING binding_id
)
SELECT (SELECT count(*) FROM inserted), (SELECT count(*) FROM complete)`,
			lease.BindingID, epoch, domain.RollbackReasonWorkspace).Scan(&inserted, &marked)
		if err != nil {
			return fmt.Errorf("complete rollback reconciliation: %w", err)
		}
		if marked != 1 {
			return domain.ErrAggregateStateChanged
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("complete rollback reconciliation: %w", err)
	}
	return inserted, nil
}

func rollbackAuditAttrs(bindingID uuid.UUID, epoch int64, attrs map[string]any) map[string]any {
	attrs["binding_id"], attrs["revert_epoch"] = bindingID, epoch
	return attrs
}
