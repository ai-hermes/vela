package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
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

// BeginRollbackEpoch advances the binding's Revert epoch once under the active
// recovery lease and captures every runtime reference that existed at Revert.
// References are keyed by (binding, revert_epoch, submission_id), so objects
// created after recovery cannot be mistaken for an earlier epoch.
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
SET revert_epoch = vela.binding_rollback_states.revert_epoch + 1, updated_at = clock_timestamp()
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
