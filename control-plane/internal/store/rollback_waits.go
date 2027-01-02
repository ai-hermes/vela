package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CompensateRollbackWait applies a verified GET result after snapshot-based
// recovery has reconciled all old runtime references. A nil pending means GET
// found the submission without that target. The caller settles a missing submission.
func (s *Store) CompensateRollbackWait(ctx context.Context, lease ConfigSwitchLease, revertEpoch int64,
	requestID, oldWaitID uuid.UUID, pending *domain.PendingInput) (uuid.UUID, error) {
	if revertEpoch <= 0 || requestID == uuid.Nil || oldWaitID == uuid.Nil {
		return uuid.Nil, errors.New("rollback wait compensation requires an epoch, request and wait")
	}
	const event = "request.wait.snapshot_rollback"
	newWaitID, applied := uuid.Nil, false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		now, err := lockRollbackLease(ctx, tx, lease)
		if err != nil {
			return err
		}
		var tenantID, requestStatus string
		var agentID uuid.UUID
		var submissionID *int64
		if err := tx.QueryRow(ctx, `SELECT tenant_id, agent_id, status, actor_submission_id
FROM vela.agent_requests WHERE id = $1 AND binding_id = $2 FOR UPDATE`, requestID, lease.BindingID).
			Scan(&tenantID, &agentID, &requestStatus, &submissionID); err != nil {
			return fmt.Errorf("load rollback request: %w", err)
		}
		if requestStatus != "admitted" || submissionID == nil {
			return nil
		}
		var pendingID, kind string
		err = tx.QueryRow(ctx, `UPDATE vela.request_waits
SET state = 'void', resolution_source = 'runtime', resolution = NULL,
    display = display - 'arguments', last_rejection = NULL, last_rejection_status = NULL,
    last_error = $4, cleared_at = COALESCE(cleared_at, clock_timestamp()),
    lease_owner = NULL, lease_expires_at = NULL, next_attempt_at = NULL, updated_at = clock_timestamp()
WHERE id = $1 AND request_uuid = $2 AND submission_id = $3 AND subject_type = 'submission_input'
  AND state = 'accepted' AND accepted_at IS NOT NULL
  AND kind IN ('tool_approval', 'tool_recovery', 'clarification')
RETURNING pending_id, kind`, oldWaitID, requestID, *submissionID, domain.RollbackReasonSnapshot).Scan(&pendingID, &kind)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("void old rollback wait: %w", err)
		}
		applied = true
		if _, err := tx.Exec(ctx, `UPDATE vela.request_input_receipts
SET payload = '{}'::jsonb WHERE wait_id = $1 AND payload <> '{}'::jsonb`, oldWaitID); err != nil {
			return fmt.Errorf("clear rollback wait receipt payloads: %w", err)
		}
		if pending != nil {
			if pending.ID != pendingID || pending.Kind != kind {
				return errors.New("rollback pending input does not match the old wait")
			}
			display, err := marshalWaitDisplay(*pending)
			if err != nil {
				return err
			}
			deadline := waitDeadline(*pending, now)
			err = tx.QueryRow(ctx, `INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
VALUES ($1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10)
RETURNING id`, tenantID, agentID, requestID, *submissionID, pendingID,
				kind, nullableText(pending.Name), nullableText(pending.CallID), display, deadline).Scan(&newWaitID)
			if err != nil {
				return fmt.Errorf("open rollback wait: %w", err)
			}
			notice := domain.RollbackNotice{WaitID: &oldWaitID, Reason: domain.RollbackReasonSnapshot}
			if _, err := insertRollbackNotice(ctx, tx, tenantID, agentID, requestID, lease.BindingID, revertEpoch, notice); err != nil {
				return err
			}
			q := s.queries.WithTx(tx)
			if _, err := q.TouchRequestUpdatedAt(ctx, requestID); err != nil {
				return fmt.Errorf("advance request updatedAt: %w", err)
			}
			request, err := q.GetRequestByID(ctx, requestID)
			if err != nil {
				return fmt.Errorf("load request for callback outbox: %w", err)
			}
			key := fmt.Sprintf("%s:%s:%s", callback.EventWaiting, requestID, newWaitID)
			if err := insertCallbackDeliveryTx(ctx, q, request, callback.EventWaiting, key, request.VelaAgentRequest.UpdatedAt.Time,
				true, &callback.PendingInputPayload{ID: pending.ID, Kind: kind, Name: pending.Name, Summary: pending.Summary, DeadlineAt: deadline}, nil); err != nil {
				return err
			}
		}
		if !s.businessAudit {
			return nil
		}
		attrs := map[string]any{"binding_id": lease.BindingID, "request_id": requestID, "wait_id": oldWaitID, "revert_epoch": revertEpoch}
		if newWaitID != uuid.Nil {
			attrs["replacement_wait_id"] = newWaitID
		}
		return s.enqueueBusinessAudit(ctx, tx, event+":"+oldWaitID.String(),
			AuditEvent{TenantID: &tenantID, Event: event, Result: audit.ResultSuccess, Actor: "recovery"}, attrs)
	})
	if err != nil {
		return uuid.Nil, fmt.Errorf("compensate rollback wait: %w", err)
	}
	if applied && !s.businessAudit {
		audit.Log(s.logger(), event, audit.ResultSuccess, "binding_id", lease.BindingID,
			"request_id", requestID, "wait_id", oldWaitID, "replacement_wait_id", newWaitID, "revert_epoch", revertEpoch)
	}
	return newWaitID, nil
}

func lockRollbackLease(ctx context.Context, tx pgx.Tx, lease ConfigSwitchLease) (time.Time, error) {
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp() FROM vela.aggregate_bindings a
WHERE `+switchDrainOwner+` FOR NO KEY UPDATE OF a`, lease.BindingID, lease.Owner, lease.Epoch).Scan(&now)
	return now, aggregateLeaseError(err)
}
