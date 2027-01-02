package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// NoticeUnverifiedRollbackMessage records possible loss when a snapshot-based
// recovery lacks a usable capture boundary. The caller must have finished GET
// reconciliation. The original acceptance and receipt are untouched.
func (s *Store) NoticeUnverifiedRollbackMessage(ctx context.Context, lease ConfigSwitchLease, revertEpoch int64, receiptID uuid.UUID) (bool, error) {
	if revertEpoch <= 0 || receiptID == uuid.Nil {
		return false, errors.New("rollback message notice requires an epoch and receipt")
	}
	const event = "request.input.snapshot_rollback"
	var tenantID string
	var agentID, requestID uuid.UUID
	added := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := lockRollbackLease(ctx, tx, lease); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT r.tenant_id, r.agent_id, r.id FROM vela.agent_requests r
JOIN vela.request_input_receipts i ON i.request_uuid = r.id
WHERE r.binding_id = $1 AND i.id = $2 AND i.wait_id IS NULL AND i.kind = 'message'
  AND i.state = 'accepted' AND i.accepted_at IS NOT NULL AND i.created_submission_id IS NULL
FOR UPDATE OF r`, lease.BindingID, receiptID).Scan(&tenantID, &agentID, &requestID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		notice := domain.RollbackNotice{ReceiptID: &receiptID, Reason: domain.RollbackReasonSnapshot}
		added, err = insertRollbackNotice(ctx, tx, tenantID, agentID, requestID, lease.BindingID, revertEpoch, notice)
		if err != nil || added == 0 {
			return err
		}
		if _, err := s.queries.WithTx(tx).TouchRequestUpdatedAt(ctx, requestID); err != nil || !s.businessAudit {
			return err
		}
		return s.enqueueBusinessAudit(ctx, tx, fmt.Sprintf("%s:%d:%s", event, revertEpoch, receiptID),
			AuditEvent{TenantID: &tenantID, Event: event, Result: audit.ResultSuccess, Actor: "recovery"},
			map[string]any{"binding_id": lease.BindingID, "request_id": requestID, "receipt_id": receiptID, "revert_epoch": revertEpoch})
	})
	if err != nil {
		return false, fmt.Errorf("record rollback message notice: %w", err)
	}
	if added != 0 && !s.businessAudit {
		audit.Log(s.logger(), event, audit.ResultSuccess, "tenant_id", tenantID, "binding_id", lease.BindingID,
			"request_id", requestID, "receipt_id", receiptID, "revert_epoch", revertEpoch)
	}
	return added != 0, nil
}
