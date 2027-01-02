package store

import (
	"context"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// RecordRollbackNotices appends idempotent notices and advances updatedAt.
func (s *Store) RecordRollbackNotices(ctx context.Context, requestID uuid.UUID, revertEpoch int64, notices []domain.RollbackNotice) (int, error) {
	if requestID == uuid.Nil || revertEpoch < 0 {
		return 0, fmt.Errorf("record rollback notices: invalid request or revert epoch")
	}
	for _, notice := range notices {
		if err := domain.ValidateRollbackNotice(notice); err != nil {
			return 0, fmt.Errorf("record rollback notices: %w", err)
		}
	}
	if len(notices) == 0 {
		return 0, nil
	}
	inserted := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var tenantID string
		var agentID, bindingID uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT tenant_id, agent_id, binding_id
FROM vela.agent_requests WHERE id = $1 FOR UPDATE`, requestID).Scan(&tenantID, &agentID, &bindingID); err != nil {
			return fmt.Errorf("load request: %w", err)
		}
		for _, notice := range notices {
			added, err := insertRollbackNotice(ctx, tx, tenantID, agentID, requestID, bindingID, revertEpoch, notice)
			if err != nil {
				return err
			}
			inserted += added
		}
		if inserted > 0 {
			if _, err := tx.Exec(ctx, `UPDATE vela.agent_requests
SET updated_at = clock_timestamp() WHERE id = $1`, requestID); err != nil {
				return fmt.Errorf("advance request updatedAt: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("record rollback notices: %w", err)
	}
	return inserted, nil
}

func insertRollbackNotice(ctx context.Context, tx pgx.Tx, tenantID string, agentID, requestID, bindingID uuid.UUID,
	revertEpoch int64, notice domain.RollbackNotice) (int, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO vela.request_rollback_notices
    (tenant_id, agent_id, request_uuid, binding_id, revert_epoch,
     receipt_id, wait_id, created_submission_id, reason)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING`,
		tenantID, agentID, requestID, bindingID, revertEpoch,
		notice.ReceiptID, notice.WaitID, notice.CreatedSubmissionID, notice.Reason)
	if err != nil {
		return 0, fmt.Errorf("insert rollback notice: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ListRollbackNotices returns one request's notices in persistence order.
func (s *Store) ListRollbackNotices(ctx context.Context, tenantID string, requestID uuid.UUID) ([]domain.RollbackNotice, error) {
	rows, err := s.pool.Query(ctx, `SELECT receipt_id, wait_id, created_submission_id, reason
FROM vela.request_rollback_notices
WHERE tenant_id = $1 AND request_uuid = $2 ORDER BY id`, tenantID, requestID)
	if err != nil {
		return nil, fmt.Errorf("list rollback notices: %w", err)
	}
	defer rows.Close()
	notices := make([]domain.RollbackNotice, 0)
	for rows.Next() {
		var receipt, wait uuid.NullUUID
		var created pgtype.Int8
		var reason string
		if err := rows.Scan(&receipt, &wait, &created, &reason); err != nil {
			return nil, fmt.Errorf("scan rollback notice: %w", err)
		}
		notice := domain.RollbackNotice{Reason: reason}
		if receipt.Valid {
			value := receipt.UUID
			notice.ReceiptID = &value
		}
		if wait.Valid {
			value := wait.UUID
			notice.WaitID = &value
		}
		if created.Valid {
			value := created.Int64
			notice.CreatedSubmissionID = &value
		}
		notices = append(notices, notice)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list rollback notices: %w", err)
	}
	return notices, nil
}
