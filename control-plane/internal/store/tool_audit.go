package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ToolAuditSource struct {
	RequestID, BindingID uuid.UUID
	TenantID             string
	SubmissionID         int64
}

type ToolAuditCursor struct {
	actor.ToolAuditProgress
	Revision           int64 `json:"-"`
	AckedSeq           int64
	LastImportedSeq    int64
	WriteFailuresTotal uint64
	ReachedFinal       bool
	HasGap             bool
	CloseReason        actor.ToolAuditGapReason
}

type ToolAuditOutboxEntry struct {
	SourceID string
	Event    AuditEvent
}

func (s *Store) ListToolAuditRequests(ctx context.Context, after, bindingID uuid.UUID, limit int) ([]domain.Request, error) {
	var binding *uuid.UUID
	if bindingID != uuid.Nil {
		binding = &bindingID
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.agent_id, r.tenant_id, r.binding_id, r.harness_id, r.aggregate_id, r.actor_submission_id
		FROM vela.tool_audit_collection c JOIN vela.agent_requests r ON r.id = c.request_id
		WHERE c.request_id > $1 AND NOT c.closed AND r.binding_id = c.binding_id AND r.actor_submission_id = c.submission_id
		  AND ($2::uuid IS NULL OR c.binding_id = $2)
		ORDER BY c.request_id LIMIT $3`, after, binding, limit)
	if err != nil {
		return nil, fmt.Errorf("list open tool audit sources: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (req domain.Request, err error) {
		err = row.Scan(&req.ID, &req.AgentID, &req.TenantID, &req.BindingID, &req.HarnessID, &req.AggregateID, &req.ActorSubmissionID)
		return
	})
}

func (s *Store) LoadToolAuditCursor(ctx context.Context, source ToolAuditSource) (cursor ToolAuditCursor, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT c.cursor, c.revision FROM vela.tool_audit_collection c
		JOIN vela.agent_requests r ON r.id = c.request_id
		WHERE c.request_id = $1 AND c.binding_id = $2 AND c.submission_id = $3 AND r.tenant_id = $4`,
		source.RequestID, source.BindingID, source.SubmissionID, source.TenantID).Scan(&cursor, &cursor.Revision)
	return
}

func (s *Store) CommitToolAudit(ctx context.Context, source ToolAuditSource, cursor ToolAuditCursor, entries []ToolAuditOutboxEntry) (bool, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		closed := cursor.CloseReason != "" || (cursor.ReachedFinal && cursor.AckedSeq == cursor.CommittedSeq)
		var revision int64
		if err := tx.QueryRow(ctx, `
			UPDATE vela.tool_audit_collection c
			SET revision = c.revision + 1, cursor = $6, closed = $7
			FROM vela.agent_requests r
			WHERE c.request_id = $1 AND c.binding_id = $2 AND c.submission_id = $3
			  AND r.id = c.request_id AND r.binding_id = c.binding_id AND r.actor_submission_id = c.submission_id
			  AND r.tenant_id = $4 AND c.revision = $5 AND NOT c.closed
			RETURNING c.revision`,
			source.RequestID, source.BindingID, source.SubmissionID, source.TenantID, cursor.Revision, cursor, closed).Scan(&revision); err != nil {
			return err
		}
		for _, entry := range entries {
			if err := EnqueueAuditEvent(ctx, tx, entry.SourceID, entry.Event); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
