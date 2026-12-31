package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// AuditEvent contains the evidence to enqueue. A nil tenant identifies the platform chain.
type AuditEvent struct {
	TenantID *string         `json:"tenant_id"`
	Event    string          `json:"event"`
	Result   string          `json:"result"`
	Actor    string          `json:"actor"`
	Attrs    json.RawMessage `json:"attrs"`
}

// EnqueueAuditEvent uses the caller's transaction. Replays must use the same globally scoped source ID.
func EnqueueAuditEvent(ctx context.Context, tx pgx.Tx, sourceID string, event AuditEvent) error {
	attrs, err := domain.CanonicalAuditAttrs(event.Attrs)
	if err != nil {
		return fmt.Errorf("encode audit attrs: %w", err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO vela.audit_outbox (source_id, id, tenant_id, event, result, actor, attrs)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (source_id) DO NOTHING`,
		sourceID, uuid.New(), event.TenantID, event.Event, event.Result, event.Actor, attrs)
	if err != nil {
		return fmt.Errorf("enqueue audit event: %w", err)
	}
	return nil
}

func auditCreatedAt(now time.Time, previous *time.Time) time.Time {
	now = now.UTC().Truncate(time.Microsecond)
	if previous != nil && !now.After(*previous) {
		return previous.UTC().Add(time.Microsecond)
	}
	return now
}

func canonicalAuditRow(id uuid.UUID, event AuditEvent, created time.Time) ([]byte, error) {
	row, err := json.Marshal(struct {
		AuditEvent
		ID        uuid.UUID `json:"id"`
		CreatedAt string    `json:"created_at"`
	}{event, id, created.UTC().Format("2006-01-02T15:04:05.000000Z")})
	if err != nil {
		return nil, err
	}
	return domain.CanonicalJSON(row)
}

// AppendPendingAuditEvents commits each append and its outbox acknowledgement together.
func (s *Store) AppendPendingAuditEvents(ctx context.Context, limit int) (int, error) {
	for count := range limit {
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			var event AuditEvent
			var id uuid.UUID
			var source string
			var previous *time.Time
			var now time.Time
			var prevHash []byte
			if err := tx.QueryRow(ctx, `SELECT * FROM vela.claim_audit_event()`).Scan(
				&source, &id, &event.TenantID, &event.Event, &event.Result, &event.Actor,
				&event.Attrs, &previous, &prevHash, &now); err != nil {
				return err
			}
			created := auditCreatedAt(now, previous)
			row, err := canonicalAuditRow(id, event, created)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `SELECT vela.finish_audit_event($1, $2, $3, $4)`, source, created, prevHash, row)
			return err
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return count, nil
		}
		if err != nil {
			return count, fmt.Errorf("append audit event: %w", err)
		}
	}
	return max(0, limit), nil
}

func (s *Store) AuditOutboxBacklog(ctx context.Context) (count int64, age float64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT count(*), GREATEST(0, EXTRACT(EPOCH FROM clock_timestamp() - min(enqueued_at)))::float8
		FROM vela.audit_outbox WHERE consumed_at IS NULL`).Scan(&count, &age)
	return count, age, err
}

func (s *Store) AuditStorePrivilegedRuntime(ctx context.Context) (bool, error) {
	var privileged bool
	err := s.pool.QueryRow(ctx, `SELECT current_setting('is_superuser') = 'on'
		OR bool_or(pg_has_role(relowner, 'USAGE') OR has_table_privilege(oid, 'DELETE,TRUNCATE')
			OR has_any_column_privilege(oid, 'INSERT,UPDATE'))
		FROM pg_catalog.pg_class WHERE oid IN ('vela.audit_events'::regclass, 'vela.audit_chain_heads'::regclass)`).Scan(&privileged)
	return privileged, err
}
