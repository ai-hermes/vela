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

func (s *Store) enqueueAdminAudit(ctx context.Context, tx pgx.Tx, tenantID, event, result, principal string, attrs map[string]any) error {
	return s.enqueueAdminAuditWithSource(ctx, tx, event+":"+uuid.NewString(), tenantID, event, result, principal, attrs)
}

func (s *Store) enqueueAdminAuditWithSource(ctx context.Context, tx pgx.Tx, sourceID, tenantID, event, result, principal string, attrs map[string]any) error {
	if attrs == nil {
		attrs = make(map[string]any)
	}
	if principal != "" {
		attrs["admin_principal"] = principal
	}
	entry := AuditEvent{Event: event, Result: result, Actor: "admin"}
	if tenantID != "" {
		entry.TenantID = &tenantID
	}
	return s.enqueueBusinessAudit(ctx, tx, sourceID, entry, attrs)
}

func (s *Store) enqueueBusinessAudit(ctx context.Context, tx pgx.Tx, sourceID string, entry AuditEvent, attrs map[string]any) error {
	attrs["occurredAt"] = time.Now().UTC()
	raw, err := json.Marshal(attrs)
	if err == nil {
		entry.Attrs = raw
		err = EnqueueAuditEvent(ctx, tx, sourceID, entry)
	}
	if err != nil {
		s.reportBusinessAuditFailure(entry.Event)
	}
	return err
}

func (s *Store) reportBusinessAuditFailure(event string) {
	metrics.AddAuditWriteFailures("control_outbox", 1)
	s.logger().Error("write control-plane audit outbox failed", "event", event)
}

// RecordAdminAuditFailure preserves attributable attempts that made no durable
// business change. The caller must establish tenant ownership first, or pass
// an empty tenant ID for a platform operation.
func (s *Store) RecordAdminAuditFailure(ctx context.Context, tenantID, event, principal string, attrs map[string]any) {
	s.recordAuditFailure(ctx, event, func(tx pgx.Tx) error {
		return s.enqueueAdminAudit(ctx, tx, tenantID, event, audit.ResultFailure, principal, attrs)
	})
}

func (s *Store) recordAuditFailure(ctx context.Context, event string, enqueue func(pgx.Tx) error) {
	if !s.businessAudit {
		return
	}
	var enqueueErr error
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		enqueueErr = enqueue(tx)
		return enqueueErr
	})
	if err != nil && enqueueErr == nil {
		s.reportBusinessAuditFailure(event)
	}
}

const auditEventConfigBundlePublish = "config_bundle.publish"

type ConfigBundleSkillLicenseAudit struct {
	AgentID   uuid.UUID
	Ref       domain.ConfigReference
	Decisions []domain.SkillLicenseAuditDecision
}

func SkillLicenseAuditAttrs(agentID uuid.UUID, ref domain.ConfigReference, decisions []domain.SkillLicenseAuditDecision) map[string]any {
	attrs := map[string]any{"agentId": agentID, "revisionId": ref.RevisionID}
	if len(decisions) > 0 {
		attrs["configDigest"] = ref.Digest
		attrs["skillLicenseDecisions"] = decisions
	}
	return attrs
}

func (s *Store) enqueueConfigBundleLicenseAudit(ctx context.Context, tx pgx.Tx, tenantID, source, result string, evidence ConfigBundleSkillLicenseAudit) error {
	entry := AuditEvent{TenantID: &tenantID, Event: auditEventConfigBundlePublish, Result: result, Actor: "system"}
	return s.enqueueBusinessAudit(ctx, tx, entry.Event+":"+source, entry,
		SkillLicenseAuditAttrs(evidence.AgentID, evidence.Ref, evidence.Decisions))
}

// RecordConfigBundleLicenseDenial records a declined background publication.
func (s *Store) RecordConfigBundleLicenseDenial(ctx context.Context, tenantID string, evidence ConfigBundleSkillLicenseAudit) {
	if !s.businessAudit || len(evidence.Decisions) == 0 {
		return
	}
	denial := evidence.Decisions[len(evidence.Decisions)-1]
	if denial.Decision != "deny" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	source := fmt.Sprintf("denied:%q:%s:%q:%s:%q:%s:%s", tenantID, evidence.AgentID,
		evidence.Ref.RevisionID, evidence.Ref.Digest, denial.Image, denial.PolicyVersion, denial.ReasonCode)
	s.recordAuditFailure(ctx, auditEventConfigBundlePublish, func(tx pgx.Tx) error {
		return s.enqueueConfigBundleLicenseAudit(ctx, tx, tenantID, source, audit.ResultFailure, evidence)
	})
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

type AuditEventCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

type AuditEventRow struct {
	AuditEventCursor
	Event  string
	Result string
	Actor  string
	Attrs  json.RawMessage
}

var ErrInvalidAuditEventCursor = errors.New("invalid audit event cursor")

// Use the same visibility predicate for the anchor and the page.
const visibleAuditEvents = ` FROM vela.audit_events
	WHERE tenant_id = $1
		AND actor IN ('admin', 'tenant', 'system', 'runtime')
		AND result IN ('success', 'failure', 'denied')
		AND (event IN ('tenant.suspend', 'tenant.resume', 'aggregate.emergency_stop',
			'tenant_quota.update', 'config_revision.activate', 'config_revision.restore',
			'config_revision.reject', 'config_revision.archive', 'agent.run_budget.update', 'request.policy',
			'policy.decision.resolve', 'tool.settled', 'tool.audit_gap')
			OR (event = 'aggregate.reset' AND attrs @> '{"forced":true}'))`

func (s *Store) ListAuditEvents(ctx context.Context, tenantID string, cursor *AuditEventCursor, limit int) ([]AuditEventRow, error) {
	if cursor != nil && !cursor.CreatedAt.Equal(cursor.CreatedAt.Truncate(time.Microsecond)) {
		return nil, ErrInvalidAuditEventCursor
	}
	var events []AuditEventRow
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		// Scope the runtime role's row-level read policy to this transaction.
		if _, err := tx.Exec(ctx, `SELECT set_config('vela.audit_tenant_id', $1, true)`, tenantID); err != nil {
			return fmt.Errorf("scope audit event read: %w", err)
		}
		query := `SELECT id, created_at, event, result, actor, attrs` + visibleAuditEvents
		args := []any{tenantID, limit}
		if cursor != nil {
			var exists bool
			err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1`+visibleAuditEvents+`
				AND id = $2 AND created_at = $3)`, tenantID, cursor.ID, cursor.CreatedAt).Scan(&exists)
			if err != nil {
				return fmt.Errorf("check audit event cursor: %w", err)
			}
			if !exists {
				return ErrInvalidAuditEventCursor
			}
			query += ` AND (created_at, id) < ($3, $4)`
			args = append(args, cursor.CreatedAt, cursor.ID)
		}
		rows, err := tx.Query(ctx, query+` ORDER BY created_at DESC, id DESC LIMIT $2`, args...)
		if err != nil {
			return err
		}
		events, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (AuditEventRow, error) {
			var event AuditEventRow
			err := row.Scan(&event.ID, &event.CreatedAt, &event.Event, &event.Result, &event.Actor, &event.Attrs)
			return event, err
		})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list audit events: %w", err)
	}
	return events, nil
}
