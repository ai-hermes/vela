package store

import (
	"context"
	"regexp"
	"strings"
	"unicode"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const emergencyStopAuditEvent = "aggregate.emergency_stop"

var auditIncidentReference = regexp.MustCompile(`^[A-Z]{2,12}-[0-9]{1,12}$`)

func redactAuditReason(reason string) string {
	clean := strings.TrimSpace(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			return ' '
		}
		return r
	}, reason))
	// A free-form reason can contain credentials in an arbitrary format.
	if !auditIncidentReference.MatchString(clean) {
		clean = "[REDACTED]"
	}
	return clean
}

func emergencyAdminAuditAttrs(reason string) map[string]any {
	return map[string]any{"reason": redactAuditReason(reason)}
}

func emergencyRecoveryAuditAttrs(agentID uuid.UUID, aggregateID, action, reason string) map[string]any {
	attrs := emergencyAdminAuditAttrs(reason)
	attrs["agentId"], attrs["aggregateId"], attrs["action"] = agentID, aggregateID, action
	if action == "force_reset" {
		attrs["forced"] = true
	}
	return attrs
}

func addEmergencyBindingEvidence(attrs map[string]any, binding domain.Binding) {
	attrs["binding_id"], attrs["actor_uid"], attrs["actor_name"] = binding.ID, binding.ActorUID, binding.ActorName
	attrs["cluster_id"], attrs["atespace"] = binding.ClusterID, binding.Atespace
}

func emergencyAttemptSource(bindingID uuid.UUID, owner string) string {
	return emergencyStopAuditEvent + ":" + bindingID.String() + ":" + owner
}

func (s *Store) enqueueEmergencyAttempt(ctx context.Context, tx pgx.Tx, binding domain.Binding, owner, action, result string, attrs map[string]any) error {
	attrs["agentId"], attrs["aggregateId"], attrs["action"] = binding.AgentID, binding.AggregateID, action
	addEmergencyBindingEvidence(attrs, binding)
	return s.enqueueBusinessAudit(ctx, tx, emergencyAttemptSource(binding.ID, owner), AuditEvent{
		TenantID: &binding.TenantID, Event: emergencyStopAuditEvent, Result: result, Actor: "system",
	}, attrs)
}

func (s *Store) commitEmergencyAudit(ctx context.Context, tx pgx.Tx, event string) error {
	err := tx.Commit(ctx)
	if err != nil && s.businessAudit {
		s.reportBusinessAuditFailure(event)
	}
	return err
}

func (s *Store) settleEmergencyOrphan(ctx context.Context, bindingID uuid.UUID, owner, result, query string, args ...any) (bool, error) {
	if !s.businessAudit {
		tag, err := s.pool.Exec(ctx, query, args...)
		return tag.RowsAffected() == 1, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	binding := domain.Binding{ID: bindingID}
	err = tx.QueryRow(ctx, query+` RETURNING tenant_id, agent_id, aggregate_id, cluster_id, atespace, actor_name, actor_uid`,
		args...).Scan(&binding.TenantID, &binding.AgentID, &binding.AggregateID, &binding.ClusterID,
		&binding.Atespace, &binding.ActorName, &binding.ActorUID)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := s.enqueueEmergencyAttempt(ctx, tx, binding, owner, "orphan_cleanup", result, map[string]any{}); err != nil {
		return false, err
	}
	if err := s.commitEmergencyAudit(ctx, tx, emergencyStopAuditEvent); err != nil {
		return false, err
	}
	return true, nil
}

func emergencySwitchAuditEvent(tenantID string, enable bool) string {
	scope := "tenant"
	if tenantID == "" {
		scope = "global"
	}
	if enable {
		return scope + ".suspend"
	}
	return scope + ".resume"
}

func (s *Store) recordEmergencyAdminFailure(ctx context.Context, tenantID, event, operator string, attributable bool, err error, attrs map[string]any) {
	if attributable && err != nil {
		s.RecordAdminAuditFailure(ctx, tenantID, event, operator, attrs)
	}
}
