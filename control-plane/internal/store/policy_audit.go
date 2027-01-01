package store

import (
	"context"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) enqueuePolicyAudit(ctx context.Context, tx pgx.Tx, tenantID string, requestID uuid.UUID, evidence *domain.PolicyAudit, attemptID string) error {
	if !s.businessAudit || evidence == nil || tenantID == "" || evidence.ActionID == "" {
		return nil
	}
	entry := AuditEvent{TenantID: &tenantID, Event: "request.policy", Result: evidence.Result, Actor: "system"}
	if evidence.Phase == domain.PolicyAuditCallback {
		entry.Event = "policy.decision.resolve"
	}
	if evidence.Actor != "" {
		entry.Actor = evidence.Actor
	}
	attrs := map[string]any{"policyDecisionId": evidence.ActionID, "decision": evidence.Decision}
	if requestID != uuid.Nil {
		attrs["requestId"] = requestID
	}
	if evidence.ReasonCode != "" {
		attrs["reason"] = evidence.ReasonCode
	} else if evidence.Reason != "" {
		attrs["reason"] = redactAuditReason(evidence.Reason)
	}
	sourceID := entry.Event + ":" + evidence.Phase + ":" + evidence.ActionID + attemptID
	return s.enqueueBusinessAudit(ctx, tx, sourceID, entry, attrs)
}

// RecordPolicyAudit records an attributable outcome without a business write.
func (s *Store) RecordPolicyAudit(ctx context.Context, tenantID string, requestID uuid.UUID, evidence domain.PolicyAudit) {
	if !s.businessAudit {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	var attemptID string
	if evidence.Phase == domain.PolicyAuditCallback {
		attemptID = ":" + uuid.NewString()
	}
	var enqueueErr error
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		enqueueErr = s.enqueuePolicyAudit(ctx, tx, tenantID, requestID, &evidence, attemptID)
		return enqueueErr
	})
	if err != nil && enqueueErr == nil {
		if evidence.Phase == domain.PolicyAuditCallback {
			s.reportBusinessAuditFailure("policy.decision.resolve")
		} else {
			s.reportBusinessAuditFailure("request.policy")
		}
	}
}
