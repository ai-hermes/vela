package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/google/uuid"
)

// PolicyDecisionStore is the control-plane persistence used to continue a
// policy-allowed input action or record a policy-denied rejection.
type PolicyDecisionStore interface {
	ResolveTenantInput(context.Context, domain.TenantInputParams) (domain.TenantInputResult, error)
	PrepareMessageInput(context.Context, domain.MessageInputPrepareParams) (domain.MessageInputPrepareResult, error)
	RecordPolicyRejectedReceipt(context.Context, domain.RequestWait, domain.PolicyAction, int, string) error
}

// PolicyDecisionHandler resolves a policy_decision wait by continuing the
// stored input action (allow) or recording its permanent rejection (deny /
// timeout / missing decision). It never logs payloads or secrets.
type PolicyDecisionHandler struct {
	Store  PolicyDecisionStore
	Logger *slog.Logger
}

func (h PolicyDecisionHandler) logger() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}
	return slog.Default()
}

func (h PolicyDecisionHandler) Deliver(ctx context.Context, wait domain.RequestWait, request domain.Request) error {
	if h.Store == nil {
		return permanentDelivery(errors.New("policy decision store is unavailable"))
	}
	if wait.RequestUUID == nil {
		return permanentDelivery(errors.New("policy decision wait has no request"))
	}
	var payload domain.PolicyWaitPayload
	if err := json.Unmarshal(wait.Resolution, &payload); err != nil || payload.Action.ID == "" || payload.Action.Kind == "" {
		return permanentDelivery(errors.New("policy decision wait payload is invalid"))
	}
	action := payload.Action
	actionUUID, err := uuid.Parse(action.ID)
	if err != nil {
		return permanentDelivery(errors.New("policy decision action id is invalid"))
	}
	decision := payload.Decision
	if decision == nil {
		decision = &domain.PolicyDecision{Decision: "deny", Reason: "policy_decision_missing"}
	}
	source := decision.Source
	if source == "" {
		source = "policy"
	}
	if decision.Decision != "allow" {
		reason := decision.Reason
		if reason == "" {
			reason = "denied"
		}
		return h.reject(ctx, wait, action, source, reason)
	}
	if action.HasTarget {
		if _, err := h.Store.ResolveTenantInput(ctx, domain.TenantInputParams{
			TenantID: wait.TenantID, RequestUUID: *wait.RequestUUID,
			Target: action.Target, Kind: action.Kind, Payload: action.Payload,
			IdempotencyKey: action.IdempotencyKey, RequestHash: action.RequestHash,
			ResolvedBy: action.ResolvedBy, QueueOnly: true, ReceiptID: actionUUID,
		}); err != nil {
			return h.handleContinuationError(ctx, wait, action, source, err)
		}
		h.auditDecision(wait, action, source, "allow", "success", "queued", "")
		metrics.IncPolicyDecision(decisionLabel(source, "allow"))
		return nil
	}
	if _, err := h.Store.PrepareMessageInput(ctx, domain.MessageInputPrepareParams{
		TenantID: wait.TenantID, RequestUUID: *wait.RequestUUID,
		Payload: action.Payload, IdempotencyKey: action.IdempotencyKey,
		RequestHash: action.RequestHash, QueueOnly: true, ReceiptID: actionUUID,
	}); err != nil {
		return h.handleContinuationError(ctx, wait, action, source, err)
	}
	h.auditDecision(wait, action, source, "allow", "success", "queued", "")
	metrics.IncPolicyDecision(decisionLabel(source, "allow"))
	return nil
}

func (h PolicyDecisionHandler) handleContinuationError(ctx context.Context, wait domain.RequestWait,
	action domain.PolicyAction, source string, err error) error {
	status := 409
	message := "input could not be applied"
	reason := "apply_failed"
	switch {
	case errors.Is(err, domain.ErrInputAlreadyResolved):
		status, message, reason = 409, "input already resolved", "already_resolved"
	case errors.Is(err, domain.ErrWaitTargetNotFound):
		status, message, reason = 404, "pending input not found", "target_not_found"
	case errors.Is(err, domain.ErrInputKindMismatch):
		status, message, reason = 400, err.Error(), "kind_mismatch"
	case errors.Is(err, domain.ErrInputRequestTerminal):
		status, message, reason = 409, err.Error(), "request_terminal"
	case errors.Is(err, domain.ErrInputRequestNotAdmitted):
		status, message, reason = 409, err.Error(), "request_not_admitted"
	case errors.Is(err, domain.ErrIdempotencyConflict):
		status, message, reason = 409, "idempotency key conflict", "idempotency_conflict"
	default:
		return err
	}
	if recordErr := h.Store.RecordPolicyRejectedReceipt(ctx, wait, action, status, message); recordErr != nil {
		return recordErr
	}
	h.auditDecision(wait, action, source, "allow", audit.ResultFailure, reason, message)
	metrics.IncPolicyDecision("rejected")
	return nil
}

func (h PolicyDecisionHandler) reject(ctx context.Context, wait domain.RequestWait,
	action domain.PolicyAction, source, reason string) error {
	message := "input denied by policy"
	if reason != "" && reason != "denied" {
		message = "input denied by policy: " + policy.SanitizeReason(reason)
	}
	if err := h.Store.RecordPolicyRejectedReceipt(ctx, wait, action, 403, message); err != nil {
		return err
	}
	h.auditDecision(wait, action, source, "deny", audit.ResultDenied, "denied", reason)
	metrics.IncPolicyDecision(decisionLabel(source, "deny"))
	return nil
}

func decisionLabel(source, decision string) string {
	if source == "timeout" && decision == "deny" {
		return "timeout"
	}
	return decision
}

func (h PolicyDecisionHandler) auditDecision(wait domain.RequestWait, action domain.PolicyAction,
	source, decision, auditResult, outcome, reason string) {
	attrs := []any{
		"tenant_id", wait.TenantID,
		"agent_id", wait.AgentID.String(),
		"wait_id", wait.ID.String(),
		"policy_decision_id", action.ID,
		"event", action.Event,
		"kind", action.Kind,
		"decision", decision,
		"source", source,
		"outcome", outcome,
	}
	if wait.RequestUUID != nil {
		attrs = append(attrs, "request_id", wait.RequestUUID.String())
	}
	if action.HasTarget {
		attrs = append(attrs, "target", action.Target)
	}
	if action.HookID != nil {
		attrs = append(attrs, "hook_id", action.HookID.String())
	}
	if reason != "" {
		attrs = append(attrs, "reason", policy.SanitizeReason(reason))
	}
	audit.Log(h.logger(), "request.policy", auditResult, attrs...)
}

var _ ResolutionHandler = PolicyDecisionHandler{}
