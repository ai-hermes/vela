package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	defaultPolicyTimeoutMS     = 3000
	minPolicyTimeoutMS         = 100
	maxPolicyTimeoutMS         = 30000
	maxPolicySecretBytes       = 512
	maxPolicyCallbackBodyBytes = 64 << 10
	policyCallbackLease        = time.Minute
)

type policyHookStore interface {
	CreatePolicyHook(context.Context, domain.PolicyHook) (domain.PolicyHook, error)
	ListPolicyHooks(context.Context, string) ([]domain.PolicyHook, error)
	GetPolicyHook(context.Context, string, uuid.UUID) (domain.PolicyHook, error)
	UpdatePolicyHook(context.Context, domain.PolicyHook) (domain.PolicyHook, error)
	DeletePolicyHook(context.Context, string, uuid.UUID) error
	ResolvePolicyHook(context.Context, string, uuid.UUID, string) (domain.PolicyHook, error)
}

type policyInputStore interface {
	LookupInputReceipt(context.Context, string, uuid.UUID, string, string) (domain.TenantInputResult, bool, error)
	FindPolicyDecisionByInputKey(context.Context, string, uuid.UUID, string) (domain.PolicyDecisionPending, bool, error)
	CreatePolicyDecision(context.Context, domain.PolicyDecisionCreateParams) (domain.PolicyDecisionPending, error)
	LookupSubmissionWaitForPolicy(context.Context, string, uuid.UUID, string, string, json.RawMessage) (domain.RequestWait, error)
	RecordRejectedInputReceipt(context.Context, string, uuid.UUID, uuid.UUID, domain.PolicyAction, int, string, *domain.PolicyAudit) error
}

type policyCallbackStore interface {
	LookupPolicyDecisionForCallback(context.Context, string) (domain.RequestWait, domain.PolicyAction, error)
	ResolvePolicyDecision(context.Context, domain.PolicyDecisionResolveParams) (domain.RequestWait, bool, error)
	ClaimWaitByID(context.Context, uuid.UUID, string, time.Duration) (domain.WaitClaim, error)
}

func (a API) recordPolicyAudit(ctx context.Context, tenantID string, requestID uuid.UUID, evidence domain.PolicyAudit) {
	if recorder, ok := a.Store.(interface {
		RecordPolicyAudit(context.Context, string, uuid.UUID, domain.PolicyAudit)
	}); ok {
		recorder.RecordPolicyAudit(ctx, tenantID, requestID, evidence)
	}
}

func (a API) policyHTTPClient() *http.Client {
	if a.PolicyHTTPClient != nil {
		return a.PolicyHTTPClient
	}
	return policy.NewHTTPClient(a.PolicyAllowlist)
}

func (a API) encryptPolicySecret(secret string) ([]byte, int, error) {
	if a.PolicyKeyRing == nil {
		return nil, 0, policy.ErrSecretKeyMissing
	}
	return a.PolicyKeyRing.Encrypt([]byte(secret))
}

func (a API) decryptPolicySecret(hook domain.PolicyHook) ([]byte, error) {
	if a.PolicyKeyRing == nil {
		return nil, policy.ErrSecretKeyMissing
	}
	if hook.SecretKeyVersion <= 0 || len(hook.SecretCiphertext) == 0 {
		return nil, policy.ErrKeyVersion
	}
	return a.PolicyKeyRing.Decrypt(hook.SecretCiphertext, hook.SecretKeyVersion)
}

type policyHookWriteInput struct {
	AgentID    json.RawMessage `json:"agentId"`
	URL        *string         `json:"url"`
	Enabled    *bool           `json:"enabled"`
	Events     *[]string       `json:"events"`
	ToolFilter json.RawMessage `json:"toolFilter"`
	TimeoutMS  *int            `json:"timeoutMs"`
	Secret     json.RawMessage `json:"secret"`
}

func parseOptionalStringRaw(raw json.RawMessage) (bool, *string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false, nil, nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return true, nil, nil
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return true, nil, errors.New("invalid string field")
	}
	return true, &value, nil
}

func parseOptionalUUIDRaw(raw json.RawMessage) (bool, *uuid.UUID, error) {
	present, value, err := parseOptionalStringRaw(raw)
	if err != nil || !present {
		return present, nil, err
	}
	if value == nil {
		return true, nil, nil
	}
	parsed, err := uuid.Parse(*value)
	if err != nil {
		return true, nil, errors.New("invalid agentId")
	}
	return true, &parsed, nil
}

// parseOptionalStringListRaw distinguishes absent (false), explicit null
// (present with nil), and an explicit list (present with the slice). An empty
// list stays non-nil so reads can tell a null default from an explicit []
// (D12 A).
func parseOptionalStringListRaw(raw json.RawMessage) (bool, []string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false, nil, nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return true, nil, nil
	}
	var value []string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return true, nil, errors.New("invalid toolFilter")
	}
	return true, value, nil
}

func decodeStrictJSON(body io.Reader, output any) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return io.EOF
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(output); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON value")
	}
	return nil
}

func validatePolicyHookFields(hook *domain.PolicyHook) string {
	if !policy.ValidateHookURL(hook.URL) {
		return "invalid url"
	}
	events, ok := policy.ValidateEventList(hook.Events)
	if !ok {
		return "invalid events"
	}
	hook.Events = events
	subscribesToToolCalls := slices.Contains(events, policy.ToolCallEvent)
	if hook.Enabled && subscribesToToolCalls {
		return "tool.call hooks must be disabled until policy delivery is available"
	}
	if hook.ToolFilter != nil {
		if !subscribesToToolCalls {
			return "toolFilter requires the tool.call event"
		}
		if err := policy.ValidateToolFilter(hook.ToolFilter); err != nil {
			return "invalid toolFilter"
		}
	}
	if hook.TimeoutMS < minPolicyTimeoutMS || hook.TimeoutMS > maxPolicyTimeoutMS {
		return "invalid timeoutMs"
	}
	if len(hook.SecretCiphertext) == 0 || hook.SecretKeyVersion <= 0 {
		return "secret is required"
	}
	return ""
}

func (a API) createPolicyHook(c *gin.Context) {
	tenantID := c.Param("tenantId")
	var input policyHookWriteInput
	if err := decodeStrictJSON(c.Request.Body, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if input.URL == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "url is required"})
		return
	}
	secretPresent, secret, err := parseOptionalStringRaw(input.Secret)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	if !secretPresent || secret == nil || *secret == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "secret is required"})
		return
	}
	if len(*secret) > maxPolicySecretBytes {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	hook := domain.PolicyHook{
		ID: uuid.New(), TenantID: tenantID, URL: *input.URL,
		Enabled: true, Events: []string{"request.input"},
		TimeoutMS: defaultPolicyTimeoutMS,
	}
	if present, agentID, err := parseOptionalUUIDRaw(input.AgentID); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid agentId"})
		return
	} else if present {
		hook.AgentID = agentID
	}
	if input.Enabled != nil {
		hook.Enabled = *input.Enabled
	}
	if input.Events != nil {
		hook.Events = *input.Events
	}
	if toolFilterPresent, toolFilter, err := parseOptionalStringListRaw(input.ToolFilter); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid toolFilter"})
		return
	} else if toolFilterPresent {
		hook.ToolFilter = toolFilter
	}
	if input.TimeoutMS != nil {
		hook.TimeoutMS = *input.TimeoutMS
	}
	encrypted, keyVersion, encryptErr := a.encryptPolicySecret(*secret)
	if encryptErr != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "secret encryption unavailable"})
		return
	}
	hook.SecretCiphertext = encrypted
	hook.SecretKeyVersion = keyVersion
	hook.HasSecret = true
	if message := validatePolicyHookFields(&hook); message != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": message})
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	created, err := store.CreatePolicyHook(c.Request.Context(), hook)
	if err != nil {
		a.auditPolicyHook("policy.hook.create", audit.ResultFailure, tenantID, hook.ID, hook.AgentID, "", err)
		if !writeRegistryError(c, err) {
			return
		}
	}
	a.auditPolicyHook("policy.hook.create", audit.ResultSuccess, tenantID, created.ID, created.AgentID, "", nil)
	c.JSON(http.StatusCreated, gin.H{"hook": created})
}

func (a API) listPolicyHooks(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	hooks, err := store.ListPolicyHooks(c.Request.Context(), tenantID)
	if !writeRegistryError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"hooks": hooks})
}

func (a API) getPolicyHook(c *gin.Context) {
	tenantID := c.Param("tenantId")
	hookID, ok := pathUUID(c, "hookId")
	if !ok {
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	hook, err := store.GetPolicyHook(c.Request.Context(), tenantID, hookID)
	if !writeRegistryError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"hook": hook})
}

func (a API) updatePolicyHook(c *gin.Context) {
	tenantID := c.Param("tenantId")
	hookID, ok := pathUUID(c, "hookId")
	if !ok {
		return
	}
	var input policyHookWriteInput
	if err := decodeStrictJSON(c.Request.Body, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	hook, err := store.GetPolicyHook(c.Request.Context(), tenantID, hookID)
	if !writeRegistryError(c, err) {
		return
	}
	if input.URL != nil {
		hook.URL = *input.URL
	}
	if input.Enabled != nil {
		hook.Enabled = *input.Enabled
	}
	if input.Events != nil {
		hook.Events = *input.Events
	}
	if toolFilterPresent, toolFilter, err := parseOptionalStringListRaw(input.ToolFilter); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid toolFilter"})
		return
	} else if toolFilterPresent {
		hook.ToolFilter = toolFilter
	} else if !slices.Contains(hook.Events, policy.ToolCallEvent) {
		// Dropping the tool.call subscription clears the stored filter (D12 A).
		hook.ToolFilter = nil
	}
	if input.TimeoutMS != nil {
		hook.TimeoutMS = *input.TimeoutMS
	}
	if present, agentID, err := parseOptionalUUIDRaw(input.AgentID); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid agentId"})
		return
	} else if present {
		hook.AgentID = agentID
	}
	secretPresent, secret, err := parseOptionalStringRaw(input.Secret)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	if secretPresent {
		if secret == nil || *secret == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "secret cannot be cleared"})
			return
		}
		if len(*secret) > maxPolicySecretBytes {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
			return
		}
		encrypted, keyVersion, encryptErr := a.encryptPolicySecret(*secret)
		if encryptErr != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "secret encryption unavailable"})
			return
		}
		hook.SecretCiphertext = encrypted
		hook.SecretKeyVersion = keyVersion
		hook.HasSecret = true
	}
	if message := validatePolicyHookFields(&hook); message != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": message})
		return
	}
	updated, err := store.UpdatePolicyHook(c.Request.Context(), hook)
	if err != nil {
		a.auditPolicyHook("policy.hook.update", audit.ResultFailure, tenantID, hookID, hook.AgentID, "", err)
		if !writeRegistryError(c, err) {
			return
		}
	}
	a.auditPolicyHook("policy.hook.update", audit.ResultSuccess, tenantID, updated.ID, updated.AgentID, "", nil)
	c.JSON(http.StatusOK, gin.H{"hook": updated})
}

func (a API) deletePolicyHook(c *gin.Context) {
	tenantID := c.Param("tenantId")
	hookID, ok := pathUUID(c, "hookId")
	if !ok {
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	if err := store.DeletePolicyHook(c.Request.Context(), tenantID, hookID); err != nil {
		a.auditPolicyHook("policy.hook.delete", audit.ResultFailure, tenantID, hookID, nil, "", err)
		if !writeRegistryError(c, err) {
			return
		}
	}
	a.auditPolicyHook("policy.hook.delete", audit.ResultSuccess, tenantID, hookID, nil, "", nil)
	c.Status(http.StatusNoContent)
}

func (a API) testPolicyHook(c *gin.Context) {
	tenantID := c.Param("tenantId")
	hookID, ok := pathUUID(c, "hookId")
	if !ok {
		return
	}
	store, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy hooks are unavailable"})
		return
	}
	hook, err := store.GetPolicyHook(c.Request.Context(), tenantID, hookID)
	if !writeRegistryError(c, err) {
		return
	}
	secret, err := a.decryptPolicySecret(hook)
	if err != nil {
		a.auditPolicyHook("policy.hook.test", audit.ResultFailure, tenantID, hookID, hook.AgentID, "secret_unavailable", err)
		c.JSON(http.StatusOK, gin.H{"ok": false, "error": "secret_unavailable"})
		return
	}
	agentID := ""
	if hook.AgentID != nil {
		agentID = hook.AgentID.String()
	}
	event := policy.InputEvent{
		Event: "policy.test", ActionID: uuid.NewString(), TenantID: tenantID, AgentID: agentID,
		HookID: hook.ID.String(), Kind: "message", Source: "admin-test",
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		PermissionDelta: policy.BuildPermissionDelta("message", "", false, false, nil),
	}
	response, err := policy.Evaluate(c.Request.Context(), a.policyHTTPClient(), hook, secret, event)
	if err != nil {
		kind := policy.EvalErrorKind(err)
		metrics.IncPolicyEvaluation("error")
		a.auditPolicyHook("policy.hook.test", audit.ResultFailure, tenantID, hookID, hook.AgentID, kind, nil)
		payload := gin.H{"ok": false, "error": kind}
		var evalErr *policy.EvalError
		if errors.As(err, &evalErr) && evalErr.Status > 0 {
			payload["statusCode"] = evalErr.Status
		}
		c.JSON(http.StatusOK, payload)
		return
	}
	metrics.IncPolicyEvaluation(response.Decision)
	a.auditPolicyHook("policy.hook.test", audit.ResultSuccess, tenantID, hookID, hook.AgentID, response.Decision, nil)
	payload := gin.H{"ok": true, "decision": response.Decision, "statusCode": response.StatusCode}
	if response.Reason != "" {
		payload["reason"] = response.Reason
	}
	c.JSON(http.StatusOK, payload)
}

func (a API) auditPolicyHook(event, result, tenantID string, hookID uuid.UUID, agentID *uuid.UUID, reason string, err error) {
	attrs := []any{"tenant_id", tenantID, "hook_id", hookID.String()}
	if agentID != nil {
		attrs = append(attrs, "agent_id", agentID.String())
	}
	if reason != "" {
		attrs = append(attrs, "reason", reason)
	}
	if err != nil {
		attrs = append(attrs, "error", audit.Error(err))
	}
	audit.Log(a.logger(), event, result, attrs...)
}

type policyEvalOutcome int

const (
	policyOutcomeAllow policyEvalOutcome = iota
	policyOutcomeDeny
	policyOutcomePending
	policyOutcomeFailClosed
)

type policyEvalResult struct {
	Outcome   policyEvalOutcome
	Reason    string
	Response  policy.HookResponse
	ActionID  string
	ErrorKind string
}

func (a API) evaluateInputPolicy(ctx context.Context, hook domain.PolicyHook, request domain.Request,
	parsed parsedInput, resolvedBy, actionID string, delta policy.PermissionDelta) policyEvalResult {
	event := policy.InputEvent{
		Event: "request.input", ActionID: actionID,
		TenantID: request.TenantID, AgentID: request.AgentID.String(),
		RequestID: request.ID.String(), SubmissionID: request.ActorSubmissionID,
		Actor: request.HarnessID, HookID: hook.ID.String(),
		Kind: parsed.Kind, Target: parsed.Target,
		IdempotencyKey: parsed.IdempotencyKey, RequestHash: parsed.RequestHash,
		Source: "user", ResolvedBy: resolvedBy,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		PermissionDelta: delta,
	}
	if !parsed.HasTarget {
		event.Target = ""
	}
	secret, err := a.decryptPolicySecret(hook)
	if err != nil {
		return a.policyEvalFailure(request, hook, parsed, actionID, "secret_unavailable")
	}
	response, err := policy.Evaluate(ctx, a.policyHTTPClient(), hook, secret, event)
	if err != nil {
		kind := policy.EvalErrorKind(err)
		return a.policyEvalFailure(request, hook, parsed, actionID, kind)
	}
	switch response.Decision {
	case "deny":
		reason := response.Reason
		if reason == "" {
			reason = "denied"
		}
		metrics.IncPolicyEvaluation("deny")
		a.auditPolicyInput(request, hook, actionID, parsed, "deny", audit.ResultDenied, reason)
		return policyEvalResult{Outcome: policyOutcomeDeny, Reason: reason, Response: response, ActionID: actionID}
	case "allow":
		metrics.IncPolicyEvaluation("allow")
		a.auditPolicyInput(request, hook, actionID, parsed, "allow", audit.ResultSuccess, response.Reason)
		return policyEvalResult{Outcome: policyOutcomeAllow, Response: response, ActionID: actionID}
	case "pending":
		metrics.IncPolicyEvaluation("pending")
		a.auditPolicyInput(request, hook, actionID, parsed, "pending", audit.ResultSuccess, response.Reason)
		return policyEvalResult{Outcome: policyOutcomePending, Response: response, ActionID: actionID}
	default:
		metrics.IncPolicyEvaluation("error")
		a.auditPolicyInput(request, hook, actionID, parsed, "deny", audit.ResultFailure, "invalid_decision")
		return policyEvalResult{Outcome: policyOutcomeFailClosed, ActionID: actionID, ErrorKind: "invalid_decision"}
	}
}

func (a API) policyEvalFailure(request domain.Request, hook domain.PolicyHook,
	parsed parsedInput, actionID, kind string) policyEvalResult {
	if kind == "timeout" {
		metrics.IncPolicyEvaluation("timeout")
	} else {
		metrics.IncPolicyEvaluation("error")
	}
	a.auditPolicyInput(request, hook, actionID, parsed, "deny", audit.ResultFailure, kind)
	return policyEvalResult{Outcome: policyOutcomeFailClosed, ActionID: actionID, ErrorKind: kind}
}

func (a API) auditPolicyInput(request domain.Request, hook domain.PolicyHook, actionID string,
	parsed parsedInput, decision, result, reason string) {
	attrs := []any{
		"tenant_id", request.TenantID,
		"agent_id", request.AgentID.String(),
		"request_id", request.ID.String(),
		"hook_id", hook.ID.String(),
		"event", "request.input",
		"policy_decision_id", actionID,
		"kind", parsed.Kind,
		"decision", decision,
		"source", "user",
	}
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	if request.HarnessID != "" {
		attrs = append(attrs, "actor", request.HarnessID)
	}
	if parsed.HasTarget {
		attrs = append(attrs, "target", parsed.Target)
	}
	if reason != "" {
		attrs = append(attrs, "reason", policy.SanitizeReason(reason))
	}
	audit.Log(a.logger(), "request.policy", result, attrs...)
}

func policyDeniedMessage(reason string) string {
	reason = policy.SanitizeReason(reason)
	if reason == "" || reason == "denied" {
		return "input denied by policy"
	}
	return "input denied by policy: " + reason
}

func (a API) respondPolicyDenied(c *gin.Context, reason string) {
	payload := gin.H{"error": "input denied by policy"}
	if reason != "" {
		payload["reason"] = policy.SanitizeReason(reason)
	}
	c.JSON(http.StatusForbidden, payload)
}

func (a API) respondPolicyFailed(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy evaluation failed"})
}

func (a API) respondPolicyPending(c *gin.Context, request domain.Request, pending domain.PolicyDecisionPending) {
	waitID := pending.WaitID
	if waitID == uuid.Nil {
		waitID = pending.Wait.ID
	}
	inputID := pending.InputID
	if inputID == uuid.Nil {
		if parsed, err := uuid.Parse(pending.Action.ID); err == nil {
			inputID = parsed
		}
	}
	if inputID == uuid.Nil {
		inputID = waitID
	}
	deadline := pending.DeadlineAt
	if deadline.IsZero() && !pending.Wait.DeadlineAt.IsZero() {
		deadline = pending.Wait.DeadlineAt
	}
	response := inputResponse{
		RequestID: request.ID, InputID: inputID, WaitID: &waitID,
		Accepted: false, Delivery: "pending", Status: "pending",
		PolicyDecisionID: pending.Action.ID,
	}
	if !deadline.IsZero() {
		response.DeadlineAt = &deadline
	}
	writeInputResponse(c, response)
}

func pendingTargetInfo(wait *domain.RequestWait) *policy.PendingTargetInfo {
	if wait == nil {
		return nil
	}
	info := &policy.PendingTargetInfo{Kind: wait.Kind}
	var display domain.PendingInput
	if len(wait.Display) > 0 {
		_ = json.Unmarshal(wait.Display, &display)
	}
	if display.Name != "" {
		info.Name = display.Name
	} else if wait.Name != nil {
		info.Name = *wait.Name
	}
	if display.Kind != "" {
		info.Kind = display.Kind
	}
	if display.Summary != "" {
		info.Summary = display.Summary
	}
	return info
}

func (a API) validatePolicyInputTarget(ctx context.Context, store policyInputStore,
	request domain.Request, parsed parsedInput) (*domain.RequestWait, error) {
	if parsed.HasTarget {
		if request.Status != "admitted" {
			return nil, domain.ErrInputAlreadyResolved
		}
		wait, err := store.LookupSubmissionWaitForPolicy(ctx, request.TenantID, request.ID, parsed.Target, parsed.Kind, parsed.Payload)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, domain.ErrWaitTargetNotFound
			}
			return nil, err
		}
		if wait.State != "open" {
			return nil, domain.ErrInputAlreadyResolved
		}
		return &wait, nil
	}
	switch request.Status {
	case "admitted", "queued":
		return nil, nil
	case "completed", "failed":
		return nil, domain.ErrInputRequestTerminal
	default:
		return nil, domain.ErrInputRequestNotAdmitted
	}
}

func (a API) inputPolicyGate(c *gin.Context, request domain.Request,
	parsed parsedInput, resolvedBy string) (*domain.PolicyAudit, bool) {
	policyStore, ok := a.Store.(policyInputStore)
	if !ok {
		return nil, false
	}
	ctx := c.Request.Context()
	replay, found, err := policyStore.LookupInputReceipt(ctx, request.TenantID, request.ID,
		parsed.IdempotencyKey, parsed.RequestHash)
	if err != nil {
		a.writeInputStoreError(c, request, parsed, err)
		return nil, true
	}
	if found {
		a.respondReceiptReplay(c, request, parsed, replay.Receipt)
		return nil, true
	}
	pending, found, err := policyStore.FindPolicyDecisionByInputKey(ctx, request.TenantID, request.ID, parsed.IdempotencyKey)
	if err != nil {
		a.writeInputStoreError(c, request, parsed, err)
		return nil, true
	}
	if found {
		if pending.Action.RequestHash != parsed.RequestHash {
			a.writeInputStoreError(c, request, parsed, domain.ErrIdempotencyConflict)
			return nil, true
		}
		if pending.State == "open" {
			a.respondPolicyPending(c, request, pending)
			return nil, true
		}
		if pending.Decision != nil && pending.Decision.Decision == "allow" {
			// The callback resolved allow but the continuation receipt is not
			// visible yet; return the same pending response without re-running
			// the hook or creating a duplicate wait.
			a.respondPolicyPending(c, request, pending)
			return nil, true
		}
		reason := "denied"
		if pending.Decision != nil && pending.Decision.Reason != "" {
			reason = pending.Decision.Reason
		}
		message := policyDeniedMessage(reason)
		evidence := domain.PolicyAudit{ActionID: pending.Action.ID, Phase: domain.PolicyAuditContinuation,
			Decision: "deny", Result: audit.ResultDenied, Reason: reason}
		if pending.Decision != nil && pending.Decision.Source == "timeout" {
			evidence.ReasonCode = "policy_timeout"
		}
		if err := policyStore.RecordRejectedInputReceipt(ctx, request.TenantID, request.AgentID,
			request.ID, pending.Action, http.StatusForbidden, message, &evidence); err != nil {
			a.writeInputStoreError(c, request, parsed, err)
			return nil, true
		}
		a.auditInput(c, request, parsed.Kind, parsed.Target, pending.WaitID.String(), audit.ResultDenied, "policy_denied")
		a.respondPolicyDenied(c, reason)
		return nil, true
	}
	hookStore, ok := a.Store.(policyHookStore)
	if !ok {
		return nil, false
	}
	hook, err := hookStore.ResolvePolicyHook(ctx, request.TenantID, request.AgentID, "request.input")
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false
	}
	if err != nil {
		a.logger().Warn("resolve policy hook failed", "tenant_id", request.TenantID, "error", err)
		a.writeInputStoreError(c, request, parsed, err)
		return nil, true
	}
	targetWait, err := a.validatePolicyInputTarget(ctx, policyStore, request, parsed)
	if err != nil {
		a.writeInputStoreError(c, request, parsed, err)
		return nil, true
	}
	delta := policy.BuildPermissionDelta(parsed.Kind, parsed.Target, parsed.HasTarget,
		domain.InputPayloadOverridesArguments(parsed.Payload), pendingTargetInfo(targetWait))
	actionID := uuid.NewString()
	result := a.evaluateInputPolicy(ctx, hook, request, parsed, resolvedBy, actionID, delta)
	evidence := &domain.PolicyAudit{ActionID: actionID, Phase: domain.PolicyAuditEvaluation,
		Actor: "tenant", Result: audit.ResultSuccess, Reason: result.Response.Reason}
	switch result.Outcome {
	case policyOutcomeAllow:
		evidence.Decision = "allow"
		return evidence, false
	case policyOutcomeDeny:
		evidence.Decision, evidence.Result = "deny", audit.ResultDenied
		action := domain.PolicyAction{
			ID: actionID, Event: "request.input", HookID: &hook.ID,
			Kind: parsed.Kind, Target: parsed.Target, HasTarget: parsed.HasTarget,
			Payload: parsed.Payload, IdempotencyKey: parsed.IdempotencyKey,
			RequestHash: parsed.RequestHash, ResolvedBy: resolvedBy,
		}
		if err := policyStore.RecordRejectedInputReceipt(ctx, request.TenantID, request.AgentID,
			request.ID, action, http.StatusForbidden, policyDeniedMessage(result.Reason), evidence); err != nil {
			a.writeInputStoreError(c, request, parsed, err)
			return nil, true
		}
		a.auditInput(c, request, parsed.Kind, parsed.Target, "", audit.ResultDenied, "policy_denied")
		a.respondPolicyDenied(c, result.Reason)
		return nil, true
	case policyOutcomeFailClosed:
		evidence.Decision, evidence.Result, evidence.ReasonCode = "deny", audit.ResultFailure, result.ErrorKind
		a.recordPolicyAudit(ctx, request.TenantID, request.ID, *evidence)
		a.auditInput(c, request, parsed.Kind, parsed.Target, "", audit.ResultFailure, "policy_evaluation_failed")
		a.respondPolicyFailed(c)
		return nil, true
	case policyOutcomePending:
		evidence.Decision = "pending"
		pending, err := policyStore.CreatePolicyDecision(ctx, domain.PolicyDecisionCreateParams{
			TenantID: request.TenantID, AgentID: request.AgentID, RequestUUID: request.ID,
			SubmissionID: request.ActorSubmissionID, PolicyAudit: evidence,
			Action: domain.PolicyAction{
				ID: actionID, Event: "request.input", HookID: &hook.ID,
				Kind: parsed.Kind, Target: parsed.Target, HasTarget: parsed.HasTarget,
				Payload: parsed.Payload, IdempotencyKey: parsed.IdempotencyKey,
				RequestHash: parsed.RequestHash, ResolvedBy: resolvedBy,
			},
		})
		if err != nil {
			a.writeInputStoreError(c, request, parsed, err)
			return nil, true
		}
		if pending.Replay && pending.Wait.ID == uuid.Nil {
			if replay, found, lookupErr := policyStore.LookupInputReceipt(ctx, request.TenantID, request.ID,
				parsed.IdempotencyKey, parsed.RequestHash); lookupErr == nil && found {
				a.respondReceiptReplay(c, request, parsed, replay.Receipt)
				return nil, true
			}
		}
		a.respondPolicyPending(c, request, pending)
		return nil, true
	}
	return nil, false
}

type policyDecisionCallbackInput struct {
	Decision json.RawMessage `json:"decision"`
	Reason   json.RawMessage `json:"reason"`
}

func (a API) resolvePolicyDecision(c *gin.Context) {
	actionID := c.Param("id")
	if actionID == "" || utf8.RuneCountInString(actionID) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid policy decision id"})
		return
	}
	timestamp := c.GetHeader(policy.CallbackTimestampHeader)
	signature := c.GetHeader(policy.CallbackSignatureHeader)
	if !policy.VerifyCallbackTimestamp(timestamp, time.Now()) || signature == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	rawBody, readErr := io.ReadAll(io.LimitReader(c.Request.Body, maxPolicyCallbackBodyBytes+1))
	if readErr != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if len(rawBody) > maxPolicyCallbackBodyBytes {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "request body too large"})
		return
	}
	if a.resolveToolCallPolicyDecision(c, actionID, timestamp, signature, rawBody) {
		return
	}
	store, ok := a.Store.(policyCallbackStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decisions are unavailable"})
		return
	}
	hookStore, ok := a.Store.(policyHookStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decisions are unavailable"})
		return
	}
	ctx := c.Request.Context()
	wait, action, err := store.LookupPolicyDecisionForCallback(ctx, actionID)
	if errors.Is(err, pgx.ErrNoRows) {
		c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
		return
	}
	if err != nil {
		a.logger().Warn("lookup policy decision failed", "policy_decision_id", actionID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
		return
	}
	if action.HookID == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
		return
	}
	hook, err := hookStore.GetPolicyHook(ctx, wait.TenantID, *action.HookID)
	if errors.Is(err, pgx.ErrNoRows) {
		c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
		return
	}
	if err != nil {
		a.logger().Warn("load policy hook for callback failed", "policy_decision_id", actionID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
		return
	}
	if hook.TenantID != wait.TenantID || hook.ID != *action.HookID {
		c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
		return
	}
	secret, err := a.decryptPolicySecret(hook)
	if err != nil {
		a.logger().Warn("policy hook secret unavailable for callback", "policy_decision_id", actionID, "hook_id", hook.ID.String())
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
		return
	}
	if !policy.VerifyCallbackSignature(secret, timestamp, actionID, rawBody, signature) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
		return
	}
	var input policyDecisionCallbackInput
	if err := decodeStrictJSON(bytes.NewReader(rawBody), &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if len(input.Decision) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "decision is required"})
		return
	}
	var decision string
	if err := json.Unmarshal(input.Decision, &decision); err != nil || (decision != "allow" && decision != "deny") {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid decision"})
		return
	}
	reason := ""
	if len(input.Reason) > 0 && !bytes.Equal(bytes.TrimSpace(input.Reason), []byte("null")) {
		if err := json.Unmarshal(input.Reason, &reason); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid reason"})
			return
		}
	}
	validated, err := policy.ValidateDecision(decision, reason)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid decision"})
		return
	}
	requestID := uuid.Nil
	if wait.RequestUUID != nil {
		requestID = *wait.RequestUUID
	}
	evidence := domain.PolicyAudit{ActionID: actionID, Phase: domain.PolicyAuditCallback, Decision: validated.Decision}
	resolvedBy := "policy-hook:" + hook.ID.String()
	resolvedWait, resolved, err := store.ResolvePolicyDecision(ctx, domain.PolicyDecisionResolveParams{
		TenantID: wait.TenantID, HookID: hook.ID, ActionID: actionID,
		Decision: validated.Decision, Reason: validated.Reason, ResolvedBy: resolvedBy,
	})
	if err != nil {
		evidence.Result = audit.ResultFailure
		a.recordPolicyAudit(ctx, wait.TenantID, requestID, evidence)
		if errors.Is(err, pgx.ErrNoRows) {
			c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
			return
		}
		a.logger().Warn("resolve policy decision failed", "policy_decision_id", actionID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
		return
	}
	if !resolved {
		evidence.Result, evidence.ReasonCode = audit.ResultDenied, "already_resolved"
		a.recordPolicyAudit(ctx, wait.TenantID, requestID, evidence)
		audit.Log(a.logger(), "policy.decision.resolve", audit.ResultDenied,
			"policy_decision_id", actionID, "decision", validated.Decision, "reason", "already_resolved")
		c.JSON(http.StatusConflict, gin.H{"error": "policy decision already resolved"})
		return
	}
	audit.Log(a.logger(), "policy.decision.resolve", audit.ResultSuccess,
		"tenant_id", resolvedWait.TenantID, "agent_id", resolvedWait.AgentID.String(),
		"wait_id", resolvedWait.ID.String(), "policy_decision_id", actionID,
		"hook_id", hook.ID.String(),
		"decision", validated.Decision, "source", "callback", "reason", policy.SanitizeReason(validated.Reason))
	a.processResolvedPolicyWait(ctx, store, resolvedWait)
	payload := gin.H{
		"id": actionID, "policyDecisionId": actionID, "waitId": resolvedWait.ID,
		"decision": validated.Decision, "state": "resolved",
	}
	if resolvedWait.RequestUUID != nil {
		payload["requestId"] = *resolvedWait.RequestUUID
	}
	if validated.Reason != "" {
		payload["reason"] = validated.Reason
	}
	c.JSON(http.StatusOK, payload)
}

func (a API) resolveToolCallPolicyDecision(c *gin.Context, actionID, timestamp, signature string, body []byte) bool {
	id, err := uuid.Parse(actionID)
	db, ok := a.Store.(*store.Store)
	if !ok || err != nil || actionID != id.String() {
		return false
	}
	ctx := c.Request.Context()
	evaluation, waitID, err := db.LookupToolCallCallback(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
		return true
	}
	receipts := store.ToolCallEvaluations{Store: db, Keys: a.PolicyKeyRing}
	decision, err := policy.ResolveToolCallCallback(ctx, receipts, evaluation, timestamp, signature, time.Now(), body)
	if err != nil && decision != nil && decision.Reason != policy.ToolCallInvalidResponse {
		evidence := domain.PolicyAudit{ActionID: actionID, Phase: domain.PolicyAuditCallback,
			Decision: decision.Decision, Result: audit.ResultFailure}
		if errors.Is(err, policy.ErrToolCallDecisionConflict) {
			evidence.Result, evidence.ReasonCode = audit.ResultDenied, "already_resolved"
		}
		db.RecordPolicyAudit(ctx, evaluation.TenantID, evaluation.Key.RequestID, evidence)
	}
	switch {
	case errors.Is(err, policy.ErrToolCallDecisionConflict):
		c.JSON(http.StatusConflict, gin.H{"error": "policy decision already resolved"})
	case errors.Is(err, pgx.ErrNoRows), policy.EvalErrorKind(err) == "policy_unavailable":
		c.JSON(http.StatusNotFound, gin.H{"error": "policy decision not found"})
	case policy.EvalErrorKind(err) == "invalid_signature":
		c.JSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
	case policy.EvalErrorKind(err) == "invalid_response":
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid policy decision"})
	case err != nil:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "policy decision could not be resolved"})
	default:
		audit.Log(a.logger(), "policy.decision.resolve", audit.ResultSuccess,
			"tenant_id", evaluation.TenantID, "agent_id", evaluation.AgentID.String(),
			"wait_id", waitID.String(), "policy_decision_id", actionID, "hook_id", evaluation.Key.HookID.String(),
			"decision", decision.Decision, "source", "callback", "reason", decision.Reason)
		response := gin.H{"id": actionID, "policyDecisionId": actionID, "waitId": waitID,
			"requestId": evaluation.Key.RequestID, "decision": decision.Decision, "state": "resolved"}
		if decision.Reason != "" {
			response["reason"] = decision.Reason
		}
		c.JSON(http.StatusOK, response)
	}
	return true
}

func (a API) processResolvedPolicyWait(ctx context.Context, store policyCallbackStore, wait domain.RequestWait) {
	claim, err := store.ClaimWaitByID(ctx, wait.ID, "api-policy-"+uuid.NewString(), policyCallbackLease)
	if err != nil {
		// Another processor (background wait deliverer) already claimed it.
		return
	}
	policyStore, ok := a.Store.(worker.PolicyDecisionStore)
	if !ok {
		return
	}
	var request domain.Request
	if wait.RequestUUID != nil {
		loaded, loadErr := a.Store.GetRequest(ctx, wait.TenantID, *wait.RequestUUID)
		if loadErr != nil {
			a.logger().Warn("load request for policy decision failed", "wait_id", wait.ID, "error", loadErr)
			a.retryPolicyWait(ctx, wait.ID, claim.ClaimGen, loadErr)
			return
		}
		request = loaded
	}
	handler := worker.PolicyDecisionHandler{Store: policyStore, Logger: a.logger()}
	if err := handler.Deliver(ctx, claim.Wait, request); err != nil {
		a.logger().Warn("process policy decision failed", "wait_id", wait.ID, "error", err)
		a.retryPolicyWait(ctx, wait.ID, claim.ClaimGen, err)
		return
	}
	acceptStore, ok := a.Store.(interface {
		AcceptWait(context.Context, uuid.UUID, int64) (bool, error)
	})
	if !ok {
		return
	}
	if _, err := acceptStore.AcceptWait(ctx, wait.ID, claim.ClaimGen); err != nil {
		a.logger().Warn("accept policy decision wait failed", "wait_id", wait.ID, "error", err)
	}
}

func (a API) retryPolicyWait(ctx context.Context, waitID uuid.UUID, claimGen int64, cause error) {
	retryStore, ok := a.Store.(interface {
		RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	})
	if !ok {
		return
	}
	_, _ = retryStore.RetryWaitDelivery(ctx, waitID, claimGen, time.Now().UTC().Add(2*time.Second), cause.Error())
}
