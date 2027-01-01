package policy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const maxToolCallReasonBytes = 512

const ToolCallInvalidResponse = "policy_invalid_response"

var ErrToolCallDecisionConflict = errors.New("conflicting tool.call decision")

var errToolCallRequireApproval = &EvalError{Kind: "invalid_response"}

type ToolCallDecisionKey struct {
	RequestID  uuid.UUID
	WaitID     uuid.UUID // Durable ID of the unique request/binding/submission/pending wait.
	HookID     uuid.UUID
	Generation int64
}

type ToolCallDecision struct {
	Decision string
	Reason   string
}

// ToolCallEvaluation carries trusted metadata from the admitted request and
// authenticated runtime wait. WaitID is also the stable signed action ID.
type ToolCallEvaluation struct {
	Key                    ToolCallDecisionKey
	CallID                 string
	TenantID               string
	AgentID                uuid.UUID
	SubmissionID           int64
	Target                 string
	CanonicalName          string
	ManualApprovalRequired bool
}

type ToolCallEvaluationStore interface {
	// TransactToolCall supplies the current tenant-scoped hook, its decrypted
	// secret, and the first durable decision, each absent if unavailable. A
	// nil result is read-only. A pending result records that callbacks may
	// resolve the wait. Check generation, wait state, and deadline atomically
	// with the first final decision write.
	TransactToolCall(ctx context.Context, tenantID string, key ToolCallDecisionKey,
		update func(hook *ToolCallHook, secret []byte, saved *ToolCallDecision) (*ToolCallDecision, error)) error
}

type toolCallEvent struct {
	Event           string                `json:"event"`
	ActionID        string                `json:"id"`
	TenantID        string                `json:"tenantId"`
	AgentID         uuid.UUID             `json:"agentId"`
	RequestID       uuid.UUID             `json:"requestId"`
	SubmissionID    int64                 `json:"submissionId"`
	HookID          uuid.UUID             `json:"hookId"`
	Target          string                `json:"target"`
	CallID          string                `json:"callId"`
	Tool            toolCallEventTool     `json:"tool"`
	PermissionDelta toolCallApprovalDelta `json:"permissionDelta"`
}

type toolCallEventTool struct {
	Name string `json:"name"`
	ToolCallArgumentSummary
}

type toolCallApprovalDelta struct {
	PermissionDelta
	ManualApprovalRequired bool `json:"manualApprovalRequired"`
}

func (e ToolCallEvaluation) event(arguments json.RawMessage, schemaFields map[string]struct{}) (toolCallEvent, error) {
	name := e.CanonicalName
	if len(name) > maxToolSelectorBytes || strings.HasSuffix(name, "/*") ||
		(!toolSelectorName.MatchString(name) && !toolSelectorMCP.MatchString(name)) {
		return toolCallEvent{}, &EvalError{Kind: "invalid_request"}
	}
	summary, err := SummarizeToolCallArguments(arguments, schemaFields)
	if err != nil {
		return toolCallEvent{}, &EvalError{Kind: "invalid_request"}
	}
	return toolCallEvent{
		Event: ToolCallEvent, ActionID: e.Key.WaitID.String(), TenantID: e.TenantID,
		AgentID: e.AgentID, RequestID: e.Key.RequestID, SubmissionID: e.SubmissionID,
		HookID: e.Key.HookID, Target: e.Target, CallID: e.CallID,
		Tool: toolCallEventTool{Name: name, ToolCallArgumentSummary: summary},
		PermissionDelta: toolCallApprovalDelta{
			PermissionDelta:        BuildPermissionDelta("approve", e.Target, true, false, nil),
			ManualApprovalRequired: e.ManualApprovalRequired,
		},
	}, nil
}

func (e ToolCallEvaluation) validateHook(hook *ToolCallHook) error {
	pin := ToolCallPin{HookID: e.Key.HookID, Generation: e.Key.Generation}
	if pin.ValidateHook(hook) != nil || hook.TenantID != e.TenantID ||
		(hook.AgentID != nil && *hook.AgentID != e.AgentID) {
		return &EvalError{Kind: "policy_unavailable"}
	}
	return nil
}

// EvaluateToolCall replays an existing receipt before contacting the hook.
// A nil decision with no error indicates a pending asynchronous result.
func EvaluateToolCall(ctx context.Context, store ToolCallEvaluationStore, client *http.Client,
	e ToolCallEvaluation, arguments json.RawMessage, schemaFields map[string]struct{},
) (*ToolCallDecision, error) {
	if e.Key.WaitID == uuid.Nil {
		return nil, &EvalError{Kind: "invalid_request"}
	}
	var saved *ToolCallDecision
	var hook ToolCallHook
	var secret []byte
	err := store.TransactToolCall(ctx, e.TenantID, e.Key, func(current *ToolCallHook, key []byte, decision *ToolCallDecision) (*ToolCallDecision, error) {
		if decision != nil {
			copy := *decision
			saved = &copy
			return nil, nil
		}
		if err := e.validateHook(current); err != nil {
			return nil, err
		}
		hook, secret = *current, bytes.Clone(key)
		return nil, nil
	})
	if err != nil {
		return nil, err
	}
	if saved != nil {
		return saved, nil
	}
	event, err := e.event(arguments, schemaFields)
	if err != nil {
		return nil, err
	}
	raw, err := sendToolCall(ctx, client, hook, secret, event)
	if err != nil {
		return nil, err
	}
	return settleToolCall(ctx, store, e, raw, nil)
}

type toolCallCallback struct{ timestamp, signature string }

// ResolveToolCallCallback requires metadata loaded for the route's wait ID.
// It returns the verified incoming decision alongside storage or conflict errors.
func ResolveToolCallCallback(ctx context.Context, store ToolCallEvaluationStore, e ToolCallEvaluation,
	timestamp, signature string, now time.Time, raw []byte,
) (*ToolCallDecision, error) {
	if e.Key.WaitID == uuid.Nil {
		return nil, &EvalError{Kind: "invalid_request"}
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if signature == "" || err != nil || seconds < now.Add(-CallbackReplayWindow).Unix() ||
		seconds > now.Add(CallbackReplayWindow).Unix() || !VerifyCallbackTimestamp(timestamp, now) {
		return nil, &EvalError{Kind: "invalid_signature"}
	}
	return settleToolCall(ctx, store, e, raw, &toolCallCallback{timestamp, signature})
}

func settleToolCall(ctx context.Context, store ToolCallEvaluationStore, e ToolCallEvaluation,
	raw []byte, callback *toolCallCallback,
) (*ToolCallDecision, error) {
	var result, verified *ToolCallDecision
	err := store.TransactToolCall(ctx, e.TenantID, e.Key, func(hook *ToolCallHook, secret []byte, saved *ToolCallDecision) (*ToolCallDecision, error) {
		if err := e.validateHook(hook); err != nil {
			return nil, err
		}
		if callback != nil && (len(secret) == 0 ||
			!VerifyCallbackSignature(secret, callback.timestamp, e.Key.WaitID.String(), raw, callback.signature)) {
			return nil, &EvalError{Kind: "invalid_signature"}
		}
		incoming, err := parseToolCallDecision(raw, callback == nil)
		if err != nil {
			if callback != nil && err != errToolCallRequireApproval {
				return nil, err
			}
			incoming = &ToolCallDecision{Decision: "deny", Reason: ToolCallInvalidResponse}
		}
		if callback != nil {
			verified = incoming
		}
		if saved != nil {
			if incoming != nil && incoming.Decision != "pending" && *incoming != *saved {
				return nil, ErrToolCallDecisionConflict
			}
			copy := *saved
			result = &copy
			return nil, nil
		}
		if incoming.Decision != "pending" {
			result = incoming
		}
		return incoming, nil
	})
	if err != nil {
		return verified, err
	}
	return result, nil
}

func parseToolCallDecision(raw []byte, allowPending bool) (*ToolCallDecision, error) {
	invalid := &EvalError{Kind: "invalid_response"}
	if len(raw) > maxHookResponseBytes || !utf8.Valid(raw) {
		return nil, invalid
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if first, err := decoder.Token(); err != nil || first != json.Delim('{') {
		return nil, invalid
	}
	fields := make(map[string]string, 2)
	for decoder.More() {
		field, err := decoder.Token()
		if err != nil || (field != "decision" && field != "reason") {
			return nil, invalid
		}
		name := field.(string)
		if _, duplicate := fields[name]; duplicate {
			return nil, invalid
		}
		var value *string
		if err := decoder.Decode(&value); err != nil || value == nil {
			return nil, invalid
		}
		fields[name] = *value
	}
	if _, err := decoder.Token(); err != nil || decoder.Decode(new(any)) != io.EOF || len(fields["reason"]) > maxToolCallReasonBytes {
		return nil, invalid
	}
	decision, reason := fields["decision"], fields["reason"]
	switch decision {
	case "require_approval":
		return nil, errToolCallRequireApproval
	case "allow", "deny":
		// A webhook can echo credentials or other arbitrary text. Persist
		// only fixed reason codes, falling back to a generic code.
		switch reason {
		case "", "policy_denied", "approval_required":
		default:
			reason = "policy_hook_reason"
		}
		return &ToolCallDecision{Decision: decision, Reason: reason}, nil
	case "pending":
		if allowPending && reason == "" {
			return &ToolCallDecision{Decision: "pending"}, nil
		}
	}
	return nil, invalid
}

func sendToolCall(ctx context.Context, client *http.Client, hook ToolCallHook, secret []byte, event toolCallEvent) ([]byte, error) {
	if !ValidateHookURL(hook.URL) {
		return nil, &EvalError{Kind: "invalid_url"}
	}
	if len(secret) == 0 {
		return nil, &EvalError{Kind: "secret_unavailable"}
	}
	if client == nil {
		client = NewHTTPClient(nil)
	}
	effective := *client
	effective.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	body, err := json.Marshal(event)
	if err != nil {
		return nil, &EvalError{Kind: "invalid_request"}
	}
	timeout := time.Duration(hook.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, hook.URL, bytes.NewReader(body))
	if err != nil {
		return nil, &EvalError{Kind: "invalid_url"}
	}
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(EventHeader, ToolCallEvent)
	req.Header.Set(DeliveryHeader, event.ActionID)
	req.Header.Set(HookIDHeader, event.HookID.String())
	req.Header.Set(TimestampHeader, timestamp)
	req.Header.Set(SignatureHeader, Sign(secret, timestamp, body))
	res, err := effective.Do(req)
	if err != nil {
		return nil, toolCallTransportError(callCtx, err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, &EvalError{Kind: "http_status", Status: res.StatusCode}
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxHookResponseBytes+1))
	if err != nil {
		return nil, toolCallTransportError(callCtx, err)
	}
	return raw, nil
}

func toolCallTransportError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrBlockedAddress):
		return &EvalError{Kind: "blocked"}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded):
		return &EvalError{Kind: "timeout"}
	default:
		return &EvalError{Kind: "network"}
	}
}
