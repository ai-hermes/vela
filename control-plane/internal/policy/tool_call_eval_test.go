package policy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type toolCallTestStore struct {
	hook   *ToolCallHook
	secret []byte
	saved  map[ToolCallDecisionKey]ToolCallDecision
}

func (s *toolCallTestStore) TransactToolCall(_ context.Context, _ string, key ToolCallDecisionKey,
	update func(*ToolCallHook, []byte, *ToolCallDecision) (*ToolCallDecision, error),
) error {
	var previous *ToolCallDecision
	if saved, ok := s.saved[key]; ok {
		previous = &saved
	}
	incoming, err := update(s.hook, s.secret, previous)
	if err == nil && incoming != nil && incoming.Decision != "pending" {
		s.saved[key] = *incoming
	}
	return err
}

func newToolCallTest(t *testing.T) (*toolCallTestStore, ToolCallEvaluation) {
	hook := testHook(t, "https://hook.example/test", 1000)
	hook.Events = []string{ToolCallEvent}
	store := &toolCallTestStore{
		hook: &ToolCallHook{PolicyHook: hook, Generation: 7}, secret: []byte("test secret"),
		saved: make(map[ToolCallDecisionKey]ToolCallDecision),
	}
	return store, ToolCallEvaluation{
		Key:    ToolCallDecisionKey{RequestID: uuid.New(), WaitID: uuid.New(), HookID: hook.ID, Generation: 7},
		CallID: "call_1", TenantID: hook.TenantID, AgentID: uuid.New(),
		SubmissionID: 139, Target: "policy_call_1", CanonicalName: "mcp:memory/write", ManualApprovalRequired: true,
	}
}

type toolCallTestTransport func(*http.Request) (*http.Response, error)

func (f toolCallTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func toolCallTestClient(reply string, check func(*http.Request)) *http.Client {
	return &http.Client{Transport: toolCallTestTransport(func(req *http.Request) (*http.Response, error) {
		check(req)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(reply))}, nil
	})}
}

func TestEvaluateToolCallIsolatesWaits(t *testing.T) {
	store, evaluation := newToolCallTest(t)
	hook := store.hook
	for _, outcome := range []string{"allow", "deny"} {
		t.Run(outcome, func(t *testing.T) {
			store.hook, evaluation.Key.WaitID, evaluation.Target = hook, uuid.New(), "pending_"+outcome
			requests := 0
			client := toolCallTestClient(fmt.Sprintf(`{"decision":%q,"reason":"Bearer PRIVATE_REASON"}`, outcome), func(req *http.Request) {
				requests++
				raw, err := io.ReadAll(req.Body)
				req.Body.Close()
				if err != nil || req.Method != http.MethodPost || req.Header.Get(EventHeader) != ToolCallEvent ||
					req.Header.Get(DeliveryHeader) != evaluation.Key.WaitID.String() || req.Header.Get(HookIDHeader) != evaluation.Key.HookID.String() ||
					!VerifySignature(store.secret, req.Header.Get(TimestampHeader), raw, req.Header.Get(SignatureHeader)) {
					t.Fatalf("invalid outbound request: %v", err)
				}
				var event toolCallEvent
				if err := json.Unmarshal(raw, &event); err != nil || event.Tool.Name != evaluation.CanonicalName ||
					event.Tool.ArgumentSummary != "path=[REDACTED]" || event.Tool.Truncated ||
					event.RequestID != evaluation.Key.RequestID || event.CallID != evaluation.CallID ||
					event.ActionID != evaluation.Key.WaitID.String() || event.Target != evaluation.Target ||
					!event.PermissionDelta.ManualApprovalRequired || event.PermissionDelta.Overrides {
					t.Fatalf("unexpected event: %s (%v)", raw, err)
				}
				for _, forbidden := range []string{`"arguments"`, "PRIVATE_VALUE", "PRIVATE_KEY", "PRIVATE_NESTED"} {
					if strings.Contains(string(raw), forbidden) {
						t.Fatalf("outbound request disclosed %q: %s", forbidden, raw)
					}
				}
			})
			args := json.RawMessage(`{"path":"PRIVATE_VALUE","PRIVATE_KEY":{"nested":"PRIVATE_NESTED"}}`)
			got, err := EvaluateToolCall(context.Background(), store, client, evaluation, args, map[string]struct{}{"path": {}})
			want := ToolCallDecision{Decision: outcome, Reason: "policy_hook_reason"}
			if err != nil || got == nil || *got != want || store.saved[evaluation.Key] != want {
				t.Fatalf("got %+v, %v; want %+v", got, err, want)
			}
			store.hook = nil
			got, err = EvaluateToolCall(context.Background(), store, client, evaluation, nil, nil)
			if err != nil || got == nil || *got != want || requests != 1 {
				t.Fatalf("retry got %+v, %v after %d sends", got, err, requests)
			}
		})
	}
}

func TestToolCallCallbackIsolatesWaits(t *testing.T) {
	store, evaluation := newToolCallTest(t)
	ctx := context.Background()
	client := toolCallTestClient(`{"decision":"pending"}`, func(*http.Request) {})
	if got, err := EvaluateToolCall(ctx, store, client, evaluation, nil, nil); err != nil || got != nil || len(store.saved) != 0 {
		t.Fatalf("pending got %+v, %v, saved %+v", got, err, store.saved)
	}
	now := time.Unix(1800000000, 0)
	timestamp := fmt.Sprint(now.Unix())
	first := evaluation.Key.WaitID
	allow := []byte(`{"decision":"allow"}`)
	sign := func(id uuid.UUID, raw []byte) string { return SignCallback(store.secret, timestamp, id.String(), raw) }
	resolve := func(raw []byte, sig string, clock time.Time) (*ToolCallDecision, error) {
		return ResolveToolCallCallback(ctx, store, evaluation, timestamp, sig, clock, raw)
	}
	deny := []byte(`{"decision":"deny"}`)
	for _, errCase := range []struct {
		body      []byte
		signature string
		now       time.Time
	}{
		{allow, sign(uuid.New(), allow), now},
		{deny, sign(first, allow), now},
		{allow, sign(first, allow), now.Add(CallbackReplayWindow + time.Second)},
	} {
		if _, err := resolve(errCase.body, errCase.signature, errCase.now); EvalErrorKind(err) != "invalid_signature" || len(store.saved) != 0 {
			t.Fatalf("got %v, saved %+v; want invalid_signature without a receipt", err, store.saved)
		}
	}
	signature := sign(first, allow)
	for attempt := 0; attempt < 2; attempt++ {
		if got, err := resolve(allow, signature, now); err != nil || got == nil || got.Decision != "allow" {
			t.Fatalf("callback %d got %+v, %v", attempt, got, err)
		}
	}
	evaluation.Key.WaitID = uuid.New()
	if got, err := resolve(deny, sign(evaluation.Key.WaitID, deny), now); err != nil || got == nil || got.Decision != "deny" {
		t.Fatalf("separate wait got %+v, %v", got, err)
	}
	evaluation.Key.WaitID = first
	if _, err := resolve(deny, sign(first, deny), now); !errors.Is(err, ErrToolCallDecisionConflict) {
		t.Fatalf("conflicting callback got %v", err)
	}
	store.hook.Generation++
	if _, err := resolve(allow, signature, now); EvalErrorKind(err) != "policy_unavailable" {
		t.Fatalf("drifted callback got %v", err)
	}
	if store.saved[evaluation.Key].Decision != "allow" {
		t.Fatalf("first receipt was overwritten: %+v", store.saved)
	}
}

func TestToolCallPinRecheckedBeforeSendAndSettle(t *testing.T) {
	store, evaluation := newToolCallTest(t)
	ctx := context.Background()
	client := toolCallTestClient(`{"decision":"allow"}`, func(*http.Request) { store.hook.Generation++ })
	if _, err := EvaluateToolCall(ctx, store, client, evaluation, nil, nil); EvalErrorKind(err) != "policy_unavailable" || len(store.saved) != 0 {
		t.Fatalf("drift during send got %v, saved %+v", err, store.saved)
	}
	hook := store.hook
	hook.Generation = evaluation.Key.Generation
	client = toolCallTestClient("", func(*http.Request) { t.Fatal("unavailable hook was contacted") })
	for _, change := range []func(){
		func() { hook.Enabled = false },
		func() { hook.Enabled, hook.Events = true, []string{"request.input"} },
		func() { store.hook = nil },
	} {
		change()
		if _, err := EvaluateToolCall(ctx, store, client, evaluation, nil, nil); EvalErrorKind(err) != "policy_unavailable" {
			t.Fatalf("unavailable hook got %v", err)
		}
	}
}

func TestToolCallDecisionRejectsUnexpectedFields(t *testing.T) {
	for _, raw := range []string{
		`{"decision":"allow","name":"different_tool"}`, `{"decision":"allow","arguments":{}}`,
		`{"decision":"allow","permissionDelta":{"overrides":true}}`, `{"decision":"pending"}`,
		`{"decision":"deny","decision":"allow"}`, `{"Decision":"allow"}`, `{"decision":null}`,
		`{"decision":"deny","reason":null}`, `{"decision":"allow"}{}`, `{"decision":"unknown"}`,
		fmt.Sprintf(`{"decision":"deny","reason":%q}`, strings.Repeat("界", 200)),
	} {
		if result, err := parseToolCallDecision([]byte(raw), false); err == nil {
			t.Errorf("accepted %s as %+v", raw, result)
		}
	}
}

func TestToolCallRequireApprovalSettlesAsDeny(t *testing.T) {
	ctx := context.Background()
	raw := `{"decision":"require_approval","reason":"untrusted"}`
	if decision, err := parseToolCallDecision([]byte(raw), true); decision != nil || EvalErrorKind(err) != "invalid_response" {
		t.Fatalf("parser got %+v, %v", decision, err)
	}
	want := ToolCallDecision{Decision: "deny", Reason: "policy_invalid_response"}
	store, evaluation := newToolCallTest(t)
	client := toolCallTestClient(raw, func(*http.Request) {})
	got, err := EvaluateToolCall(ctx, store, client, evaluation, nil, nil)
	if err != nil || got == nil || *got != want {
		t.Fatalf("webhook got %+v, %v", got, err)
	}
	evaluation.Key.WaitID = uuid.New()
	now := time.Now()
	timestamp := fmt.Sprint(now.Unix())
	sig := SignCallback(store.secret, timestamp, evaluation.Key.WaitID.String(), []byte(raw))
	got, err = ResolveToolCallCallback(ctx, store, evaluation, timestamp, sig, now, []byte(raw))
	if err != nil || got == nil || *got != want {
		t.Fatalf("callback got %+v, %v", got, err)
	}
}
