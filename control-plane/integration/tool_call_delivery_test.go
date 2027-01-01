//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
)

const toolCallSecret = "tool-call-delivery-secret"

func seedToolCallHook(t *testing.T, ctx context.Context, db *store.Store, stub *policyHookStub, ring *policy.KeyRing) domain.PolicyHook {
	t.Helper()
	ciphertext, version, err := ring.Encrypt([]byte(toolCallSecret))
	if err != nil {
		t.Fatal(err)
	}
	hook, err := db.CreatePolicyHook(ctx, domain.PolicyHook{
		ID: uuid.New(), TenantID: "integration", URL: stub.server.URL, Enabled: true, Events: []string{policy.ToolCallEvent},
		ToolFilter: []string{"write"}, SecretCiphertext: ciphertext, SecretKeyVersion: version, TimeoutMS: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	return hook
}

func TestToolCallControlPlaneDelivery(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	stub := newPolicyHookStub(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	runtime := &inputTestRuntime{}
	server := newPolicyInputTestServer(t, db, runtime, nil, stub.server.Client(), ring, nil)
	evaluator := worker.ToolCallEvaluator{Store: db, Keys: ring, Client: stub.server.Client()}
	deliverer := newPolicyDeliverer(db, runtime, nil)
	makeWait := func(t *testing.T, key, name string) (domain.Request, uuid.UUID) {
		t.Helper()
		request := createAdmittedRequest(t, ctx, db, conn, key, 17)
		result, err := db.ObserveRequest(ctx, domain.RequestObservation{
			RequestID: request.ID, SubmissionID: 17, IssuedAt: time.Now(), RuntimeState: "interrupted",
			PendingInputs: []domain.PendingInput{{
				ID: "policy_call", Kind: "approval", Name: name, CallID: "call", Arguments: json.RawMessage(`{"path":"private"}`),
			}},
		})
		if err != nil || len(result.Opened) != 1 {
			t.Fatalf("observe approval: %+v %v", result, err)
		}
		return request, result.Opened[0].ID
	}
	checkDelivery := func(t *testing.T, id uuid.UUID, kind, field, value string) {
		t.Helper()
		before := len(runtime.calls())
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		calls := runtime.calls()
		if len(calls) != before+1 {
			t.Fatalf("delivery count %d, want %d", len(calls), before+1)
		}
		call := calls[before]
		var payload map[string]string
		if err := json.Unmarshal(call.Payload, &payload); err != nil || payload[field] != value ||
			call.Target != "policy_call" || call.Kind != kind || call.IdempotencyKey != "tc:"+id.String()+":hook" {
			t.Fatalf("delivery %+v payload=%s err=%v", call, call.Payload, err)
		}
	}
	for _, tc := range []struct {
		name, tool, reply, input, reason string
		calls                            int
		sleep                            time.Duration
	}{
		{"no subscription", "write", "allow", "reject", "policy_unavailable", 0, 0},
		{"filter miss", "read", "allow", "reject", "policy_unavailable", 0, 0},
		{"allow", "write", "allow", "approve", "", 1, 0},
		{"deny", "write", "deny", "reject", "policy_denied", 1, 0},
		{"invalid require_approval", "write", "require_approval", "reject", "policy_invalid_response", 1, 0},
		{"outbound timeout", "write", "allow", "reject", "policy_timeout", 1, 200 * time.Millisecond},
	} {
		if tc.name == "filter miss" {
			seedToolCallHook(t, ctx, db, stub, ring)
		}
		t.Run(tc.name, func(t *testing.T) {
			_, id := makeWait(t, tc.name, tc.tool)
			before := stub.callCount()
			stub.configure(http.StatusOK, tc.reply, "", "", tc.sleep)
			if err := evaluator.Once(ctx); err != nil {
				t.Fatal(err)
			}
			if got := stub.callCount() - before; got != tc.calls {
				t.Fatalf("webhook calls=%d, want %d", got, tc.calls)
			}
			checkDelivery(t, id, tc.input, "reason", tc.reason)
		})
	}
	for _, tc := range []struct {
		name, reply, kind, field, value string
		status                          int
	}{
		{"callback allow", "allow", "approve", "", "", http.StatusOK},
		{"callback require_approval", "require_approval", "reject", "reason", "policy_invalid_response", http.StatusOK},
		{"callback versus timeout", "allow", "error", "code", "expired", http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, id := makeWait(t, tc.name, "write")
			stub.configure(http.StatusOK, "pending", "", "", 0)
			if err := evaluator.Once(ctx); err != nil {
				t.Fatal(err)
			}
			view, err := db.GetRequestWaitView(ctx, request.TenantID, request.ID)
			if err != nil || view.Waiting || len(view.PendingInputs) != 0 {
				t.Fatalf("hook wait exposed to tenant: %+v %v", view, err)
			}
			body := map[string]any{"idempotencyKey": "tenant", "target": "policy_call", "kind": "approve", "payload": map[string]any{}}
			if status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil); status != http.StatusNotFound {
				t.Fatalf("tenant resolved hook-only wait: %d %s", status, raw)
			}
			before := len(runtime.calls())
			if err := deliverer.Once(ctx); err != nil || len(runtime.calls()) != before {
				t.Fatalf("pending wait delivered before callback: %v", err)
			}
			decision := map[string]string{"decision": tc.reply}
			if status, _ := signedCallbackHTTP(t, server.URL, id.String(), "wrong-secret", decision); status != http.StatusUnauthorized {
				t.Fatalf("wrong signature status=%d", status)
			}
			var expired chan error
			if tc.status == http.StatusConflict {
				if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET deadline_at = clock_timestamp() WHERE id = $1`, id); err != nil {
					t.Fatal(err)
				}
				expired = make(chan error, 1)
				go func() { expired <- (&worker.WaitTimeoutScanner{Store: db}).Once(ctx) }()
			}
			status, raw := signedCallbackHTTP(t, server.URL, id.String(), toolCallSecret, decision)
			if expired != nil {
				if err := <-expired; err != nil {
					t.Fatal(err)
				}
			}
			if status != tc.status {
				t.Fatalf("callback status=%d want=%d body=%s", status, tc.status, raw)
			}
			checkDelivery(t, id, tc.kind, tc.field, tc.value)
			if status, _ := signedCallbackHTTP(t, server.URL, id.String(), toolCallSecret, decision); status != http.StatusConflict {
				t.Fatalf("duplicate callback status=%d", status)
			}
			if tc.reply == "require_approval" {
				requirePolicyAudit(t, ctx, conn, request.ID, "request.policy:success:pending:",
					"policy.decision.resolve:success:deny:policy_invalid_response")
				if _, err := db.AppendPendingAuditEvents(ctx, 50); err != nil {
					t.Fatal(err)
				}
				var page struct {
					Items []struct {
						Event, Result string
						Attrs         map[string]string
					}
				}
				call(t, server.URL, http.MethodGet, "/v1/audit-events", testAPIToken, nil, 200, &page)
				projected := 0
				for _, item := range page.Items {
					if item.Attrs["requestId"] == request.ID.String() && item.Event == "policy.decision.resolve" {
						projected++
						if item.Result != "success" || !reflect.DeepEqual(item.Attrs, map[string]string{
							"requestId": request.ID.String(), "policyDecisionId": id.String(), "decision": "deny",
						}) {
							t.Fatalf("unexpected tenant audit projection: %+v", item)
						}
					}
				}
				if projected != 1 {
					t.Fatalf("found %d projected callback audit rows, want 1", projected)
				}
			}
			if tc.name == "callback allow" {
				_, err := db.ObserveRequest(ctx, domain.RequestObservation{
					RequestID: request.ID, SubmissionID: 17, IssuedAt: time.Now(), PendingInputs: []domain.PendingInput{{
						ID: "manual_call", Kind: "tool_approval", Name: "write", CallID: "call",
					}},
				})
				if err != nil {
					t.Fatal(err)
				}
				body["target"], body["payload"] = "manual_call", map[string]any{"arguments": map[string]any{}}
				if status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil); status != http.StatusBadRequest || !strings.Contains(string(raw), "does not accept arguments") {
					t.Fatalf("override status=%d body=%s", status, raw)
				}
			}
		})
	}
	t.Run("pending timeout settles both waits", func(t *testing.T) {
		request, id := makeWait(t, "pending-timeout", "write")
		stub.configure(http.StatusOK, "pending", "", "", 0)
		if err := evaluator.Once(ctx); err != nil {
			t.Fatal(err)
		}
		_, policyWaitID, err := db.LookupToolCallCallback(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		tag, err := conn.Exec(ctx, `
UPDATE vela.request_waits SET deadline_at = statement_timestamp()
WHERE id IN ($1, $2) AND state = 'open'`, id, policyWaitID)
		if err != nil || tag.RowsAffected() != 2 {
			t.Fatalf("expected two open waits before timeout, updated %d: %v", tag.RowsAffected(), err)
		}
		if err := (&worker.WaitTimeoutScanner{Store: db}).Once(ctx); err != nil {
			t.Fatal(err)
		}

		var state, kind, source, decision, reason string
		var cleared bool
		err = conn.QueryRow(ctx, `
SELECT w.state, COALESCE(w.resolution_kind, ''), COALESCE(w.resolution_source, ''),
       COALESCE(e.decision, ''), e.reason, w.cleared_at IS NOT NULL
FROM vela.tool_call_evaluations e
JOIN vela.request_waits w ON w.id = e.policy_wait_id
WHERE e.wait_id = $1 AND w.id = $2`, id, policyWaitID).
			Scan(&state, &kind, &source, &decision, &reason, &cleared)
		if err != nil {
			t.Fatalf("load evaluation and linked policy wait after timeout: %v", err)
		}
		if state != "accepted" || kind != "deny" || source != "timeout" || !cleared {
			t.Fatalf("policy wait after timeout: state=%s kind=%s source=%s cleared=%v", state, kind, source, cleared)
		}
		if decision != "deny" || reason != "policy_timeout" {
			t.Fatalf("evaluation after timeout: decision=%s reason=%s", decision, reason)
		}
		checkDelivery(t, id, "error", "code", "expired")
		requirePolicyAudit(t, ctx, conn, request.ID, "request.policy:success:pending:",
			"request.policy:denied:deny:policy_timeout")
	})
	t.Run("lost delivery", func(t *testing.T) {
		_, id := makeWait(t, "lost delivery", "write")
		stub.configure(http.StatusOK, "allow", "", "", 0)
		if err := evaluator.Once(ctx); err != nil {
			t.Fatal(err)
		}
		runtime.setInputErr(actor.ErrInputUnavailable)
		checkDelivery(t, id, "approve", "", "")
		runtime.setInputErr(nil)
		if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET next_attempt_at = clock_timestamp() WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		checkDelivery(t, id, "approve", "", "")
		calls := runtime.calls()
		if !reflect.DeepEqual(calls[len(calls)-2], calls[len(calls)-1]) {
			t.Fatalf("runtime retry changed the input: %+v", calls[len(calls)-2:])
		}
	})
}

func TestToolCallDeliveryWakesSuspendedActor(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "tool-call-wake")
	stub := newPolicyHookStub(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	env.actorStub.setRequestBehavior("tool-call-wake", stubRequestBehavior{
		status: "placed", state: "interrupted", afterStatus: "done",
		pending: []map[string]any{{"id": "policy_call", "kind": "approval", "name": "write", "callId": "call"}},
	})
	startPhase2Workers(t, env, true)
	req := env.createRequest(t, agent, "tool-call-wake", "agg-tool-call")
	eventually(t, 10*time.Second, func() bool {
		candidates, err := env.db.ListToolCallCandidates(env.ctx, 8)
		return err == nil && len(candidates) == 1 && candidates[0].RequestID == req.ID
	})
	// Mock the future runtime admission pin after dispatch so this test
	// exercises delivery without bypassing the production dispatch gate.
	hook := seedToolCallHook(t, env.ctx, env.db, stub, ring)
	env.exec(t, `INSERT INTO vela.request_tool_call_pins (request_id, hook_id, generation, selectors)
VALUES ($1, $2, $3, ARRAY['write'])`, req.ID, hook.ID, hook.Generation)
	env.ageAggregate(t, agent.Agent.ID, "agg-tool-call", 20*time.Minute)
	if n, err := env.maintainer(10*time.Minute).SuspendIdle(env.ctx, 10); n != 1 || err != nil {
		t.Fatalf("suspend count=%d err=%v", n, err)
	}
	evaluator := worker.ToolCallEvaluator{Store: env.db, Keys: ring, Client: stub.server.Client()}
	if err := evaluator.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-tool-call"); record.State != "suspended" {
		t.Fatalf("evaluation woke Actor: %+v", record)
	}
	deliverer := worker.WaitDeliverer{
		Store: env.db, Handlers: worker.NewResolutionHandlers(env.db, env.resolver, env.provisioner), Logger: env.logger,
	}
	if err := deliverer.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	inputs := env.actorStub.submissionInputs("tool-call-wake")
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-tool-call"); record.State != "active" ||
		len(inputs) != 1 || inputs[0].Kind != "approve" || inputs[0].Target != "policy_call" {
		t.Fatalf("wake: state=%s inputs=%+v", record.State, inputs)
	}
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, req.ID)
		return err == nil && current.Status == "completed"
	})
}
