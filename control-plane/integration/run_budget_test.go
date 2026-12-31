//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
)

func TestRunBudgetAdmissionAndReplay(t *testing.T) {
	for _, policy := range []string{"shared", "dedicated"} {
		t.Run(policy, func(t *testing.T) {
			ctx, db, server := newRegistry(t)
			if policy == "dedicated" {
				server = newDedicatedServer(t, db, &fakeDedicatedAte{}, nil)
			}
			agent := registerAgentWithPolicy(t, server.URL, "integration", "budget-"+policy, policy)
			id := agent.Agent.ID
			path := "/v1/agents/" + id.String() + "/requests"
			createRevision(t, server.URL, id, json.RawMessage(
				`{"revisionId":"first","config":{"runBudget":{"maxTokens":1000,"maxCostNanoUsd":25000000}}}`), 201)
			call(t, server.URL, "POST", revisionPath("integration", id)+"/first/activate", adminToken, nil, 400, nil)

			conn, err := pgx.Connect(ctx, testDatabaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			// Simulate revisions activated for a budget-capable harness. This
			// batch rejects activation until a harness implements the feature.
			setActive := func(revision string) {
				t.Helper()
				if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active',activated_at=now()
WHERE tenant_id='integration' AND agent_id=$1 AND revision_id=$2`, id, revision); err != nil {
					t.Fatal(err)
				}
			}
			submit := func(requestID, fields string, status int) requestEnvelope {
				t.Helper()
				var result requestEnvelope
				call(t, server.URL, "POST", path, testAPIToken,
					json.RawMessage(`{"prompt":"hello","requestId":"`+requestID+`"`+fields+`}`), status, &result)
				return result
			}
			submit("lower", `,"runBudget":{"maxTokens":600}`, 400)
			setActive("first")
			submit("lower", `,"runBudget":{"maxTokens":1001}`, 400)
			submit("lower", `,"runBudget":null`, 400)
			lower := submit("lower", `,"runBudget":{"maxTokens":600}`, 202)
			empty := submit("empty", "", 202)
			if !lower.Created || !empty.Created {
				t.Fatal("valid submissions should create requests")
			}
			var revision string
			var pinned struct {
				domain.RunBudget
				Ceiling domain.RunBudgetLimits
			}
			if err := conn.QueryRow(ctx, `SELECT c.revision_id,b.budget
FROM vela.request_run_budgets b JOIN vela.agent_config_revisions c ON c.id=b.config_revision_id
WHERE b.request_id=$1`, lower.Request.ID).Scan(&revision, &pinned); err != nil {
				t.Fatal(err)
			}
			ceiling := domain.RunBudgetLimits{MaxTokens: 1000, MaxCostNanoUSD: 25000000}
			if revision != "first" || pinned.Ceiling != ceiling ||
				pinned.MaxTokens != 600 || pinned.MaxCostNanoUSD != ceiling.MaxCostNanoUSD ||
				pinned.OnExhausted != "fail" || pinned.MinOutputTokens != 1 {
				t.Fatalf("pinned revision and budget = %s %+v", revision, pinned)
			}
			createRevision(t, server.URL, id, json.RawMessage(
				`{"revisionId":"next","config":{"runBudget":{"maxTokens":500}}}`), 201)
			call(t, server.URL, "POST", revisionPath("integration", id)+"/first/archive", adminToken, nil, 200, nil)
			setActive("next")
			submit("new", `,"runBudget":{"maxCostNanoUsd":1}`, 400)

			// A full daily quota must not interrupt replay, even after the
			// original override stops fitting the active revision.
			one := int64(1)
			if _, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
				DailyTokens: domain.TenantQuotaOverridePatch{Set: true, Value: &one},
			}, "test"); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec(ctx, `INSERT INTO vela.tenant_token_usage (tenant_id,day,used_tokens)
VALUES ('integration',(now() AT TIME ZONE 'UTC')::date,1)`); err != nil {
				t.Fatal(err)
			}
			submit("fresh", "", 429)
			for _, check := range []struct {
				key, fields string
				original    requestEnvelope
			}{{"lower", `,"runBudget":{"maxTokens":6e2}`, lower}, {"empty", `,"runBudget":{}`, empty}} {
				if got := submit(check.key, check.fields, 202); got.Created || got.Request.ID != check.original.Request.ID {
					t.Fatalf("replay %s created=%v id=%s", check.key, got.Created, got.Request.ID)
				}
			}
			submit("lower", `,"runBudget":{"maxTokens":400}`, 409)
			submit("lower", "", 409)
		})
	}
}

type budgetDispatchRuntime struct {
	completedActor
	capability      json.RawMessage
	unavailableOnce bool
	probes          atomic.Int32
	submissions     atomic.Int32
}

func (r *budgetDispatchRuntime) Capabilities(context.Context) (actor.Capabilities, error) {
	if r.probes.Add(1) == 1 && r.unavailableOnce {
		return actor.Capabilities{}, actor.ErrCapabilitiesUnavailable
	}
	return actor.Capabilities{Features: actor.CapabilitiesFeatures{RunBudget: r.capability}}, nil
}

func (r *budgetDispatchRuntime) Submit(ctx context.Context, id, prompt, aggregate string) (actor.Submission, error) {
	r.submissions.Add(1)
	return r.completedActor.Submit(ctx, id, prompt, aggregate)
}

func TestRunBudgetDispatchGate(t *testing.T) {
	for _, test := range []struct {
		name, mode, capability, wantStatus string
		unavailableOnce                    bool
	}{
		{"missing capability", "fail", "", "failed", false},
		{"fail alone cannot serve pending", "pending", `"fail"`, "failed", false},
		{"probe retry before confirmed unsupported", "fail", `false`, "failed", true},
		{"supported before budget admission is wired", "pending", `"fail+pending"`, "queued", false},
		{"unbudgeted request", "", "", "admitted", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, db, conn := setupNotifyTest(t)
			server := newConfigRevisionServer(t, ctx, db, nil, nil)
			agentID := register(t, server.URL, "integration", "budget-gate").Agent.ID
			revisions := revisionPath("integration", agentID)
			if test.mode != "" {
				createRevision(t, server.URL, agentID, map[string]any{
					"revisionId": "budget",
					"config": map[string]any{"runBudget": map[string]any{
						"maxTokens": 1000, "onExhausted": test.mode,
					}},
				}, 201)
				// Simulate an active revision without enabling production activation.
				if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active', activated_at=now()
WHERE agent_id=$1 AND revision_id='budget'`, agentID); err != nil {
					t.Fatal(err)
				}
			}
			first := postRequest(t, server.URL+"/v1/agents/"+agentID.String()+"/requests", "budget-gate", "hello")
			if !first.Created || first.Request.Status != "queued" {
				t.Fatalf("submission did not queue: %+v", first)
			}
			if test.mode != "" {
				call(t, server.URL, "POST", revisions+"/budget/archive", adminToken, nil, 200, nil)
			}

			queue, err := stream.Open(ctx, testRedisAddr, "", 0, "test:budget:requests", "test-budget", "dispatcher")
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Close()
			id := first.Request.ID
			if _, err := queue.Publish(ctx, domain.OutboxEvent{
				ID: 1, AggregateID: id, EventType: domain.RequestQueuedEvent, Payload: json.RawMessage(`{}`),
			}); err != nil {
				t.Fatal(err)
			}
			runtime := &budgetDispatchRuntime{capability: json.RawMessage(test.capability), unavailableOnce: test.unavailableOnce}
			dispatcher := &worker.Dispatcher{
				Store: db, Stream: queue, Resolver: fixedResolver{runtime},
				MinIdle: 20 * time.Millisecond, RetryBase: 20 * time.Millisecond,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- dispatcher.Run(runCtx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			eventually(t, 5*time.Second, func() bool {
				req, err := db.GetRequestByID(ctx, id)
				return err == nil && req.Status == test.wantStatus &&
					(test.wantStatus != "queued" || req.DispatchNextAttemptAt != nil)
			})
			current, err := db.GetRequestByID(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			wantAttempts := 0
			if test.unavailableOnce {
				wantAttempts = 1
			}
			if current.DispatchAttempts != wantAttempts {
				t.Fatalf("dispatch attempts = %d, want %d", current.DispatchAttempts, wantAttempts)
			}
			if test.mode == "" {
				if runtime.submissions.Load() != 1 || runtime.probes.Load() != 0 {
					t.Fatalf("unbudgeted dispatch submitted %d times, probed %d times", runtime.submissions.Load(), runtime.probes.Load())
				}
				return
			}
			if runtime.submissions.Load() != 0 || current.ActorSubmissionID != nil || runtime.probes.Load() < int32(wantAttempts+1) {
				t.Fatalf("budgeted dispatch submitted %d times, probed %d times, request=%+v",
					runtime.submissions.Load(), runtime.probes.Load(), current)
			}
			if test.wantStatus != "failed" {
				return
			}
			var out struct {
				Request struct {
					Status  string
					Failure map[string]string
				}
			}
			call(t, server.URL, "GET", "/v1/requests/"+id.String(), testAPIToken, nil, 200, &out)
			if out.Request.Status != "failed" || out.Request.Failure["kind"] != "actor_failed" || out.Request.Failure["reason"] != "budget_unsupported" {
				t.Fatalf("tenant request = %+v", out.Request)
			}
			response, lines := openEventsStream(t, ctx, server.URL, id)
			defer response.Body.Close()
			awaitSSEContains(t, lines, `"failure":{"kind":"actor_failed","reason":"budget_unsupported"}`, time.Second)
		})
	}
}
