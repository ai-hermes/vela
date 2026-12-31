//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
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
			submit := func(requestID, fields string, status int) requestEnvelope {
				t.Helper()
				var result requestEnvelope
				call(t, server.URL, "POST", path, testAPIToken,
					json.RawMessage(`{"prompt":"hello","requestId":"`+requestID+`"`+fields+`}`), status, &result)
				return result
			}
			submit("lower", `,"runBudget":{"maxTokens":600}`, 400)
			unbudgeted := submit("unbudgeted", "", 202)
			if _, err := db.GetRequestPricingPin(ctx, unbudgeted.Request.ID); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatalf("unbudgeted request pricing lookup = %v, want no rows", err)
			}
			firstPricing, err := db.CurrentPricing(ctx)
			if err != nil {
				t.Fatal(err)
			}
			activateBudgetTestRevision(t, ctx, conn, id, "first")
			submit("lower", `,"runBudget":{"maxTokens":1001}`, 400)
			submit("lower", `,"runBudget":null`, 400)
			lower := submit("lower", `,"runBudget":{"maxTokens":600}`, 202)
			empty := submit("empty", "", 202)
			if !lower.Created || !empty.Created {
				t.Fatal("valid submissions should create requests")
			}
			assertRequestPricingPin(t, ctx, db, lower.Request.ID, firstPricing)
			assertRequestPricingPin(t, ctx, db, empty.Request.ID, firstPricing)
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
			activateBudgetTestRevision(t, ctx, conn, id, "next")
			submit("new", `,"runBudget":{"maxCostNanoUsd":1}`, 400)
			nextPricing := publishTestPricing(t, ctx, db, firstPricing.Version, 42)
			tokenOnly := submit("token-only", "", 202)
			if !tokenOnly.Created {
				t.Fatal("token-only submission should create a request")
			}
			assertRequestPricingPin(t, ctx, db, tokenOnly.Request.ID, nextPricing)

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
				assertRequestPricingPin(t, ctx, db, check.original.Request.ID, firstPricing)
			}
			submit("lower", `,"runBudget":{"maxTokens":400}`, 409)
			submit("lower", "", 409)
		})
	}
}

// Simulate activation on a budget-capable harness while the real activation
// gate rejects budget revisions.
func activateBudgetTestRevision(t *testing.T, ctx context.Context, conn *pgx.Conn, agentID uuid.UUID, revision string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active',activated_at=now()
WHERE tenant_id='integration' AND agent_id=$1 AND revision_id=$2`, agentID, revision); err != nil {
		t.Fatal(err)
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

func (r *budgetDispatchRuntime) Submit(ctx context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	r.submissions.Add(1)
	return r.completedActor.Submit(ctx, input)
}

func TestRunBudgetDispatchGate(t *testing.T) {
	const maxAttempts = 2
	for _, test := range []struct {
		name, mode, capability             string
		unavailableOnce, capped, dedicated bool
	}{
		{name: "missing capability", mode: "fail"},
		{name: "fail alone cannot serve pending", mode: "pending", capability: `"fail"`},
		{name: "probe retry before confirmed unsupported", mode: "fail", capability: `false`, unavailableOnce: true},
		{name: "shared matching capability reaches limit", mode: "pending", capability: `"fail+pending"`, capped: true},
		{name: "dedicated matching capability reaches limit", mode: "pending", capability: `"fail+pending"`, capped: true, dedicated: true},
		{name: "unbudgeted request"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var ctx context.Context
			var db *store.Store
			var resumer worker.DedicatedResumer
			var baseURL string
			policy := "shared"
			if test.dedicated {
				env := newPhase2Env(t, 0)
				ctx, db, baseURL, resumer = env.ctx, env.db, env.server.URL, env.provisioner
				policy = "dedicated"
			} else {
				ctx, db, _ = setupNotifyTest(t)
				baseURL = newConfigRevisionServer(t, ctx, db, nil, nil).URL
			}
			agentID := registerAgentWithPolicy(t, baseURL, "integration", "budget-gate", policy).Agent.ID
			revisions := revisionPath("integration", agentID)
			if test.mode != "" {
				createRevision(t, baseURL, agentID, map[string]any{
					"revisionId": "budget",
					"config": map[string]any{"runBudget": map[string]any{
						"maxTokens": 1000, "onExhausted": test.mode,
					}},
				}, 201)
				// Simulate an active revision without enabling production activation.
				conn, err := pgx.Connect(ctx, testDatabaseURL)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close(ctx)
				if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active', activated_at=now()
WHERE agent_id=$1 AND revision_id='budget'`, agentID); err != nil {
					t.Fatal(err)
				}
			}
			first := postRequest(t, baseURL+"/v1/agents/"+agentID.String()+"/requests", "budget-gate", "hello")
			if !first.Created || first.Request.Status != "queued" {
				t.Fatalf("submission did not queue: %+v", first)
			}
			if test.mode != "" {
				call(t, baseURL, "POST", revisions+"/budget/archive", adminToken, nil, 200, nil)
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
				Store: db, Stream: queue, Resolver: fixedResolver{runtime}, Resumer: resumer,
				MinIdle: 20 * time.Millisecond, RetryBase: 20 * time.Millisecond,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxAttempts: maxAttempts,
			}
			var elapsed atomic.Int64
			if test.capped {
				start := time.Now()
				dispatcher.Now = func() time.Time { return start.Add(time.Duration(elapsed.Load())) }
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
			if test.capped {
				eventually(t, 5*time.Second, func() bool {
					req, err := db.GetRequestByID(ctx, id)
					return err == nil && req.Status == "queued" && req.DispatchAttempts == 1 && req.DispatchNextAttemptAt != nil
				})
				elapsed.Store(int64(time.Second))
			}
			wantStatus := "failed"
			if test.mode == "" {
				wantStatus = "admitted"
			}
			eventually(t, 5*time.Second, func() bool {
				req, err := db.GetRequestByID(ctx, id)
				return err == nil && req.Status == wantStatus
			})
			current, err := db.GetRequestByID(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			wantAttempts, wantProbes := 0, int32(1)
			if test.unavailableOnce {
				wantAttempts, wantProbes = 1, 2
			}
			if test.capped {
				wantAttempts, wantProbes = maxAttempts, maxAttempts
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
			if runtime.submissions.Load() != 0 || current.ActorSubmissionID != nil || runtime.probes.Load() != wantProbes {
				t.Fatalf("budgeted dispatch submitted %d times, probed %d times, request=%+v",
					runtime.submissions.Load(), runtime.probes.Load(), current)
			}
			if test.capped {
				if current.DispatchNextAttemptAt != nil {
					t.Fatal("exhausted budgeted request still has a scheduled attempt")
				}
				redisClient := redis.NewClient(&redis.Options{Addr: testRedisAddr})
				defer redisClient.Close()
				eventually(t, time.Second, func() bool {
					pending, err := redisClient.XPending(ctx, "test:budget:requests", "test-budget").Result()
					return err == nil && pending.Count == 0
				})
			}
			var out struct {
				Request struct {
					Status  string
					Failure map[string]string
				}
			}
			call(t, baseURL, "GET", "/v1/requests/"+id.String(), testAPIToken, nil, 200, &out)
			if out.Request.Status != "failed" || out.Request.Failure["kind"] != "actor_failed" || out.Request.Failure["reason"] != "budget_unsupported" {
				t.Fatalf("tenant request = %+v", out.Request)
			}
			response, lines := openEventsStream(t, ctx, baseURL, id)
			defer response.Body.Close()
			awaitSSEContains(t, lines, `"failure":{"kind":"actor_failed","reason":"budget_unsupported"}`, time.Second)
		})
	}
}
