//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestEmergencyTenantCooperativeConvergence(t *testing.T) {
	env := newPhase2Env(t, 0)
	base := env.server.URL
	agent := env.registerDedicated(t, "emergency-cooperative")
	env.actorStub.setRequestBehavior("emergency-waiting", stubRequestBehavior{
		status: "placed", state: "interrupted", pending: []map[string]any{{"id": "pi_1", "kind": "tool_approval", "name": "bash"}},
	})
	admitted := admitEmergencyRun(t, env, agent, "emergency-waiting")
	queued := env.createRequest(t, agent, "emergency-queued", "emergency")
	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	go (&worker.Reconciler{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(ctx)
	go (&worker.Harvester{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(ctx)
	eventually(t, 5*time.Second, func() bool {
		view, err := env.db.GetRequestWaitView(ctx, "integration", admitted.ID)
		return err == nil && view.Waiting
	})
	p := "/admin/v1/tenants/integration/"
	var enabled, duplicate store.EmergencySwitch
	call(t, base, "POST", p+"suspend", testAPIToken, map[string]string{"reason": "drill"}, 401, nil)
	call(t, base, "POST", p+"suspend", adminToken, map[string]string{"reason": "drill"}, 200, &enabled)
	call(t, base, "POST", p+"suspend", adminToken, map[string]string{"reason": "repeat"}, 200, &duplicate)
	if !enabled.Changed || enabled.SuspendedAt == nil || enabled.AffectedRequests != 2 || duplicate.Changed ||
		duplicate.AffectedRequests != 0 || duplicate.SuspendedAt == nil || !duplicate.SuspendedAt.Equal(*enabled.SuspendedAt) {
		t.Fatalf("suspend = %+v, duplicate = %+v", enabled, duplicate)
	}
	submitPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	assertEmergencyDenied(t, base+submitPath, testAPIToken, "tenant")
	var replay multitenantSubmit
	call(t, base, "POST", submitPath, testAPIToken, map[string]string{
		"requestId": "emergency-queued", "prompt": "hello", "aggregateId": "emergency",
	}, 202, &replay)
	if replay.Created || replay.Request.ID != queued.ID {
		t.Fatalf("replay = %+v", replay)
	}
	canceler := &worker.Canceler{Store: env.db, Resolver: env.resolver, Resumer: env.provisioner, Logger: env.logger, Batch: 1}
	for range 2 {
		if err := canceler.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, 5*time.Second, func() bool {
		current, err := env.db.GetRequestByID(ctx, admitted.ID)
		return err == nil && current.Status == "failed"
	})
	var last time.Time
	for _, id := range []uuid.UUID{queued.ID, admitted.ID} {
		current, err := env.db.GetRequestByID(ctx, id)
		if err != nil || current.Status != "failed" || current.CancelReason == nil || *current.CancelReason != "emergency_stop" {
			t.Fatalf("request %s = %+v, err = %v", id, current, err)
		}
		if current.UpdatedAt.After(last) {
			last = current.UpdatedAt
		}
	}
	t.Logf("integration test (cooperative, queued + waiting): suspend to last terminal = %s", last.Sub(*enabled.SuspendedAt))
	call(t, base, "POST", p+"resume", adminToken, map[string]string{"reason": "drill complete"}, 200, nil)
	env.createRequest(t, agent, "emergency-after-resume", "emergency")
}

func TestEmergencyGlobalConcurrentAdmission(t *testing.T) {
	env := newMultitenantEnv(t, 0)
	var logs bytes.Buffer
	server := env.newServer(t, func(a *api.API) { a.Logger = slog.New(slog.NewJSONHandler(&logs, nil)) })
	base := server.URL
	peer := env.tenantWithKey(t, base, "emergency-peer")
	first := register(t, base, "integration", "emergency-shared")
	second := register(t, base, peer.TenantID, "emergency-peer-shared")
	peerQueued := env.submit(t, base, peer.Key, second, "peer-queued", "default", "queued", 202).Request
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(env.ctx)
	block, err := conn.Begin(env.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer block.Rollback(env.ctx)
	if _, err := block.Exec(env.ctx, `LOCK vela.agent_requests IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	firstPath := base + "/v1/agents/" + first.Agent.ID.String() + "/requests"
	secondPath := base + "/v1/agents/" + second.Agent.ID.String() + "/requests"
	submitted := make(chan multitenantResponse, 1)
	go func() {
		submitted <- multitenantDo(t, "POST", firstPath, map[string]string{"Authorization": "Bearer " + testAPIToken},
			map[string]string{"requestId": "raced", "prompt": "raced"})
	}()
	waitForBlockedEmergencySQL(t, env.ctx, "INSERT INTO vela.agent_requests")
	activated := make(chan multitenantResponse, 1)
	go func() {
		activated <- multitenantDo(t, "POST", base+"/admin/kill-switch", map[string]string{"Authorization": "Bearer " + adminToken},
			map[string]any{"enabled": true, "reason": "global drill"})
	}()
	waitForBlockedEmergencySQL(t, env.ctx, "SELECT pg_advisory_xact_lock(hashtextextended")
	if err := block.Commit(env.ctx); err != nil {
		t.Fatal(err)
	}
	raced := readEmergencyResult[multitenantSubmit](t, env.ctx, submitted, 202).Request
	switchResult := readEmergencyResult[store.EmergencySwitch](t, env.ctx, activated, 200)
	if !switchResult.Changed || switchResult.SuspendedAt == nil || switchResult.AffectedRequests != 2 {
		t.Fatalf("global switch = %+v", switchResult)
	}
	call(t, base, "GET", "/admin/v1/tenants", adminToken, nil, 200, nil)
	reopened, err := store.Open(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted := httptest.NewServer(api.API{Store: reopened, AdminToken: adminToken, Logger: env.logger}.Router())
	defer restarted.Close()
	assertEmergencyDenied(t, restarted.URL+"/v1/agents/"+first.Agent.ID.String()+"/requests", testAPIToken, "global")
	assertEmergencyDenied(t, secondPath, peer.Key, "global")
	call(t, base, "POST", "/admin/v1/tenants/integration/suspend", adminToken, map[string]string{"reason": "tenant drill"}, 200, nil)
	call(t, base, "POST", "/admin/v1/kill-switch", adminToken, map[string]any{"enabled": false, "reason": "global restored"}, 200, nil)
	assertEmergencyDenied(t, firstPath, testAPIToken, "tenant")
	call(t, base, "POST", "/admin/tenants/integration/resume", adminToken, map[string]string{"reason": "tenant restored"}, 200, nil)
	fresh := env.submit(t, base, peer.Key, second, "peer-after-clear", "default", "fresh", 202).Request
	canceler := &worker.Canceler{Store: reopened, Logger: env.logger, Batch: 1}
	for range 2 {
		if err := canceler.Once(env.ctx); err != nil {
			t.Fatal(err)
		}
	}
	for id, want := range map[uuid.UUID]string{raced.ID: "failed", peerQueued.ID: "failed", fresh.ID: "queued"} {
		current, err := env.db.GetRequestByID(env.ctx, id)
		if err != nil || current.Status != want {
			t.Fatalf("request %s status %q, want %q: %v", id, current.Status, want, err)
		}
	}
	for _, expected := range []string{`"audit_event":"global.suspend"`, `"audit_event":"global.resume"`, `"audit_event":"tenant.resume"`,
		`"reason":"global drill"`, `"actor":"admin-token:`, `"affected_requests":2`} {
		if !bytes.Contains(logs.Bytes(), []byte(expected)) {
			t.Fatalf("audit missing %q in %s", expected, logs.String())
		}
	}
}

func TestEmergencyDedicatedGraceAndRecovery(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "emergency-hard-stop")
	env.actorStub.setRequestBehavior("emergency-uncooperative", stubRequestBehavior{
		status: "placed", state: "running", ignoreCancel: true,
	})
	admitted := admitEmergencyRun(t, env, agent, "emergency-uncooperative")
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	uncertain := env.createRequest(t, agent, "emergency-dispatch-race", "uncertain")
	uncertainActor := env.aggregateRecord(t, agent.Agent.ID, "uncertain")
	if started, err := env.db.BeginEmergencyAwareDispatch(env.ctx, uncertain, true); err != nil || !started {
		t.Fatalf("start dedicated submission = %t, err = %v", started, err)
	}
	p := "/admin/v1/tenants/integration/"
	var result store.EmergencySwitch
	call(t, env.server.URL, "POST", p+"suspend", adminToken, map[string]string{"reason": "hard-stop drill"}, 200, &result)
	canceler := &worker.Canceler{Store: env.db, Resolver: env.resolver, Resumer: env.provisioner, Logger: env.logger}
	if err := canceler.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	current, err := env.db.GetRequestByID(env.ctx, admitted.ID)
	if err != nil || current.Status != "admitted" || current.CancelAcceptedAt == nil {
		t.Fatalf("after cooperative cancel = %+v, err = %v", current, err)
	}
	queued, err := env.db.GetRequestByID(env.ctx, uncertain.ID)
	if err != nil || queued.Status != "failed" || queued.ActorSubmissionID != nil {
		t.Fatalf("unconfirmed submit after queued cancellation = %+v, err = %v", queued, err)
	}
	stops := &provision.EmergencyStops{Store: env.db, Provisioner: env.provisioner, Grace: time.Second, Batch: 1}
	if err := stops.Once(env.ctx); err != nil || env.ate.deleteCount() != 0 {
		t.Fatalf("before grace, delete calls = %d, err = %v", env.ate.deleteCount(), err)
	}
	eventually(t, 5*time.Second, func() bool {
		if err := stops.Once(env.ctx); err != nil {
			t.Fatal(err)
		}
		current, err = env.db.GetRequestByID(env.ctx, admitted.ID)
		return err == nil && current.Status == "failed" && env.ate.deleteCount() == 2
	})
	elapsed := current.UpdatedAt.Sub(*result.SuspendedAt)
	if elapsed < stops.Grace || current.LastError == nil || *current.LastError != "dedicated Actor stopped by emergency switch" {
		t.Fatalf("hard stop elapsed %s, delete calls %d, request %+v", elapsed, env.ate.deleteCount(), current)
	}
	for _, name := range []string{old.DesiredActorName, uncertainActor.DesiredActorName} {
		if _, _, exists := env.ate.actorState(name); exists {
			t.Fatalf("old dedicated Actor %s survived deletion", name)
		}
	}
	t.Logf("integration test (dedicated DeleteActor stub, grace %s): suspend to last terminal = %s", stops.Grace, elapsed)
	call(t, env.server.URL, "POST", p+"resume", adminToken, map[string]string{"reason": "hard-stop drill complete"}, 200, nil)
	env.createRequest(t, agent, "emergency-new-generation", "emergency")
	fresh := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if fresh.ActiveBindingID == nil || *fresh.ActiveBindingID == *old.ActiveBindingID || fresh.Generation <= old.Generation {
		t.Fatal("resume reused the stopped Actor generation")
	}
}

func admitEmergencyRun(t *testing.T, env *phase2Env, agent domain.RegisteredAgent, key string) domain.Request {
	t.Helper()
	created := env.createRequest(t, agent, key, "emergency")
	request, err := env.db.GetRequestByID(env.ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := env.resolver.Resolve(env.ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	submission, err := runtime.Submit(env.ctx, request.RequestID, request.Prompt, request.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.db.MarkAdmitted(env.ctx, request.ID, submission.SubmissionID); err != nil {
		t.Fatal(err)
	}
	return request
}

func assertEmergencyDenied(t *testing.T, url, token, scope string) {
	t.Helper()
	r := multitenantDo(t, "POST", url, map[string]string{"Authorization": "Bearer " + token}, map[string]string{"prompt": "rejected"})
	var problem map[string]string
	if err := json.Unmarshal(r.body, &problem); r.status != http.StatusServiceUnavailable || err != nil ||
		problem["scope"] != scope || problem["error"] != "request admission is suspended" {
		t.Fatalf("deny = %d %s, want scope %s", r.status, r.body, scope)
	}
}

func waitForBlockedEmergencySQL(t *testing.T, ctx context.Context, query string) {
	t.Helper()
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	eventually(t, 5*time.Second, func() bool {
		var found bool
		err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE $1)`, "%"+query+"%").Scan(&found)
		return err == nil && found
	})
}

func readEmergencyResult[T any](t *testing.T, ctx context.Context, responses <-chan multitenantResponse, status int) T {
	t.Helper()
	var result T
	select {
	case r := <-responses:
		if err := json.Unmarshal(r.body, &result); r.status != status || err != nil {
			t.Fatalf("response = %d %s, want %d: %v", r.status, r.body, status, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return result
}
