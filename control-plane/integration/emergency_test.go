//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestEmergencySwitchAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	server := httptest.NewServer(api.API{Store: db, AdminToken: adminToken, AuditEventsEnabled: true}.Router())
	defer server.Close()
	const tenantPath = "/admin/v1/tenants/integration/"
	const globalPath = "/admin/v1/kill-switch"
	call(t, server.URL, "POST", globalPath, adminToken, map[string]any{"enabled": true, "reason": "INC-201"}, 200, nil)
	call(t, server.URL, "POST", globalPath, adminToken, map[string]any{"enabled": false, "reason": "INC-202"}, 200, nil)
	call(t, server.URL, "POST", tenantPath+"suspend", adminToken, map[string]string{"reason": "\u0002INC-301"}, 200, nil)
	call(t, server.URL, "POST", tenantPath+"suspend", adminToken, map[string]string{"reason": "Bearer example-private-token"}, 200, nil)
	call(t, server.URL, "POST", "/admin/v1/tenants/missing/suspend", adminToken, map[string]string{"reason": "INC-302"}, 404, nil)

	if _, err := conn.Exec(ctx, `ALTER TABLE vela.audit_outbox ADD CONSTRAINT reject_resume_success
		CHECK (event <> 'tenant.resume' OR result <> 'success')`); err != nil {
		t.Fatal(err)
	}
	call(t, server.URL, "POST", tenantPath+"resume", adminToken, map[string]string{"reason": "INC-303"}, 503, nil)
	var suspended bool
	if err := conn.QueryRow(ctx, `SELECT suspended_at IS NOT NULL FROM vela.tenants WHERE id = 'integration'`).Scan(&suspended); err != nil || !suspended {
		t.Fatalf("tenant suspension after outbox rejection = %t, err = %v", suspended, err)
	}
	if _, err := conn.Exec(ctx, `ALTER TABLE vela.audit_outbox DROP CONSTRAINT reject_resume_success`); err != nil {
		t.Fatal(err)
	}
	call(t, server.URL, "POST", tenantPath+"resume", adminToken, map[string]string{"reason": "INC-304"}, 200, nil)

	var platform, safeReason, redacted int
	if err := conn.QueryRow(ctx, `SELECT count(*) FILTER (WHERE tenant_id IS NULL AND event IN ('global.suspend', 'global.resume')),
		count(*) FILTER (WHERE event = 'tenant.suspend' AND attrs->>'reason' = 'INC-301'),
		count(*) FILTER (WHERE event = 'tenant.suspend' AND attrs->>'reason' = '[REDACTED]')
		FROM vela.audit_outbox`).Scan(&platform, &safeReason, &redacted); err != nil || platform != 2 || safeReason != 1 || redacted != 1 {
		t.Fatalf("platform=%d safe reason=%d redacted=%d err=%v", platform, safeReason, redacted, err)
	}
	if n, err := db.AppendPendingAuditEvents(ctx, 20); err != nil || n != 6 {
		t.Fatalf("appended %d emergency audit events, err = %v", n, err)
	}
	items := readEmergencyAuditItems(t, server.URL)
	if len(items) != 4 || items[0].Event != "tenant.resume" || items[0].Result != "success" ||
		items[1].Event != "tenant.resume" || items[1].Result != "failure" ||
		items[2].Attrs["changed"] != false || items[3].Attrs["changed"] != true {
		t.Fatalf("unexpected tenant switch audit projection: %+v", items)
	}
}

type emergencyAuditItem struct {
	Event      string
	Result     string
	Actor      string
	OccurredAt time.Time
	Attrs      map[string]any
}

func readEmergencyAuditItems(t *testing.T, baseURL string) []emergencyAuditItem {
	t.Helper()
	var page struct{ Items []emergencyAuditItem }
	call(t, baseURL, "GET", "/v1/audit-events", testAPIToken, nil, 200, &page)
	for _, item := range page.Items {
		if item.OccurredAt.IsZero() || (item.Actor != "admin" && item.Actor != "system") {
			t.Fatalf("invalid audit metadata: %+v", item)
		}
		for key := range item.Attrs {
			switch key {
			case "agentId", "aggregateId", "action", "affectedRequests", "changed":
			default:
				t.Fatalf("private audit attribute %q in %+v", key, item)
			}
		}
	}
	return page.Items
}

func assertEmergencyAggregateAudit(t *testing.T, env *phase2Env, want map[string]int) {
	t.Helper()
	if _, err := env.db.AppendPendingAuditEvents(env.ctx, 20); err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int)
	for _, item := range readEmergencyAuditItems(t, env.server.URL) {
		if item.Event == "aggregate.emergency_stop" || item.Event == "aggregate.reset" {
			action, _ := item.Attrs["action"].(string)
			got[action+"/"+item.Result+"/"+item.Actor]++
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("aggregate audit events = %v, want %v", got, want)
	}
}

func TestEmergencyStopAuditDeduplicatesSettlement(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	agent := env.registerDedicated(t, "emergency-dedup")
	admitEmergencyRun(t, env, agent, "emergency-dedup")
	if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", true, "INC-305", "test-admin"); err != nil {
		t.Fatal(err)
	}
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	claim, err := env.db.ClaimEmergencyStop(env.ctx, old, 0, time.Minute)
	if err != nil || claim == nil {
		t.Fatalf("emergency claim = %+v, err = %v", claim, err)
	}
	for range 2 {
		reached, err := env.db.RecordEmergencyStopFailure(env.ctx, *claim, "delete failed", 2, time.Hour)
		if err != nil || reached {
			t.Fatalf("settlement reached the second-attempt threshold = %t, err = %v", reached, err)
		}
	}
	assertEmergencyAggregateAudit(t, env, map[string]int{"stop/failure/system": 1})
}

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

type blockingEmergencyDelete struct {
	*fakeDedicatedAte
	started  chan string
	release  chan struct{}
	returned chan struct{}
}

func (a blockingEmergencyDelete) DeleteActorWithUID(ctx context.Context, atespace, name, uid string) error {
	defer close(a.returned)
	a.started <- uid
	select {
	case <-a.release:
		return a.fakeDedicatedAte.DeleteActorWithUID(ctx, atespace, name, uid)
	case <-ctx.Done():
		return ctx.Err()
	}
}

type gatedEmergencyDelete struct {
	*fakeDedicatedAte
	blockUID string
	started  chan string
	release  chan struct{}
	returned chan struct{}
	once     sync.Once
}

func (a *gatedEmergencyDelete) DeleteActorWithUID(ctx context.Context, atespace, name, uid string) error {
	if uid != a.blockUID {
		return a.fakeDedicatedAte.DeleteActorWithUID(ctx, atespace, name, uid)
	}
	first := false
	a.once.Do(func() {
		first = true
		a.started <- uid
	})
	if first {
		defer close(a.returned)
	}
	select {
	case <-a.release:
		return a.fakeDedicatedAte.DeleteActorWithUID(ctx, atespace, name, uid)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestEmergencyDeleteDoesNotBlockTogglesOrAdmission(t *testing.T) {
	env := newMultitenantEnv(t, 0)
	ate := blockingEmergencyDelete{env.ate, make(chan string, 1), make(chan struct{}), make(chan struct{})}
	env.provisioner.Ate = ate
	base := env.server.URL
	peer := env.tenantWithKey(t, base, "emergency-peer")
	other := register(t, base, peer.TenantID, "other-tenant")
	agent := registerAgentWithPolicy(t, base, "integration", "emergency-blocking-delete", "dedicated")
	created := env.submit(t, base, testAPIToken, agent, "in-flight", "emergency", "test", 202).Request
	request, err := env.db.GetRequestByID(env.ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := env.db.GetBinding(env.ctx, request.BindingID)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.db.MarkAdmitted(env.ctx, request.ID, 1); err != nil {
		t.Fatal(err)
	}
	tenantPath := "/admin/v1/tenants/integration/"
	globalPath := "/admin/v1/kill-switch"
	call(t, base, "POST", tenantPath+"suspend", adminToken, map[string]string{"reason": "drill"}, 200, nil)
	stops := &provision.EmergencyStops{Store: env.db, Provisioner: env.provisioner, Batch: 1}
	ctx, cancel := context.WithTimeout(env.ctx, 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stops.Once(ctx) }()
	select {
	case uid := <-ate.started:
		if uid != binding.ActorUID {
			t.Fatalf("delete UID = %q, want %q", uid, binding.ActorUID)
		}
	case <-ctx.Done():
		t.Fatal("delete RPC did not start")
	}
	call(t, base, "POST", globalPath, adminToken, map[string]any{"enabled": true, "reason": "drill"}, 200, nil)
	call(t, base, "POST", globalPath, adminToken, map[string]any{"enabled": false, "reason": "clear drill"}, 200, nil)
	cleared := make(chan error, 1)
	go func() {
		_, err := env.db.SetEmergencySwitch(ctx, "", false, "repeat clear", "test")
		cleared <- err
	}()
	env.submit(t, base, peer.Key, other, "unrelated", "default", "test", 202)
	if err := <-cleared; err != nil {
		t.Fatal(err)
	}
	call(t, base, "POST", tenantPath+"resume", adminToken, map[string]string{"reason": "clear drill"}, 200, nil)
	env.submit(t, base, testAPIToken, agent, "unfenced-aggregate", "other", "test", 202)
	env.submit(t, base, testAPIToken, agent, "fenced-aggregate", "emergency", "test", 503)
	if _, _, err := env.db.CreateRequestWithBinding(env.ctx, "integration", agent.Agent.ID,
		binding.ID, "pre-resolved-binding", "emergency", "test"); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("admission on pre-resolved fenced binding = %v", err)
	}
	select {
	case <-ate.returned:
		t.Fatal("toggle or admission waited for the blocked delete RPC")
	default:
	}
	close(ate.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	current, err := env.db.GetRequestByID(env.ctx, request.ID)
	if err != nil || current.Status != "failed" {
		t.Fatalf("claimed request after both switches cleared: status=%q err=%v", current.Status, err)
	}
}

func TestEmergencyOrphanCleanupDoesNotBlockNewStop(t *testing.T) {
	env := newPhase2Env(t, 0)
	_, _, oldBinding, _ := forceResetExpiredEmergency(t, env, "emergency-orphan-blocked")
	gate := &gatedEmergencyDelete{
		fakeDedicatedAte: env.ate,
		blockUID:         oldBinding.ActorUID,
		started:          make(chan string, 1),
		release:          make(chan struct{}),
		returned:         make(chan struct{}),
	}
	defer close(gate.release)
	env.provisioner.Ate = gate
	env.provisioner.OperationTimeout = time.Minute

	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	stops := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Grace: 0, Interval: 10 * time.Millisecond,
		Batch: 1, MaxFailures: 1, FailureTimeout: time.Hour,
		OrphanRetryBase: 10 * time.Millisecond, OrphanRetryMax: 20 * time.Millisecond,
	}
	orphansDone := make(chan error, 1)
	stopsDone := make(chan error, 1)
	go func() { orphansDone <- stops.RunOrphans(ctx) }()
	go func() { stopsDone <- stops.Run(ctx) }()

	select {
	case uid := <-gate.started:
		if uid != oldBinding.ActorUID {
			t.Fatalf("orphan delete UID = %q, want %q", uid, oldBinding.ActorUID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("orphan delete RPC did not start")
	}

	agent := env.registerDedicated(t, "emergency-after-blocked-orphan")
	request := admitEmergencyRun(t, env, agent, "emergency-after-blocked-orphan-request")
	target := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	targetBinding, err := env.db.GetBinding(env.ctx, *target.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "blocked orphan drill"}, 200, nil)

	eventually(t, 5*time.Second, func() bool {
		current, err := env.db.GetAggregateBinding(env.ctx, "integration", agent.Agent.ID, "emergency")
		request, requestErr := env.db.GetRequestByID(env.ctx, request.ID)
		return err == nil && requestErr == nil && current.State == "retired" && request.Status == "failed"
	})
	select {
	case <-gate.returned:
		t.Fatal("new emergency stop completed only after the blocked orphan RPC returned")
	default:
	}
	if _, _, found := env.ate.actorState(targetBinding.ActorName); found {
		t.Fatalf("new emergency stop left Actor %s running", targetBinding.ActorName)
	}

	cancel()
	for _, worker := range []struct {
		name string
		done <-chan error
	}{
		{name: "emergency-stops", done: stopsDone},
		{name: "emergency-orphans", done: orphansDone},
	} {
		select {
		case err := <-worker.done:
			if err != nil {
				t.Fatalf("%s worker returned %v", worker.name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s worker did not stop after cancellation", worker.name)
		}
	}
	select {
	case <-gate.returned:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked orphan RPC did not stop after cancellation")
	}
	if uid, _, found := env.ate.actorState(oldBinding.ActorName); !found || uid != oldBinding.ActorUID {
		t.Fatalf("blocked orphan cleanup unexpectedly removed old Actor %s", oldBinding.ActorName)
	}
}

type emergencyDuringSuspend struct {
	provision.AteAPI
	after func()
}

func (e emergencyDuringSuspend) SuspendActor(ctx context.Context, space, name string) (ateapi.Actor, error) {
	suspended, err := e.AteAPI.SuspendActor(ctx, space, name)
	if err == nil {
		e.after()
	}
	return suspended, err
}

func TestEmergencyStopPreemptsEgressAndPreservesItsOwnLiveLease(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "emergency-egress")
	request, binding := dispatchClaimRequest(t, env, agent, "emergency-egress")
	if started, err := env.db.BeginEmergencyAwareDispatch(env.ctx, request, true); err != nil || !started {
		t.Fatalf("record possible Submit: %t, %v", started, err)
	}
	var oldLease store.ConfigSwitchLease
	env.provisioner.Ate = emergencyDuringSuspend{AteAPI: env.ate, after: func() {
		record := env.aggregateRecord(t, request.AgentID, request.AggregateID)
		if record.State != "config_switching" || record.LeaseOwner == nil {
			t.Fatalf("missing egress fence: %+v", record)
		}
		oldLease = store.ConfigSwitchLease{BindingID: binding.ID, Owner: *record.LeaseOwner, Epoch: 1}
		if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", true, "drill", "test"); err != nil {
			t.Fatal(err)
		}
		candidates, err := env.db.ListEmergencyStops(env.ctx, uuid.Nil, 0, 10)
		if err != nil || len(candidates) != 1 {
			t.Fatalf("candidate under live ordinary lease: %+v, %v", candidates, err)
		}
		claim, err := env.db.ClaimEmergencyStop(env.ctx, candidates[0], 0, time.Minute)
		if err != nil || claim == nil || claim.FenceEpoch != oldLease.Epoch+1 || claim.Owner == oldLease.Owner {
			t.Fatalf("preempt ordinary egress lease: %+v, %v", claim, err)
		}
		if claim, err := env.db.ClaimEmergencyStop(env.ctx, record, 0, time.Minute); err != nil || claim != nil {
			t.Fatalf("preempt live emergency lease: %+v, %v", claim, err)
		}
		if candidates, err := env.db.ListEmergencyStops(env.ctx, uuid.Nil, 0, 10); err != nil || len(candidates) != 0 {
			t.Fatalf("scan returned live emergency lease: %+v, %v", candidates, err)
		}
	}}
	env.profiles["substrate"] = withPhase2Egress(env.profiles["substrate"], "emergency.example.com")
	_, beforeResume, _ := env.ate.counts()
	if updated, err := env.maintainer(0).ReconcileEgress(env.ctx, 10); err != nil || updated != 0 {
		t.Fatalf("preempted egress: %d, %v", updated, err)
	}
	if _, updates := env.ate.phase2Counts(); updates != 0 {
		t.Fatalf("preempted worker updated egress %d times", updates)
	}
	if _, resumes, _ := env.ate.counts(); resumes != beforeResume {
		t.Fatal("preempted worker resumed Actor")
	}
	if err := env.db.FinishEgressSwitch(env.ctx, oldLease, "active", nil); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("preempted egress write: %v", err)
	}
}

func TestEmergencyStopScansAndPreemptsAllOrdinaryLeaseStates(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "emergency-ordinary-lease")
	request, binding := dispatchClaimRequest(t, env, agent, "emergency-ordinary-lease")
	if started, err := env.db.BeginEmergencyAwareDispatch(env.ctx, request, true); err != nil || !started {
		t.Fatalf("record possible Submit: %t, %v", started, err)
	}
	if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", true, "drill", "test"); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"active", "suspended", "suspending", "provisioning", "deleting", "config_switching"} {
		t.Run(state, func(t *testing.T) {
			env.exec(t, `UPDATE vela.aggregate_bindings SET state = $2, lease_owner = 'ordinary',
				lease_expires_at = clock_timestamp() + interval '1 minute', config_fence_epoch = 10,
				switch_kind = CASE WHEN $2 = 'config_switching' THEN 'recover' END,
				switch_phase = CASE WHEN $2 = 'config_switching' THEN 'recovering' END WHERE active_binding_id = $1`, binding.ID, state)
			candidates, err := env.db.ListEmergencyStops(env.ctx, uuid.Nil, 0, 10)
			if err != nil || len(candidates) != 1 {
				t.Fatalf("scan live %s lease: %+v, %v", state, candidates, err)
			}
			claim, err := env.db.ClaimEmergencyStop(env.ctx, candidates[0], 0, time.Minute)
			if err != nil || claim == nil || claim.Owner == "ordinary" || claim.FenceEpoch != 11 {
				t.Fatalf("preempt %s lease: %+v, %v", state, claim, err)
			}
		})
	}
}

func TestEmergencyStopSkipsUnpinnedProvisioning(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "emergency-unpinned")
	request, _ := dispatchClaimRequest(t, env, agent, "emergency-unpinned")
	if started, err := env.db.BeginEmergencyAwareDispatch(env.ctx, request, true); err != nil || !started {
		t.Fatalf("record possible Submit: %t, %v", started, err)
	}
	prior := env.aggregateRecord(t, request.AgentID, request.AggregateID)
	env.exec(t, `UPDATE vela.aggregate_bindings SET active_binding_id = NULL, state = 'provisioning',
		lease_owner = 'first-provision', lease_expires_at = clock_timestamp() + interval '1 minute'
		WHERE active_binding_id = $1`, prior.ActiveBindingID)
	if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", true, "drill", "test"); err != nil {
		t.Fatal(err)
	}
	if candidates, err := env.db.ListEmergencyStops(env.ctx, uuid.Nil, 0, 10); err != nil || len(candidates) != 0 {
		t.Fatalf("scan returned unpinned provisioning: %+v, %v", candidates, err)
	}
	if claim, err := env.db.ClaimEmergencyStop(env.ctx, prior, 0, time.Minute); err != nil || claim != nil {
		t.Fatalf("stale candidate claimed unpinned provisioning: %+v, %v", claim, err)
	}
}

func TestEmergencyStopReclaimsExpiredLeaseAfterClear(t *testing.T) {
	for _, replacement := range []string{"", "replacement-uid"} {
		name := "already deleted"
		if replacement != "" {
			name = "UID changed"
		}
		t.Run(name, func(t *testing.T) {
			env := newPhase2Env(t, 0)
			agent := env.registerDedicated(t, "emergency-restart")
			request := admitEmergencyRun(t, env, agent, "emergency-crash")
			old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
			unclaimed := env.createRequest(t, agent, "no-stop-after-clear", "unclaimed")
			if started, err := env.db.BeginEmergencyAwareDispatch(env.ctx, unclaimed, true); err != nil || !started {
				t.Fatalf("start unclaimed submission = %t, err = %v", started, err)
			}
			unclaimedAggregate := env.aggregateRecord(t, agent.Agent.ID, "unclaimed")
			if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", true, "drill", "test"); err != nil {
				t.Fatal(err)
			}
			first, err := env.db.ClaimEmergencyStop(env.ctx, old, 0, time.Minute)
			if err != nil || first == nil {
				t.Fatalf("claim before crash = %+v, err=%v", first, err)
			}
			if _, err := env.db.SetEmergencySwitch(env.ctx, "integration", false, "clear drill", "test"); err != nil {
				t.Fatal(err)
			}
			if claim, err := env.db.ClaimEmergencyStop(env.ctx, unclaimedAggregate, 0, time.Minute); err != nil || claim != nil {
				t.Fatalf("new stop claimed after clear: claim=%+v err=%v", claim, err)
			}
			if claim, err := env.db.ClaimEmergencyStop(env.ctx, old, 0, time.Minute); err != nil || claim != nil {
				t.Fatalf("took a live lease: claim=%+v err=%v", claim, err)
			}
			expire := func() {
				env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp()
					WHERE active_binding_id = $1`, old.ActiveBindingID)
			}
			expire() // Worker lost after committing the fence and before the RPC.
			reopened, err := store.Open(env.ctx, testDatabaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			second, err := reopened.ClaimEmergencyStop(env.ctx, old, 0, time.Minute)
			if err != nil || second == nil || second.Owner == first.Owner || second.Generation != first.Generation || second.Binding != first.Binding {
				t.Fatalf("claim after restart = %+v, first = %+v, err = %v", second, first, err)
			}
			staleGeneration, staleUID, staleEpoch := *second, *second, *second
			staleGeneration.Generation--
			staleUID.Binding.ActorUID = "stale"
			staleEpoch.FenceEpoch--
			for _, stale := range []domain.EmergencyStopClaim{*first, staleGeneration, staleUID, staleEpoch} {
				if completed, _, err := env.db.CompleteEmergencyStop(env.ctx, stale); err != nil || completed {
					t.Fatalf("stale claim completed = %t, err = %v", completed, err)
				}
			}
			binding := second.Binding
			if err := env.ate.DeleteActorWithUID(env.ctx, binding.Atespace, binding.ActorName, binding.ActorUID); err != nil {
				t.Fatal(err)
			}
			if replacement != "" {
				env.ate.setActorUID(binding.ActorName, replacement)
			}
			expire() // Another crash after delete and before settlement.
			stops := &provision.EmergencyStops{Store: reopened, Provisioner: env.provisioner, Batch: 1}
			if err := stops.Once(env.ctx); err != nil {
				t.Fatal(err)
			}
			reset := env.aggregateRecord(t, agent.Agent.ID, "emergency")
			if reset.State != "retired" || reset.Generation != old.Generation+1 || reset.ActiveBindingID != nil ||
				reset.LeaseOwner != nil || env.ate.deleteCount() != 2 {
				t.Fatalf("recovered binding = %+v, delete calls = %d", reset, env.ate.deleteCount())
			}
			if uid, _, found := env.ate.actorState(binding.ActorName); found != (replacement != "") || uid != replacement {
				t.Fatalf("old name after retry = UID %q, found %t; want %q", uid, found, replacement)
			}
			current, err := reopened.GetRequestByID(env.ctx, request.ID)
			if err != nil || current.Status != "failed" {
				t.Fatalf("stop settlement = %q, err = %v", current.Status, err)
			}
			created := env.createRequest(t, agent, "after-recovery", "emergency")
			fresh, err := reopened.GetRequestByID(env.ctx, created.ID)
			if err != nil {
				t.Fatal(err)
			}
			if completed, _, err := reopened.CompleteEmergencyStop(env.ctx, *second); err != nil || completed {
				t.Fatalf("stale completion after fresh provisioning = %t, err = %v", completed, err)
			}
			if claim, err := reopened.ClaimEmergencyStop(env.ctx, old, 0, time.Minute); err != nil || claim != nil {
				t.Fatalf("stale candidate acquired a lease: claim=%+v err=%v", claim, err)
			}
			active := env.aggregateRecord(t, agent.Agent.ID, "emergency")
			if active.State != "active" || active.Generation != reset.Generation || active.ActiveBindingID == nil || *active.ActiveBindingID != fresh.BindingID {
				t.Fatalf("stale attempt changed new binding: %+v", active)
			}
		})
	}
}

func TestEmergencyStopFailureThresholdRetryRecovery(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	var logs bytes.Buffer
	env.provisioner.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	agent := env.registerDedicated(t, "emergency-failure-threshold")
	admitted := admitEmergencyRun(t, env, agent, "emergency-threshold-request")
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	env.ate.setDeleteErr(errors.New("substrate unavailable"))
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "failure drill"}, 200, nil)

	logs.Reset()
	failedBefore := emergencyStopMetric(t, env.server.URL, "failed")
	env.provisioner.OperationTimeout = 20 * time.Millisecond
	stops := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Grace: 0, Interval: time.Millisecond,
		Batch: 10, MaxFailures: 3, FailureTimeout: time.Hour,
	}
	for attempt := 1; attempt <= 3; attempt++ {
		eventually(t, 5*time.Second, func() bool {
			if err := stops.Once(env.ctx); err != nil {
				t.Fatal(err)
			}
			return env.ate.deleteCount() >= attempt
		})
	}
	failedAfter := emergencyStopMetric(t, env.server.URL, "failed")
	if failedAfter-failedBefore != 1 {
		t.Fatalf("failed emergency stop metric delta = %v, want 1", failedAfter-failedBefore)
	}
	if !bytes.Contains(logs.Bytes(), []byte(`"state":"emergency_failed"`)) {
		t.Fatalf("failure threshold audit missing emergency_failed state transition: %s", logs.String())
	}

	record := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if record.State != "emergency_failed" || record.LeaseOwner != nil || record.LeaseExpiresAt != nil ||
		record.Generation != old.Generation || record.ActiveBindingID == nil ||
		*record.ActiveBindingID != *old.ActiveBindingID || record.LastError == nil ||
		!strings.Contains(*record.LastError, "substrate unavailable") || env.ate.deleteCount() != 3 {
		t.Fatalf("failed binding = %+v, delete calls = %d", record, env.ate.deleteCount())
	}
	env.provisioner.OperationTimeout = 5 * time.Second
	submitPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	call(t, env.server.URL, "POST", submitPath, testAPIToken, map[string]string{
		"requestId": "fenced-after-threshold", "prompt": "blocked", "aggregateId": "emergency",
	}, 503, nil)
	aggregatePath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() +
		"/aggregate-bindings/emergency"
	call(t, env.server.URL, "POST", aggregatePath+"/retire", adminToken, nil, 409, nil)
	call(t, env.server.URL, "POST", aggregatePath+"/reset", adminToken, nil, 409, nil)

	env.ate.setDeleteErr(nil)
	logs.Reset()
	successBefore := emergencyStopMetric(t, env.server.URL, "success")
	var recovered emergencyRecoveryResponse
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "retry", "reason": "substrate recovered"}, 200, &recovered)
	if recovered.AggregateBinding.State != "emergency_stopping" ||
		recovered.AggregateBinding.Generation != old.Generation ||
		recovered.AggregateBinding.BindingID == nil ||
		*recovered.AggregateBinding.BindingID != *old.ActiveBindingID ||
		recovered.EmergencyRecovery.Action != "retry" || recovered.EmergencyRecovery.ActorStopped ||
		recovered.EmergencyRecovery.OrphanTracked ||
		recovered.EmergencyRecovery.AffectedRequests != 0 ||
		recovered.EmergencyRecovery.PreviousGeneration != old.Generation ||
		recovered.EmergencyRecovery.Generation != old.Generation {
		t.Fatalf("retry response = %+v", recovered)
	}
	for _, expected := range []string{
		`"audit_event":"aggregate.emergency_stop"`,
		`"audit_result":"success"`,
		`"action":"retry"`,
		`"actor":"admin-token:`,
		`"reason":"substrate recovered"`,
	} {
		if !bytes.Contains(logs.Bytes(), []byte(expected)) {
			t.Fatalf("retry audit missing %s in %s", expected, logs.String())
		}
	}

	if err := stops.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	successAfter := emergencyStopMetric(t, env.server.URL, "success")
	if successAfter-successBefore != 1 {
		t.Fatalf("successful emergency stop metric delta = %v, want 1", successAfter-successBefore)
	}
	settled := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if settled.State != "retired" || settled.Generation != old.Generation+1 ||
		settled.ActiveBindingID != nil || settled.LeaseOwner != nil || env.ate.deleteCount() != 4 {
		t.Fatalf("retry-settled binding = %+v, delete calls = %d", settled, env.ate.deleteCount())
	}
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 0 {
		t.Fatalf("normal emergency stop orphan gauge = %v, want 0", got)
	}
	current, err := env.db.GetRequestByID(env.ctx, admitted.ID)
	if err != nil || current.Status != "failed" {
		t.Fatalf("retry-settled request = %+v, err = %v", current, err)
	}

	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/resume",
		adminToken, map[string]string{"reason": "failure drill complete"}, 200, nil)
	env.createRequest(t, agent, "emergency-after-retry", "emergency")
	fresh := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if fresh.State != "active" || fresh.Generation != old.Generation+1 ||
		fresh.ActiveBindingID == nil || *fresh.ActiveBindingID == *old.ActiveBindingID ||
		fresh.DesiredActorName == old.DesiredActorName {
		t.Fatalf("fresh binding after retry = %+v", fresh)
	}
	assertEmergencyAggregateAudit(t, env, map[string]int{"stop/failure/system": 3, "retry/success/admin": 1, "stop/success/system": 1})
}

func TestEmergencyStopFailureTimeoutTransitionsToRecoverableState(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "emergency-failure-timeout")
	admitEmergencyRun(t, env, agent, "emergency-timeout-request")
	env.ate.setDeleteErr(errors.New("substrate unavailable"))
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "timeout drill"}, 200, nil)

	failedBefore := emergencyStopMetric(t, env.server.URL, "failed")
	env.provisioner.OperationTimeout = 20 * time.Millisecond
	stops := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Grace: 0, Interval: time.Millisecond,
		Batch: 10, MaxFailures: 10, FailureTimeout: 40 * time.Millisecond,
	}
	if err := stops.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	first := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if first.State != "emergency_stopping" || env.ate.deleteCount() != 1 {
		t.Fatalf("first failure = %+v, delete calls = %d", first, env.ate.deleteCount())
	}
	time.Sleep(60 * time.Millisecond)
	eventually(t, 5*time.Second, func() bool {
		if err := stops.Once(env.ctx); err != nil {
			t.Fatal(err)
		}
		return env.ate.deleteCount() >= 2
	})
	failedAfter := emergencyStopMetric(t, env.server.URL, "failed")
	if failedAfter-failedBefore != 1 {
		t.Fatalf("failed emergency stop metric delta = %v, want 1", failedAfter-failedBefore)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if record.State != "emergency_failed" || env.ate.deleteCount() != 2 {
		t.Fatalf("timeout binding = %+v, delete calls = %d", record, env.ate.deleteCount())
	}
}

func TestEmergencyForceResetRecoversAdmissionAndAudits(t *testing.T) {
	env := newPhase2Env(t, 0)
	var logs bytes.Buffer
	env.provisioner.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	agent := env.registerDedicated(t, "emergency-force-reset")
	admitted := admitEmergencyRun(t, env, agent, "emergency-force-admitted")
	queued := env.createRequest(t, agent, "emergency-force-queued", "emergency")
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	oldBinding, err := env.db.GetBinding(env.ctx, *old.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	env.ate.setDeleteErr(errors.New("substrate unavailable"))
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "force reset drill"}, 200, nil)
	stops := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Grace: 0, Interval: time.Millisecond,
		Batch: 10, MaxFailures: 1, FailureTimeout: time.Hour,
	}
	if err := stops.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "emergency"); record.State != "emergency_failed" {
		t.Fatalf("binding before force reset = %+v", record)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/resume",
		adminToken, map[string]string{"reason": "force reset drill"}, 200, nil)
	submitPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	call(t, env.server.URL, "POST", submitPath, testAPIToken, map[string]string{
		"requestId": "blocked-before-force-reset", "prompt": "blocked", "aggregateId": "emergency",
	}, 503, nil)

	logs.Reset()
	resetSuccessBefore := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="success"}`)
	aggregatePath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() +
		"/aggregate-bindings/emergency"
	var recovered emergencyRecoveryResponse
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "force_reset", "reason": "force recover"}, 200, &recovered)
	if recovered.AggregateBinding.State != "retired" ||
		recovered.AggregateBinding.Generation != old.Generation+1 ||
		recovered.AggregateBinding.BindingID != nil ||
		recovered.AggregateBinding.ActorName == old.DesiredActorName ||
		recovered.EmergencyRecovery.Action != "force_reset" ||
		recovered.EmergencyRecovery.ActorStopped ||
		!recovered.EmergencyRecovery.OrphanTracked ||
		recovered.EmergencyRecovery.AffectedRequests != 2 ||
		recovered.EmergencyRecovery.PreviousGeneration != old.Generation ||
		recovered.EmergencyRecovery.Generation != old.Generation+1 {
		t.Fatalf("force reset response = %+v", recovered)
	}
	if got := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="success"}`); got != resetSuccessBefore+1 {
		t.Fatalf("force reset success metric = %v, want %v", got, resetSuccessBefore+1)
	}
	for _, expected := range []string{
		`"audit_event":"aggregate.reset"`,
		`"audit_result":"success"`,
		`"forced":true`,
		`"actor_stopped":false`,
		`"orphan_tracked":true`,
		`"actor":"admin-token:`,
		`"reason":"force recover"`,
		`"affected_requests":2`,
		`"previous_actor_name":"` + oldBinding.ActorName + `"`,
		`"actor_uid":"` + oldBinding.ActorUID + `"`,
		`"cluster_id":"` + oldBinding.ClusterID + `"`,
		`"atespace":"` + oldBinding.Atespace + `"`,
	} {
		if !bytes.Contains(logs.Bytes(), []byte(expected)) {
			t.Fatalf("force reset audit missing %s in %s", expected, logs.String())
		}
	}
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 1 {
		t.Fatalf("force reset orphan count = %d, err = %v", count, err)
	}
	if uid, _, found := env.ate.actorState(oldBinding.ActorName); !found || uid != oldBinding.ActorUID {
		t.Fatalf("force reset touched old Actor %s: uid=%q found=%t", oldBinding.ActorName, uid, found)
	}
	if env.ate.deleteCount() != 1 {
		t.Fatalf("force reset delete calls = %d, want only the failed emergency attempt", env.ate.deleteCount())
	}
	for _, id := range []uuid.UUID{admitted.ID, queued.ID} {
		current, err := env.db.GetRequestByID(env.ctx, id)
		var failure struct {
			Reason string `json:"reason"`
		}
		if err == nil {
			err = json.Unmarshal(current.Result, &failure)
		}
		if err != nil || current.Status != "failed" || current.LastError == nil ||
			*current.LastError != "aggregate reset" || failure.Reason != "aggregate_reset" {
			t.Fatalf("force-reset request %s = %+v, err = %v", id, current, err)
		}
	}

	env.createRequest(t, agent, "emergency-after-force-reset", "emergency")
	fresh := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	if fresh.State != "active" || fresh.Generation != old.Generation+1 ||
		fresh.ActiveBindingID == nil || *fresh.ActiveBindingID == *old.ActiveBindingID ||
		fresh.DesiredActorName == old.DesiredActorName {
		t.Fatalf("fresh binding after force reset = %+v", fresh)
	}
	if _, _, found := env.ate.actorState(fresh.DesiredActorName); !found {
		t.Fatalf("new generation Actor %s was not provisioned", fresh.DesiredActorName)
	}

	stops.OrphanRetryBase = 5 * time.Millisecond
	stops.OrphanRetryMax = 10 * time.Millisecond
	if err := stops.OnceOrphans(env.ctx); err != nil {
		t.Fatal(err)
	}
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 1 {
		t.Fatalf("orphan count after failed cleanup = %d, err = %v", count, err)
	}
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 1 {
		t.Fatalf("orphan gauge after failed cleanup = %v, want 1", got)
	}
	if _, _, found := env.ate.actorState(oldBinding.ActorName); !found {
		t.Fatal("failed orphan cleanup removed the old Actor")
	}
	env.ate.setDeleteErr(nil)
	eventually(t, 5*time.Second, func() bool {
		if err := stops.OnceOrphans(env.ctx); err != nil {
			t.Fatal(err)
		}
		count, err := env.db.CountEmergencyOrphans(env.ctx)
		return err == nil && count == 0
	})
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 0 {
		t.Fatalf("orphan count after confirmed cleanup = %d, err = %v", count, err)
	}
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 0 {
		t.Fatalf("orphan gauge after confirmed cleanup = %v, want 0", got)
	}
	if _, _, found := env.ate.actorState(oldBinding.ActorName); found {
		t.Fatal("confirmed orphan cleanup left the old Actor running")
	}
	if uid, _, found := env.ate.actorState(fresh.DesiredActorName); !found || uid == "" {
		t.Fatalf("orphan cleanup removed new generation Actor %s", fresh.DesiredActorName)
	}
	for _, expected := range []string{
		`"action":"orphan_cleanup"`,
		`"actor_uid":"` + oldBinding.ActorUID + `"`,
		`"cluster_id":"` + oldBinding.ClusterID + `"`,
		`"atespace":"` + oldBinding.Atespace + `"`,
	} {
		if !bytes.Contains(logs.Bytes(), []byte(expected)) {
			t.Fatalf("orphan cleanup audit missing %s in %s", expected, logs.String())
		}
	}
}

func TestEmergencyForceResetRequiresExpiredLease(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	var logs bytes.Buffer
	env.provisioner.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	agent := env.registerDedicated(t, "emergency-expired-lease")
	admitEmergencyRun(t, env, agent, "emergency-expired-lease-request")
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	oldBinding, err := env.db.GetBinding(env.ctx, *old.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "lease drill"}, 200, nil)
	if claim, err := env.db.ClaimEmergencyStop(env.ctx, old, 0, time.Minute); err != nil || claim == nil {
		t.Fatalf("claim emergency stop = %+v, err = %v", claim, err)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/resume",
		adminToken, map[string]string{"reason": "lease drill"}, 200, nil)

	aggregatePath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() +
		"/aggregate-bindings/emergency"
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "retry", "reason": "not failed yet"}, 409, nil)
	logs.Reset()
	resetFailedBefore := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="failed"}`)
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "force_reset", "reason": "live lease"}, 409, nil)
	if got := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="failed"}`); got != resetFailedBefore+1 {
		t.Fatalf("force reset failed metric = %v, want %v", got, resetFailedBefore+1)
	}
	for _, expected := range []string{
		`"audit_event":"aggregate.reset"`,
		`"audit_result":"failure"`,
		`"forced":true`,
		`"actor_uid":"` + oldBinding.ActorUID + `"`,
		`"cluster_id":"` + oldBinding.ClusterID + `"`,
		`"atespace":"` + oldBinding.Atespace + `"`,
		`"error":"emergency stop lease is still active"`,
	} {
		if !bytes.Contains(logs.Bytes(), []byte(expected)) {
			t.Fatalf("failed force reset audit missing %s in %s", expected, logs.String())
		}
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp()
		WHERE active_binding_id = $1`, old.ActiveBindingID)
	logs.Reset()
	resetSuccessBefore := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="success"}`)
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "force_reset", "reason": "expired lease"}, 200, nil)
	if record := env.aggregateRecord(t, agent.Agent.ID, "emergency"); record.State != "retired" ||
		record.Generation != old.Generation+1 || env.ate.deleteCount() != 0 {
		t.Fatalf("expired-lease force reset = %+v, delete calls = %d", record, env.ate.deleteCount())
	}
	if got := prometheusMetric(t, env.server.URL, `vela_aggregate_reset_total{outcome="success"}`); got != resetSuccessBefore+1 {
		t.Fatalf("expired-lease force reset success metric = %v, want %v", got, resetSuccessBefore+1)
	}
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 1 {
		t.Fatalf("expired-lease force reset orphan count = %d, err = %v", count, err)
	}
	env.createRequest(t, agent, "emergency-after-expired-lease", "emergency")
	assertEmergencyAggregateAudit(t, env, map[string]int{"retry/failure/admin": 1, "force_reset/failure/admin": 1, "force_reset/success/admin": 1})
}

func TestEmergencyForceResetOrphanSurvivesWorkerRestart(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	var logs bytes.Buffer
	env.provisioner.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	_, _, oldBinding, recovered := forceResetExpiredEmergency(t, env, "emergency-orphan-restart")
	if recovered.EmergencyRecovery.ActorStopped || !recovered.EmergencyRecovery.OrphanTracked {
		t.Fatalf("force reset response = %+v", recovered)
	}

	env.ate.setDeleteErr(errors.New("substrate unavailable"))
	worker := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Batch: 1,
		OrphanRetryBase: 10 * time.Millisecond, OrphanRetryMax: 20 * time.Millisecond,
	}
	if err := worker.OnceOrphans(env.ctx); err != nil {
		t.Fatal(err)
	}
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 1 {
		t.Fatalf("orphan count after first failure = %d, err = %v", count, err)
	}
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 1 {
		t.Fatalf("orphan gauge after first failure = %v, want 1", got)
	}
	if !bytes.Contains(logs.Bytes(), []byte(`"action":"orphan_cleanup"`)) ||
		!bytes.Contains(logs.Bytes(), []byte(`"audit_result":"failure"`)) {
		t.Fatalf("orphan failure audit missing: %s", logs.String())
	}

	reopened, err := store.Open(env.ctx, testDatabaseURL, store.WithBusinessAudit(true))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted := &provision.EmergencyStops{
		Store: reopened, Provisioner: env.provisioner, Batch: 1,
		OrphanRetryBase: 10 * time.Millisecond, OrphanRetryMax: 20 * time.Millisecond,
	}
	eventually(t, 5*time.Second, func() bool {
		if err := restarted.OnceOrphans(env.ctx); err != nil {
			t.Fatal(err)
		}
		return env.ate.deleteCount() >= 2
	})
	if count, err := reopened.CountEmergencyOrphans(env.ctx); err != nil || count != 1 {
		t.Fatalf("orphan count after restarted failure = %d, err = %v", count, err)
	}

	env.ate.setDeleteErr(nil)
	eventually(t, 5*time.Second, func() bool {
		if err := restarted.OnceOrphans(env.ctx); err != nil {
			t.Fatal(err)
		}
		count, err := reopened.CountEmergencyOrphans(env.ctx)
		return err == nil && count == 0
	})
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 0 {
		t.Fatalf("orphan gauge after restart cleanup = %v, want 0", got)
	}
	if _, _, found := env.ate.actorState(oldBinding.ActorName); found {
		t.Fatalf("restarted worker left orphan Actor %s running", oldBinding.ActorName)
	}
	if !bytes.Contains(logs.Bytes(), []byte(`"audit_result":"success"`)) {
		t.Fatalf("orphan success audit missing: %s", logs.String())
	}
	assertEmergencyAggregateAudit(t, env, map[string]int{"force_reset/success/admin": 1, "orphan_cleanup/failure/system": 2, "orphan_cleanup/success/system": 1})
}

func TestEmergencyForceResetPreservesSameNameReplacementUID(t *testing.T) {
	env := newPhase2Env(t, 0)
	_, _, oldBinding, _ := forceResetExpiredEmergency(t, env, "emergency-replacement-uid")
	const replacementUID = "replacement-uid"
	env.ate.setActorUID(oldBinding.ActorName, replacementUID)

	stops := &provision.EmergencyStops{
		Store: env.db, Provisioner: env.provisioner, Batch: 1,
		OrphanRetryBase: time.Millisecond, OrphanRetryMax: 5 * time.Millisecond,
	}
	if err := stops.OnceOrphans(env.ctx); err != nil {
		t.Fatal(err)
	}
	if count, err := env.db.CountEmergencyOrphans(env.ctx); err != nil || count != 0 {
		t.Fatalf("orphan count after replacement UID = %d, err = %v", count, err)
	}
	uid, _, found := env.ate.actorState(oldBinding.ActorName)
	if !found || uid != replacementUID {
		t.Fatalf("replacement Actor = uid %q, found %t; want %q", uid, found, replacementUID)
	}
	if got := prometheusMetric(t, env.server.URL, "vela_emergency_orphan_actors "); got != 0 {
		t.Fatalf("orphan gauge after replacement UID = %v, want 0", got)
	}
}

func TestEmergencyOrphanLeaseFencing(t *testing.T) {
	env := newPhase2Env(t, 0)
	_, _, oldBinding, _ := forceResetExpiredEmergency(t, env, "emergency-orphan-lease")

	first, err := env.db.ClaimDueEmergencyOrphans(env.ctx, "worker-a", time.Minute, 1)
	if err != nil || len(first) != 1 || first[0].Orphan.BindingID != oldBinding.ID {
		t.Fatalf("first orphan claim = %+v, err = %v", first, err)
	}
	second, err := env.db.ClaimDueEmergencyOrphans(env.ctx, "worker-b", time.Minute, 1)
	if err != nil || len(second) != 0 {
		t.Fatalf("live orphan lease was reclaimed: %+v, err = %v", second, err)
	}
	if completed, err := env.db.CompleteEmergencyOrphan(env.ctx, oldBinding.ID, "worker-b"); err != nil || completed {
		t.Fatalf("wrong owner completed orphan = %t, err = %v", completed, err)
	}
	if rescheduled, err := env.db.RescheduleEmergencyOrphan(env.ctx, oldBinding.ID, "worker-b", time.Second, "wrong owner"); err != nil || rescheduled {
		t.Fatalf("wrong owner rescheduled orphan = %t, err = %v", rescheduled, err)
	}
	env.exec(t, `UPDATE vela.emergency_orphan_actors
		SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, oldBinding.ID)
	second, err = env.db.ClaimDueEmergencyOrphans(env.ctx, "worker-b", time.Minute, 1)
	if err != nil || len(second) != 1 || second[0].Owner != "worker-b" {
		t.Fatalf("expired orphan lease takeover = %+v, err = %v", second, err)
	}
	if completed, err := env.db.CompleteEmergencyOrphan(env.ctx, oldBinding.ID, "worker-a"); err != nil || completed {
		t.Fatalf("stale owner completed orphan = %t, err = %v", completed, err)
	}
	if rescheduled, err := env.db.RescheduleEmergencyOrphan(env.ctx, oldBinding.ID, "worker-a", time.Second, "stale owner"); err != nil || rescheduled {
		t.Fatalf("stale owner rescheduled orphan = %t, err = %v", rescheduled, err)
	}
	if completed, err := env.db.CompleteEmergencyOrphan(env.ctx, oldBinding.ID, "worker-b"); err != nil || !completed {
		t.Fatalf("current owner completed orphan = %t, err = %v", completed, err)
	}
}

func forceResetExpiredEmergency(t *testing.T, env *phase2Env, agentName string) (domain.RegisteredAgent, domain.AggregateBindingRecord, domain.Binding, emergencyRecoveryResponse) {
	t.Helper()
	agent := env.registerDedicated(t, agentName)
	admitEmergencyRun(t, env, agent, agentName+"-request")
	old := env.aggregateRecord(t, agent.Agent.ID, "emergency")
	oldBinding, err := env.db.GetBinding(env.ctx, *old.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/suspend",
		adminToken, map[string]string{"reason": "force reset setup"}, 200, nil)
	if claim, err := env.db.ClaimEmergencyStop(env.ctx, old, 0, time.Minute); err != nil || claim == nil {
		t.Fatalf("claim emergency stop = %+v, err = %v", claim, err)
	}
	call(t, env.server.URL, "POST", "/admin/v1/tenants/integration/resume",
		adminToken, map[string]string{"reason": "force reset setup"}, 200, nil)
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp()
		WHERE active_binding_id = $1`, old.ActiveBindingID)
	aggregatePath := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String() +
		"/aggregate-bindings/emergency"
	var recovered emergencyRecoveryResponse
	call(t, env.server.URL, "POST", aggregatePath+"/emergency-recovery", adminToken,
		map[string]string{"action": "force_reset", "reason": "expired lease"}, 200, &recovered)
	return agent, old, oldBinding, recovered
}

type emergencyRecoveryResponse struct {
	AggregateBinding  domain.AggregateBinding     `json:"aggregateBinding"`
	EmergencyRecovery provision.EmergencyRecovery `json:"emergencyRecovery"`
}

func emergencyStopMetric(t *testing.T, baseURL, outcome string) float64 {
	t.Helper()
	return prometheusMetric(t, baseURL, `vela_emergency_stop_total{outcome="`+outcome+`"}`)
}

func prometheusMetric(t *testing.T, baseURL, prefix string) float64 {
	t.Helper()
	res, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", res.StatusCode)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			t.Fatalf("malformed metric line %q", line)
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			t.Fatalf("parse metric %q: %v", line, err)
		}
		return value
	}
	t.Fatalf("metric %s not found in /metrics", prefix)
	return 0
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
	submission, err := runtime.Submit(env.ctx, actor.SubmitRequest{
		RequestID: request.RequestID, Prompt: request.Prompt, AggregateID: request.AggregateID,
		TenantID: request.TenantID, AgentID: request.AgentID,
	})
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
