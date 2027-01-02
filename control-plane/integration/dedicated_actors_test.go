//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type fakeActorState struct {
	UID    string
	State  string
	Worker string
}

type fakePolicyState struct {
	UID     string
	Version int64
	Rules   []actor.EgressRule
}

type fakeDedicatedAte struct {
	mu                sync.Mutex
	createCalls       int
	egressCalls       int
	resumeCalls       int
	suspendCalls      int
	updateEgressCalls int
	createErr         error
	suspendErr        error
	resumeErr         error
	updateEgressErr   error
	delay             time.Duration
	actors            map[string]fakeActorState
	policies          map[string]fakePolicyState

	getActorCalls int
	getActorErr   error
	deleteCalls   int
	deleteErr     error
	deletedActors []string
	nextCreateUID string
}

func (f *fakeDedicatedAte) ensureMapsLocked() {
	if f.actors == nil {
		f.actors = make(map[string]fakeActorState)
	}
	if f.policies == nil {
		f.policies = make(map[string]fakePolicyState)
	}
}

func (f *fakeDedicatedAte) setCreateErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createErr = err
}

func (f *fakeDedicatedAte) setDelay(delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay = delay
}

func (f *fakeDedicatedAte) setGetActorErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getActorErr = err
}

func (f *fakeDedicatedAte) setDeleteErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteErr = err
}

func (f *fakeDedicatedAte) setSuspendErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendErr = err
}

func (f *fakeDedicatedAte) setNextCreateUID(uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextCreateUID = uid
}

func (f *fakeDedicatedAte) removeActor(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureMapsLocked()
	delete(f.actors, name)
}

func (f *fakeDedicatedAte) setActorUID(name, uid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureMapsLocked()
	entry := f.actors[name]
	entry.UID = uid
	if entry.State == "" {
		entry.State = "ACTOR_STATE_RUNNING"
	}
	f.actors[name] = entry
}

func (f *fakeDedicatedAte) deleteCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.deleteCalls
}

func (f *fakeDedicatedAte) getActorCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getActorCalls
}

func (f *fakeDedicatedAte) counts() (create, egress, resume int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.createCalls, f.egressCalls, f.resumeCalls
}

func (f *fakeDedicatedAte) phase2Counts() (suspend, update int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.suspendCalls, f.updateEgressCalls
}

func (f *fakeDedicatedAte) actorState(name string) (uid, state string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry, exists := f.actors[name]
	return entry.UID, entry.State, exists
}

func (f *fakeDedicatedAte) forceActorState(name, state string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureMapsLocked()
	entry := f.actors[name]
	if entry.UID == "" {
		entry.UID = "uid-" + name
	}
	if entry.Worker == "" {
		entry.Worker = "worker-" + name
	}
	entry.State = state
	f.actors[name] = entry
}

func (f *fakeDedicatedAte) setActorWorker(name, worker string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureMapsLocked()
	entry := f.actors[name]
	if entry.UID == "" {
		entry.UID = "uid-" + name
	}
	if entry.State == "" {
		entry.State = "ACTOR_STATE_RUNNING"
	}
	entry.Worker = worker
	f.actors[name] = entry
}

func (f *fakeDedicatedAte) policyRules(name string) []actor.EgressRule {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]actor.EgressRule(nil), f.policies[name].Rules...)
}

func (f *fakeDedicatedAte) GetActor(_ context.Context, atespace, name string) (ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getActorCalls++
	if f.getActorErr != nil {
		return ateapi.Actor{}, f.getActorErr
	}
	f.ensureMapsLocked()
	entry, ok := f.actors[name]
	if !ok {
		return ateapi.Actor{}, fmt.Errorf("%w: actor %s/%s is missing", ateapi.ErrNotFound, atespace, name)
	}
	state := entry.State
	if state == "" {
		state = "ACTOR_STATE_RUNNING"
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: entry.UID, State: state, WorkerName: entry.Worker}, nil
}

func (f *fakeDedicatedAte) DeleteActor(_ context.Context, atespace, name string) error {
	return f.deleteActor(atespace, name, "")
}

func (f *fakeDedicatedAte) DeleteActorWithUID(_ context.Context, atespace, name, uid string) error {
	if uid == "" {
		return fmt.Errorf("missing Actor UID")
	}
	return f.deleteActor(atespace, name, uid)
}

func (f *fakeDedicatedAte) deleteActor(atespace, name, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls++
	f.deletedActors = append(f.deletedActors, atespace+"/"+name)
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.ensureMapsLocked()
	entry, ok := f.actors[name]
	if !ok {
		return fmt.Errorf("%w: actor %s/%s is missing", ateapi.ErrNotFound, atespace, name)
	}
	if uid != "" && entry.UID != uid {
		return fmt.Errorf("Actor UID precondition failed")
	}
	delete(f.actors, name)
	return nil
}

func (f *fakeDedicatedAte) CreateActor(ctx context.Context, atespace, name, template string) (ateapi.Actor, error) {
	f.mu.Lock()
	delay := f.delay
	f.mu.Unlock()
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ateapi.Actor{}, ctx.Err()
		case <-timer.C:
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if f.createErr != nil {
		return ateapi.Actor{}, f.createErr
	}
	f.ensureMapsLocked()
	entry, ok := f.actors[name]
	if !ok {
		uid := "uid-" + name
		if f.nextCreateUID != "" {
			uid = f.nextCreateUID
			f.nextCreateUID = ""
		}
		entry = fakeActorState{UID: uid, State: "ACTOR_STATE_SUSPENDED", Worker: "worker-" + name}
		f.actors[name] = entry
	}
	return ateapi.Actor{Atespace: atespace, Name: name, UID: entry.UID, State: "ACTOR_STATE_SUSPENDED"}, nil
}

func (f *fakeDedicatedAte) CreateActorEgressPolicy(_ context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.egressCalls++
	if _, ok := f.policies[actorName]; !ok {
		f.ensureMapsLocked()
		f.policies[actorName] = fakePolicyState{
			UID: "policy-" + actorName, Version: 1, Rules: append([]actor.EgressRule(nil), rules...),
		}
	}
	return nil
}

func (f *fakeDedicatedAte) GetActorEgressPolicy(_ context.Context, atespace, actorName string) (ateapi.EgressPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	policy, ok := f.policies[actorName]
	if !ok {
		return ateapi.EgressPolicy{}, fmt.Errorf("%w: missing policy", ateapi.ErrNotFound)
	}
	return ateapi.EgressPolicy{Atespace: atespace, Name: "default", UID: policy.UID, Version: policy.Version, Rules: append([]actor.EgressRule(nil), policy.Rules...)}, nil
}

func (f *fakeDedicatedAte) UpdateActorEgressPolicy(_ context.Context, atespace, actorName string, rules []actor.EgressRule) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateEgressCalls++
	if f.updateEgressErr != nil {
		return f.updateEgressErr
	}
	f.ensureMapsLocked()
	policy, ok := f.policies[actorName]
	if !ok {
		return fmt.Errorf("%w: missing policy", ateapi.ErrNotFound)
	}
	policy.Version++
	policy.Rules = append([]actor.EgressRule(nil), rules...)
	f.policies[actorName] = policy
	return nil
}

func (f *fakeDedicatedAte) ResumeActor(_ context.Context, atespace, name string) (ateapi.Actor, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumeCalls++
	if f.resumeErr != nil {
		return ateapi.Actor{}, false, f.resumeErr
	}
	f.ensureMapsLocked()
	entry, ok := f.actors[name]
	if !ok {
		entry = fakeActorState{UID: "uid-" + name, Worker: "worker-" + name}
	}
	if entry.Worker == "" {
		entry.Worker = "worker-" + name
	}
	entry.State = "ACTOR_STATE_RUNNING"
	f.actors[name] = entry
	return ateapi.Actor{Atespace: atespace, Name: name, UID: entry.UID, State: "ACTOR_STATE_RUNNING", WorkerName: entry.Worker}, true, nil
}

func (f *fakeDedicatedAte) SuspendActor(_ context.Context, atespace, name string) (ateapi.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendCalls++
	if f.suspendErr != nil {
		return ateapi.Actor{}, f.suspendErr
	}
	f.ensureMapsLocked()
	entry, ok := f.actors[name]
	if !ok {
		entry = fakeActorState{UID: "uid-" + name, Worker: "worker-" + name}
	}
	if entry.Worker == "" {
		entry.Worker = "worker-" + name
	}
	entry.State = "ACTOR_STATE_SUSPENDED"
	f.actors[name] = entry
	return ateapi.Actor{Atespace: atespace, Name: name, UID: entry.UID, State: "ACTOR_STATE_SUSPENDED", WorkerName: entry.Worker}, nil
}

type dedicatedProber struct{}

func (dedicatedProber) Probe(_ context.Context, in domain.Registration) (domain.Binding, error) {
	return domain.Binding{
		ClusterID: in.ClusterID, Atespace: in.Atespace, ActorName: in.ActorName,
		ActorUID: "uid-" + in.ActorName, HarnessID: "test:" + in.Atespace + "/" + in.ActorName,
		CredentialRef: in.CredentialRef,
	}, nil
}

func newDedicatedRegistry(t *testing.T, ate *fakeDedicatedAte) (context.Context, *store.Store, *httptest.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	profiles := map[string]actor.Profile{
		"substrate": {
			RouterAddr: "127.0.0.1:1", Port: 8787,
			Atespaces:     []string{"test", "vela-runtime"},
			CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
			ActorTemplate: "runtime-template",
			EgressRules: []actor.EgressRule{{
				TlsPassthrough: &actor.TlsPassthroughRule{
					Hostnames: []string{"pg-direct-tls.vela-runtime.svc.cluster.local"},
					Ports:     actor.EgressPorts{Numbers: []int32{5432}},
				},
			}},
		},
	}
	provisioner := &provision.Provisioner{
		Store: db, Ate: ate, Prober: dedicatedProber{}, Profiles: profiles,
		Logger: logger, Lease: time.Minute, WaitPoll: 10 * time.Millisecond,
	}
	t.Cleanup(provisioner.Close)
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		Provisioner: provisioner, ProvisionTimeout: 5 * time.Second,
		EventPollInterval: 10 * time.Millisecond, Logger: logger,
	}.Router())
	t.Cleanup(server.Close)
	return ctx, db, server
}

func registerAgentWithPolicy(t *testing.T, base, tenant, name, policy string) domain.RegisteredAgent {
	t.Helper()
	var result domain.RegisteredAgent
	call(t, base, "POST", "/admin/v1/tenants/"+tenant+"/agents", adminToken, domain.Registration{
		Name: name, ActorName: name, ClusterID: "substrate", Atespace: "test",
		CredentialRef: "vela", IsolationPolicy: policy,
	}, 201, &result)
	return result
}

func TestDedicatedActorLazyProvisionReuseAndIsolation(t *testing.T) {
	ate := &fakeDedicatedAte{}
	ctx, _, server := newDedicatedRegistry(t, ate)
	agent := registerAgentWithPolicy(t, server.URL, "integration", "dedicated-a", "dedicated")
	if agent.Agent.IsolationPolicy != "dedicated" {
		t.Fatalf("agent isolationPolicy = %q", agent.Agent.IsolationPolicy)
	}
	if agent.Binding.AggregateID != "" {
		t.Fatalf("agent-level binding has aggregateId %q", agent.Binding.AggregateID)
	}
	agentPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"

	var first struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "first", "prompt": "hello", "aggregateId": "agg-a"}, 202, &first)
	if !first.Created {
		t.Fatal("first request was not created")
	}
	if create, egress, resume := ate.counts(); create != 1 || egress != 1 || resume != 1 {
		t.Fatalf("first request ate calls create=%d egress=%d resume=%d, want 1/1/1", create, egress, resume)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var state, desired string
	var activeBindingID uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT state, desired_actor_name, active_binding_id
FROM vela.aggregate_bindings WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-a'`,
		agent.Agent.ID).Scan(&state, &desired, &activeBindingID); err != nil {
		t.Fatal(err)
	}
	expectedName := domain.DedicatedActorName("substrate", "test", "integration", agent.Agent.ID, "agg-a")
	if state != "active" || desired != expectedName {
		t.Fatalf("aggregate binding state=%q desired=%q expected=%q", state, desired, expectedName)
	}
	var aggregateID, actorName, actorUID, harnessID string
	if err := conn.QueryRow(ctx, `SELECT aggregate_id, actor_name, actor_uid, harness_id
FROM vela.actor_bindings WHERE id=$1`, activeBindingID).Scan(&aggregateID, &actorName, &actorUID, &harnessID); err != nil {
		t.Fatal(err)
	}
	if aggregateID != "agg-a" || actorName != expectedName || actorUID != "uid-"+expectedName ||
		harnessID != "test:test/"+expectedName {
		t.Fatalf("unexpected aggregate actor binding: agg=%q actor=%q uid=%q harness=%q",
			aggregateID, actorName, actorUID, harnessID)
	}
	var requestBinding uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT binding_id FROM vela.agent_requests WHERE id=$1`, first.Request.ID).
		Scan(&requestBinding); err != nil {
		t.Fatal(err)
	}
	if requestBinding != activeBindingID {
		t.Fatalf("request binding = %s, want %s", requestBinding, activeBindingID)
	}

	// Same aggregate reuses the active binding.
	var second struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "second", "prompt": "hello", "aggregateId": "agg-a"}, 202, &second)
	if !second.Created {
		t.Fatal("second request was not created")
	}
	if create, _, _ := ate.counts(); create != 1 {
		t.Fatalf("same aggregate provisioned again: create calls=%d", create)
	}
	var bindingCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.actor_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-a'`, agent.Agent.ID).Scan(&bindingCount); err != nil || bindingCount != 1 {
		t.Fatalf("binding count for agg-a = %d err=%v", bindingCount, err)
	}
	var secondBinding uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT binding_id FROM vela.agent_requests WHERE id=$1`, second.Request.ID).
		Scan(&secondBinding); err != nil || secondBinding != activeBindingID {
		t.Fatalf("second binding = %s err=%v, want %s", secondBinding, err, activeBindingID)
	}

	// A different aggregate gets a new actor and binding.
	var third struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "third", "prompt": "hello", "aggregateId": "agg-b"}, 202, &third)
	if create, _, _ := ate.counts(); create != 2 {
		t.Fatalf("different aggregate create calls=%d, want 2", create)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.actor_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id IS NOT NULL`, agent.Agent.ID).Scan(&bindingCount); err != nil || bindingCount != 2 {
		t.Fatalf("aggregate binding count = %d err=%v", bindingCount, err)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND state='active'`, agent.Agent.ID).Scan(&bindingCount); err != nil || bindingCount != 2 {
		t.Fatalf("active aggregate mappings = %d err=%v", bindingCount, err)
	}

	// Idempotent retry and payload conflicts never provision again.
	var retry struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "first", "prompt": "hello", "aggregateId": "agg-a"}, 202, &retry)
	if retry.Created || retry.Request.ID != first.Request.ID {
		t.Fatalf("idempotent retry = %+v", retry)
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "first", "prompt": "different", "aggregateId": "agg-a"}, 409, nil)
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "first", "prompt": "hello", "aggregateId": "agg-b"}, 409, nil)
	if create, _, _ := ate.counts(); create != 2 {
		t.Fatalf("idempotent/conflicting retries provisioned: create calls=%d", create)
	}

	var list struct {
		AggregateBindings []domain.AggregateBinding `json:"aggregateBindings"`
	}
	call(t, server.URL, "GET", "/admin/v1/tenants/integration/agents/"+agent.Agent.ID.String()+"/aggregate-bindings",
		adminToken, nil, 200, &list)
	if len(list.AggregateBindings) != 2 {
		t.Fatalf("admin aggregate bindings = %+v", list.AggregateBindings)
	}
	sort.Slice(list.AggregateBindings, func(i, j int) bool {
		return list.AggregateBindings[i].AggregateID < list.AggregateBindings[j].AggregateID
	})
	if list.AggregateBindings[0].AggregateID != "agg-a" || list.AggregateBindings[1].AggregateID != "agg-b" {
		t.Fatalf("admin list order/content = %+v", list.AggregateBindings)
	}
	for _, binding := range list.AggregateBindings {
		if binding.State != "active" || binding.BindingID == nil || binding.ActorUID == "" ||
			binding.HarnessID == "" || binding.ActorName == "" || binding.LastActivityAt == nil {
			t.Fatalf("incomplete admin binding: %+v", binding)
		}
	}
	call(t, server.URL, "GET", "/admin/v1/tenants/integration/agents/"+uuid.NewString()+"/aggregate-bindings",
		adminToken, nil, 404, nil)

	// Shared agents keep using the agent-level binding.
	shared := registerAgentWithPolicy(t, server.URL, "integration", "shared-a", "")
	if shared.Agent.IsolationPolicy != "shared" {
		t.Fatalf("default isolationPolicy = %q", shared.Agent.IsolationPolicy)
	}
	var sharedResponse struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", "/v1/agents/"+shared.Agent.ID.String()+"/requests", testAPIToken,
		map[string]string{"requestId": "shared-1", "prompt": "hello", "aggregateId": "agg-a"}, 202, &sharedResponse)
	if err := conn.QueryRow(ctx, `SELECT binding_id FROM vela.agent_requests WHERE id=$1`, sharedResponse.Request.ID).
		Scan(&requestBinding); err != nil || requestBinding != shared.Binding.ID {
		t.Fatalf("shared request binding = %s err=%v, want %s", requestBinding, err, shared.Binding.ID)
	}
}

func TestDedicatedProvisionFailureAndRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ate := &fakeDedicatedAte{}
	ate.setCreateErr(errors.New("ate-api capacity exhausted"))
	server := newDedicatedServer(t, db, ate, logger)
	agent := registerAgentWithPolicy(t, server.URL, "integration", "dedicated-fail", "dedicated")
	agentPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"

	req, err := http.NewRequest(http.MethodPost, server.URL+agentPath,
		bytes.NewReader([]byte(`{"requestId":"fail-first","prompt":"hello","aggregateId":"agg-x"}`)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable ||
		!bytes.Contains(body, []byte(`"error":"dedicated actor provisioning is unavailable"`)) ||
		res.Header.Get("Retry-After") == "" {
		t.Fatalf("provision failure response status=%d body=%s retry=%q", res.StatusCode, body, res.Header.Get("Retry-After"))
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var requests int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.agent_requests
WHERE tenant_id='integration' AND agent_id=$1 AND request_id='fail-first'`, agent.Agent.ID).Scan(&requests); err != nil || requests != 0 {
		t.Fatalf("failed provision persisted %d requests, err=%v", requests, err)
	}
	var state string
	var lastError *string
	if err := conn.QueryRow(ctx, `SELECT state, last_error FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-x'`, agent.Agent.ID).Scan(&state, &lastError); err != nil {
		t.Fatal(err)
	}
	if state != "failed" || lastError == nil || *lastError == "" {
		t.Fatalf("aggregate binding after failure state=%q lastError=%v", state, lastError)
	}
	create, _, _ := ate.counts()
	if create != 1 {
		t.Fatalf("create calls after failure = %d", create)
	}
	ate.setCreateErr(nil)
	var retry struct {
		Request domain.Request `json:"request"`
		Created bool           `json:"created"`
	}
	call(t, server.URL, "POST", agentPath, testAPIToken,
		map[string]string{"requestId": "fail-first", "prompt": "hello", "aggregateId": "agg-x"}, 202, &retry)
	if !retry.Created || retry.Request.Status != "queued" {
		t.Fatalf("retry response = %+v", retry)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-x'`, agent.Agent.ID).Scan(&state); err != nil || state != "active" {
		t.Fatalf("aggregate binding after retry state=%q err=%v", state, err)
	}
	create, _, _ = ate.counts()
	if create != 2 {
		t.Fatalf("create calls after retry = %d", create)
	}
}

func newDedicatedServer(t *testing.T, db *store.Store, ate *fakeDedicatedAte, logger *slog.Logger) *httptest.Server {
	t.Helper()
	profiles := map[string]actor.Profile{
		"substrate": {
			RouterAddr: "127.0.0.1:1", Port: 8787,
			Atespaces:     []string{"test", "vela-runtime"},
			CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
			ActorTemplate: "runtime-template",
			EgressRules: []actor.EgressRule{{
				TlsPassthrough: &actor.TlsPassthroughRule{
					Hostnames: []string{"pg-direct-tls.vela-runtime.svc.cluster.local"},
					Ports:     actor.EgressPorts{Numbers: []int32{5432}},
				},
			}},
		},
	}
	provisioner := &provision.Provisioner{
		Store: db, Ate: ate, Prober: dedicatedProber{}, Profiles: profiles,
		Logger: logger, Lease: time.Minute, WaitPoll: 10 * time.Millisecond,
	}
	t.Cleanup(provisioner.Close)
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		Provisioner: provisioner, ProvisionTimeout: 5 * time.Second,
		EventPollInterval: 10 * time.Millisecond, Logger: logger,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func TestDedicatedConcurrentSameAggregateSingleCreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	seedTestAPIKey(t, ctx)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ate := &fakeDedicatedAte{}
	ate.setDelay(150 * time.Millisecond)
	server := newDedicatedServer(t, db, ate, logger)
	agent := registerAgentWithPolicy(t, server.URL, "integration", "dedicated-race", "dedicated")
	agentPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"

	type result struct {
		status int
		id     uuid.UUID
		err    error
	}
	results := make(chan result, 2)
	var wg sync.WaitGroup
	for _, requestID := range []string{"race-1", "race-2"} {
		requestID := requestID
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload, _ := json.Marshal(map[string]string{
				"requestId": requestID, "prompt": "hello", "aggregateId": "race",
			})
			req, err := http.NewRequest(http.MethodPost, server.URL+agentPath, bytes.NewReader(payload))
			if err != nil {
				results <- result{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+testAPIToken)
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				results <- result{err: err}
				return
			}
			defer res.Body.Close()
			var envelope struct {
				Request domain.Request `json:"request"`
			}
			if err := json.NewDecoder(res.Body).Decode(&envelope); err != nil {
				results <- result{status: res.StatusCode, err: err}
				return
			}
			results <- result{status: res.StatusCode, id: envelope.Request.ID}
		}()
	}
	wg.Wait()
	close(results)
	var ids []uuid.UUID
	for res := range results {
		if res.err != nil {
			t.Fatal(res.err)
		}
		if res.status != http.StatusAccepted {
			t.Fatalf("concurrent status = %d", res.status)
		}
		ids = append(ids, res.id)
	}
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("concurrent request ids = %v", ids)
	}
	create, egress, resume := ate.counts()
	if create != 1 || egress != 1 || resume != 1 {
		t.Fatalf("ate calls create=%d egress=%d resume=%d, want 1/1/1", create, egress, resume)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `SELECT binding_id FROM vela.agent_requests
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='race'`, agent.Agent.ID)
	if err != nil {
		t.Fatal(err)
	}
	var bindingIDs []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		bindingIDs = append(bindingIDs, id)
	}
	rows.Close()
	if len(bindingIDs) != 2 || bindingIDs[0] != bindingIDs[1] {
		t.Fatalf("concurrent requests did not share binding: %v", bindingIDs)
	}
	var bindings int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.actor_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='race'`, agent.Agent.ID).Scan(&bindings); err != nil || bindings != 1 {
		t.Fatalf("aggregate binding rows = %d err=%v", bindings, err)
	}
}

func TestDedicatedPATCHIsolationPolicyImmutable(t *testing.T) {
	ctx, db, server := newDedicatedRegistry(t, &fakeDedicatedAte{})
	_ = ctx
	_ = db
	agent := registerAgentWithPolicy(t, server.URL, "integration", "dedicated-patch", "dedicated")
	path := "/admin/v1/tenants/integration/agents/" + agent.Agent.ID.String()
	var conflict struct {
		Error string `json:"error"`
	}
	call(t, server.URL, "PATCH", path, adminToken,
		map[string]any{"enabled": false, "isolationPolicy": "shared"}, 409, &conflict)
	if conflict.Error != "isolationPolicy is immutable after registration" {
		t.Fatalf("immutable error = %q", conflict.Error)
	}
	call(t, server.URL, "PATCH", path, adminToken,
		map[string]any{"isolationPolicy": "shared"}, 409, nil)
	var updated struct {
		Agent domain.Agent `json:"agent"`
	}
	call(t, server.URL, "PATCH", path, adminToken, map[string]any{"enabled": false}, 200, &updated)
	if updated.Agent.Enabled || updated.Agent.IsolationPolicy != "dedicated" {
		t.Fatalf("patch enabled result = %+v", updated.Agent)
	}
	call(t, server.URL, "PATCH", path, adminToken,
		map[string]any{"enabled": true, "actorName": "other"}, 400, nil)

	var invalid struct {
		Error string `json:"error"`
	}
	call(t, server.URL, "POST", "/admin/v1/tenants/integration/agents", adminToken, domain.Registration{
		Name: "bad-policy", ActorName: "bad-policy", ClusterID: "substrate", Atespace: "test",
		CredentialRef: "vela", IsolationPolicy: "other",
	}, 400, &invalid)
	if invalid.Error != "invalid isolationPolicy" {
		t.Fatalf("invalid isolationPolicy error = %q", invalid.Error)
	}
}
