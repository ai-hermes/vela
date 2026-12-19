//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

type multitenantEnv struct {
	ctx         context.Context
	db          *store.Store
	ate         *fakeDedicatedAte
	provisioner *provision.Provisioner
	logger      *slog.Logger
	base        api.API
	server      *httptest.Server
}

func newMultitenantEnv(t *testing.T, maxAggregates int) *multitenantEnv {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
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
	ate := &fakeDedicatedAte{}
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
		Logger: logger, Lease: time.Minute, WaitPoll: 5 * time.Millisecond,
		MaxAggregatesPerAgent: maxAggregates,
		RetryBase:             30 * time.Second,
		RetryMax:              10 * time.Minute,
	}
	t.Cleanup(provisioner.Close)
	base := api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{},
		Provisioner: provisioner, ProvisionTimeout: 5 * time.Second,
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		Logger: logger,
	}
	server := httptest.NewServer(base.Router())
	t.Cleanup(server.Close)
	return &multitenantEnv{
		ctx: ctx, db: db, ate: ate, provisioner: provisioner,
		logger: logger, base: base, server: server,
	}
}

func (e *multitenantEnv) newServer(t *testing.T, configure func(*api.API)) *httptest.Server {
	t.Helper()
	instance := e.base
	if configure != nil {
		configure(&instance)
	}
	server := httptest.NewServer(instance.Router())
	t.Cleanup(server.Close)
	return server
}

func (e *multitenantEnv) tenantWithKey(t *testing.T, baseURL, tenantID string) domain.APIKey {
	t.Helper()
	call(t, baseURL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": tenantID}, 201, nil)
	var key domain.APIKey
	call(t, baseURL, "POST", "/admin/v1/tenants/"+tenantID+"/api-keys", adminToken, nil, 201, &key)
	if key.Key == "" || key.TenantID != tenantID {
		t.Fatalf("unexpected issued key for tenant %s", tenantID)
	}
	return key
}

type multitenantSubmit struct {
	Request domain.Request `json:"request"`
	Created bool           `json:"created"`
}

func (e *multitenantEnv) submit(t *testing.T, baseURL, token string, agent domain.RegisteredAgent, requestID, aggregateID, prompt string, status int) multitenantSubmit {
	t.Helper()
	body := map[string]string{"requestId": requestID, "aggregateId": aggregateID, "prompt": prompt}
	path := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	if status != http.StatusAccepted {
		call(t, baseURL, "POST", path, token, body, status, nil)
		return multitenantSubmit{}
	}
	var result multitenantSubmit
	call(t, baseURL, "POST", path, token, body, status, &result)
	return result
}

type multitenantResponse struct {
	status  int
	headers http.Header
	body    []byte
}

func multitenantDo(t *testing.T, method, url string, headers map[string]string, body any) multitenantResponse {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch value := body.(type) {
		case string:
			reader = bytes.NewReader([]byte(value))
		default:
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return multitenantResponse{status: res.StatusCode, headers: res.Header, body: data}
}

type multitenantRequestList struct {
	Items      []domain.Request `json:"items"`
	NextCursor *string          `json:"nextCursor"`
}

type multitenantAgents struct {
	Agents []domain.Agent `json:"agents"`
}

type multitenantBindings struct {
	AggregateBindings []domain.AggregateBinding `json:"aggregateBindings"`
}

func TestMultitenantDataIsolation(t *testing.T) {
	env := newMultitenantEnv(t, 20)
	base := env.server.URL
	keyA := env.tenantWithKey(t, base, "tenant-a")
	keyB := env.tenantWithKey(t, base, "tenant-b")
	agentA := registerAgentWithPolicy(t, base, "tenant-a", "shared-a", "shared")
	agentB := registerAgentWithPolicy(t, base, "tenant-b", "shared-b", "shared")

	submitA := env.submit(t, base, keyA.Key, agentA, "req-a", "default", "hello a", http.StatusAccepted)
	if !submitA.Created || submitA.Request.TenantID != "tenant-a" || submitA.Request.AgentID != agentA.Agent.ID {
		t.Fatalf("unexpected tenant-a submit: %#v", submitA)
	}
	submitB := env.submit(t, base, keyB.Key, agentB, "req-b", "default", "hello b", http.StatusAccepted)
	if !submitB.Created || submitB.Request.TenantID != "tenant-b" || submitB.Request.AgentID != agentB.Agent.ID {
		t.Fatalf("unexpected tenant-b submit: %#v", submitB)
	}

	var agentsA multitenantAgents
	call(t, base, "GET", "/v1/agents", keyA.Key, nil, 200, &agentsA)
	if len(agentsA.Agents) != 1 || agentsA.Agents[0].ID != agentA.Agent.ID {
		t.Fatalf("tenant-a agents = %#v", agentsA.Agents)
	}
	call(t, base, "GET", "/v1/agents/"+agentB.Agent.ID.String(), keyA.Key, nil, 404, nil)
	call(t, base, "GET", "/v1/requests/"+submitB.Request.ID.String(), keyA.Key, nil, 404, nil)
	call(t, base, "GET", "/v1/requests?agentId="+agentB.Agent.ID.String(), keyA.Key, nil, 404, nil)
	env.submit(t, base, keyA.Key, agentB, "cross-tenant-submit", "default", "nope", 404)

	var listA multitenantRequestList
	call(t, base, "GET", "/v1/requests", keyA.Key, nil, 200, &listA)
	if len(listA.Items) != 1 || listA.Items[0].ID != submitA.Request.ID || listA.Items[0].TenantID != "tenant-a" {
		t.Fatalf("tenant-a request list = %#v", listA.Items)
	}
	var listB multitenantRequestList
	call(t, base, "GET", "/v1/requests", keyB.Key, nil, 200, &listB)
	if len(listB.Items) != 1 || listB.Items[0].ID != submitB.Request.ID || listB.Items[0].TenantID != "tenant-b" {
		t.Fatalf("tenant-b request list = %#v", listB.Items)
	}

	call(t, base, "GET", "/v1/agents/"+agentA.Agent.ID.String(), keyA.Key, nil, 200, nil)
	call(t, base, "GET", "/v1/requests/"+submitA.Request.ID.String(), keyA.Key, nil, 200, nil)
	call(t, base, "GET", "/v1/agents/"+agentB.Agent.ID.String(), keyB.Key, nil, 200, nil)
	call(t, base, "GET", "/v1/requests/"+submitB.Request.ID.String(), keyB.Key, nil, 200, nil)
}

func TestMultitenantDedicatedIsolationAndQuota(t *testing.T) {
	env := newMultitenantEnv(t, 1)
	base := env.server.URL
	keyA := env.tenantWithKey(t, base, "tenant-a")
	keyB := env.tenantWithKey(t, base, "tenant-b")
	agentA := registerAgentWithPolicy(t, base, "tenant-a", "dedicated-a", "dedicated")
	agentB := registerAgentWithPolicy(t, base, "tenant-b", "dedicated-b", "dedicated")

	// A provisions shared-agg.
	submitA := env.submit(t, base, keyA.Key, agentA, "a-1", "shared-agg", "hello a", http.StatusAccepted)
	if !submitA.Created || submitA.Request.TenantID != "tenant-a" {
		t.Fatalf("unexpected tenant-a dedicated submit: %#v", submitA)
	}
	wantNameA := domain.DedicatedActorName("substrate", "test", "tenant-a", agentA.Agent.ID, "shared-agg")
	wantNameB := domain.DedicatedActorName("substrate", "test", "tenant-b", agentB.Agent.ID, "shared-agg")
	if wantNameA == wantNameB {
		t.Fatal("dedicated actor names for different tenants/agents must differ")
	}
	var bindingsA multitenantBindings
	call(t, base, "GET", "/admin/v1/tenants/tenant-a/agents/"+agentA.Agent.ID.String()+"/aggregate-bindings", adminToken, nil, 200, &bindingsA)
	if len(bindingsA.AggregateBindings) != 1 {
		t.Fatalf("tenant-a bindings = %#v", bindingsA.AggregateBindings)
	}
	bindingA := bindingsA.AggregateBindings[0]
	if bindingA.AggregateID != "shared-agg" || bindingA.State != "active" || bindingA.ActorName != wantNameA {
		t.Fatalf("unexpected tenant-a binding: %#v", bindingA)
	}

	// A has reached MaxAggregatesPerAgent=1: a second aggregate is rejected
	// with 503 and creates no request.
	env.submit(t, base, keyA.Key, agentA, "a-2", "a-second", "too many", http.StatusServiceUnavailable)
	var listA multitenantRequestList
	call(t, base, "GET", "/v1/requests", keyA.Key, nil, 200, &listA)
	if len(listA.Items) != 1 || listA.Items[0].RequestID != "a-1" {
		t.Fatalf("quota-rejected request was persisted: %#v", listA.Items)
	}
	call(t, base, "GET", "/admin/v1/tenants/tenant-a/agents/"+agentA.Agent.ID.String()+"/aggregate-bindings", adminToken, nil, 200, &bindingsA)
	if len(bindingsA.AggregateBindings) != 1 {
		t.Fatalf("quota created a placeholder binding: %#v", bindingsA.AggregateBindings)
	}

	// B's quota and naming are independent: the same aggregateId succeeds
	// and maps to a different Actor/Harness/binding.
	submitB := env.submit(t, base, keyB.Key, agentB, "b-1", "shared-agg", "hello b", http.StatusAccepted)
	if !submitB.Created || submitB.Request.TenantID != "tenant-b" || submitB.Request.ActorSubmissionID != nil {
		t.Fatalf("unexpected tenant-b dedicated submit: %#v", submitB)
	}
	var bindingsB multitenantBindings
	call(t, base, "GET", "/admin/v1/tenants/tenant-b/agents/"+agentB.Agent.ID.String()+"/aggregate-bindings", adminToken, nil, 200, &bindingsB)
	if len(bindingsB.AggregateBindings) != 1 {
		t.Fatalf("tenant-b bindings = %#v", bindingsB.AggregateBindings)
	}
	bindingB := bindingsB.AggregateBindings[0]
	if bindingB.AggregateID != "shared-agg" || bindingB.State != "active" || bindingB.ActorName != wantNameB {
		t.Fatalf("unexpected tenant-b binding: %#v", bindingB)
	}
	if bindingB.ActorName == bindingA.ActorName || bindingB.HarnessID == bindingA.HarnessID ||
		bindingB.BindingID == bindingA.BindingID {
		t.Fatalf("tenant bindings must be isolated: A=%#v B=%#v", bindingA, bindingB)
	}
	create, _, _ := env.ate.counts()
	if create != 2 {
		t.Fatalf("ate create calls = %d, want 2", create)
	}
}

func TestMultitenantSessionAuthIsolation(t *testing.T) {
	env := newMultitenantEnv(t, 20)
	base := env.server.URL
	keyA := env.tenantWithKey(t, base, "tenant-a")
	keyB := env.tenantWithKey(t, base, "tenant-b")
	agentA := registerAgentWithPolicy(t, base, "tenant-a", "session-a", "shared")
	agentB := registerAgentWithPolicy(t, base, "tenant-b", "session-b", "shared")
	submitA := env.submit(t, base, keyA.Key, agentA, "session-req-a", "default", "hello a", http.StatusAccepted)
	submitB := env.submit(t, base, keyB.Key, agentB, "session-req-b", "default", "hello b", http.StatusAccepted)

	cookieA, loginA := loginTenant(t, base, keyA.Key)
	cookieB, _ := loginTenant(t, base, keyB.Key)
	if loginA.TenantID != "tenant-a" || loginA.CSRFToken == "" {
		t.Fatalf("unexpected tenant-a login: %#v", loginA)
	}
	headersA := map[string]string{"Cookie": authCookieHeader(cookieA)}
	headersB := map[string]string{"Cookie": authCookieHeader(cookieB)}

	res := multitenantDo(t, http.MethodGet, base+"/v1/agents", headersA, nil)
	if res.status != http.StatusOK {
		t.Fatalf("tenant-a cookie agents status=%d body=%s", res.status, res.body)
	}
	var agentsA multitenantAgents
	if err := json.Unmarshal(res.body, &agentsA); err != nil {
		t.Fatal(err)
	}
	if len(agentsA.Agents) != 1 || agentsA.Agents[0].ID != agentA.Agent.ID {
		t.Fatalf("tenant-a cookie agents = %#v", agentsA.Agents)
	}
	// Cross-tenant access with cookie sessions is 404.
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents/"+agentB.Agent.ID.String(), headersA, nil); res.status != http.StatusNotFound {
		t.Fatalf("cross-tenant agent status=%d body=%s", res.status, res.body)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/v1/requests/"+submitB.Request.ID.String(), headersA, nil); res.status != http.StatusNotFound {
		t.Fatalf("cross-tenant request status=%d body=%s", res.status, res.body)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents/"+agentA.Agent.ID.String(), headersB, nil); res.status != http.StatusNotFound {
		t.Fatalf("tenant-b reading tenant-a agent status=%d", res.status)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/v1/requests/"+submitA.Request.ID.String(), headersA, nil); res.status != http.StatusOK {
		t.Fatalf("own request status=%d body=%s", res.status, res.body)
	}

	// Cookie writes require the session CSRF token.
	submitPath := base + "/v1/agents/" + agentA.Agent.ID.String() + "/requests"
	body := map[string]string{"requestId": "cookie-req", "prompt": "via cookie"}
	if res := multitenantDo(t, http.MethodPost, submitPath, headersA, body); res.status != http.StatusForbidden {
		t.Fatalf("missing CSRF status=%d body=%s", res.status, res.body)
	}
	wrong := map[string]string{"Cookie": authCookieHeader(cookieA), "X-CSRF-Token": "wrong-token"}
	if res := multitenantDo(t, http.MethodPost, submitPath, wrong, body); res.status != http.StatusForbidden {
		t.Fatalf("wrong CSRF status=%d body=%s", res.status, res.body)
	}
	withCSRF := map[string]string{"Cookie": authCookieHeader(cookieA), "X-CSRF-Token": loginA.CSRFToken}
	if res := multitenantDo(t, http.MethodPost, submitPath, withCSRF, body); res.status != http.StatusAccepted {
		t.Fatalf("valid CSRF status=%d body=%s", res.status, res.body)
	}

	// Tenant session cannot enter admin APIs.
	if res := multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", headersA, nil); res.status != http.StatusUnauthorized {
		t.Fatalf("tenant cookie on admin status=%d body=%s", res.status, res.body)
	}

	adminCookie, adminLogin := loginAdmin(t, base, adminToken)
	if adminLogin.CSRFToken == "" {
		t.Fatal("admin login did not return CSRF token")
	}
	adminHeaders := map[string]string{"Cookie": authCookieHeader(adminCookie)}
	res = multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", adminHeaders, nil)
	if res.status != http.StatusOK {
		t.Fatalf("admin cookie tenants status=%d body=%s", res.status, res.body)
	}
	var tenants struct {
		Tenants []domain.Tenant `json:"tenants"`
	}
	if err := json.Unmarshal(res.body, &tenants); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, tenant := range tenants.Tenants {
		seen[tenant.ID] = true
	}
	if !seen["tenant-a"] || !seen["tenant-b"] {
		t.Fatalf("admin cookie cannot see both tenants: %#v", tenants.Tenants)
	}
	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		path := base + "/admin/v1/tenants/" + tenantID + "/agents"
		if res := multitenantDo(t, http.MethodGet, path, adminHeaders, nil); res.status != http.StatusOK {
			t.Fatalf("admin cookie %s agents status=%d body=%s", tenantID, res.status, res.body)
		}
	}
	// Admin cookie writes require CSRF.
	if res := multitenantDo(t, http.MethodPost, base+"/admin/v1/tenants", adminHeaders, map[string]string{"id": "tenant-c"}); res.status != http.StatusForbidden {
		t.Fatalf("admin missing CSRF status=%d body=%s", res.status, res.body)
	}
	adminCSRF := map[string]string{"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken}
	if res := multitenantDo(t, http.MethodPost, base+"/admin/v1/tenants", adminCSRF, map[string]string{"id": "tenant-c"}); res.status != http.StatusCreated {
		t.Fatalf("admin valid CSRF status=%d body=%s", res.status, res.body)
	}
	// Admin session cannot enter tenant APIs; tenant key cannot enter admin APIs.
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", adminHeaders, nil); res.status != http.StatusUnauthorized {
		t.Fatalf("admin cookie on tenant API status=%d body=%s", res.status, res.body)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", map[string]string{"Authorization": "Bearer " + keyA.Key}, nil); res.status != http.StatusUnauthorized {
		t.Fatalf("tenant bearer on admin API status=%d body=%s", res.status, res.body)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", map[string]string{"Authorization": "Bearer " + adminToken}, nil); res.status != http.StatusUnauthorized {
		t.Fatalf("admin bearer on tenant API status=%d body=%s", res.status, res.body)
	}
}

func TestMultitenantRateLimitIsolation(t *testing.T) {
	env := newMultitenantEnv(t, 20)
	setupBase := env.server.URL
	keyA := env.tenantWithKey(t, setupBase, "tenant-a")
	keyB := env.tenantWithKey(t, setupBase, "tenant-b")
	registerAgentWithPolicy(t, setupBase, "tenant-a", "rate-a", "shared")
	registerAgentWithPolicy(t, setupBase, "tenant-b", "rate-b", "shared")

	base := env.newServer(t, func(instance *api.API) {
		instance.RateLimitRPS = 1
		instance.RateLimitBurst = 1
	}).URL
	bearerA := map[string]string{"Authorization": "Bearer " + keyA.Key}
	bearerB := map[string]string{"Authorization": "Bearer " + keyB.Key}

	res := multitenantDo(t, http.MethodGet, base+"/v1/agents", bearerA, nil)
	if res.status != http.StatusOK || res.headers.Get("X-RateLimit-Limit") != "1" {
		t.Fatalf("tenant-a first call status=%d limit=%q body=%s", res.status, res.headers.Get("X-RateLimit-Limit"), res.body)
	}
	res = multitenantDo(t, http.MethodGet, base+"/v1/agents", bearerA, nil)
	if res.status != http.StatusTooManyRequests || res.headers.Get("Retry-After") != "1" {
		t.Fatalf("tenant-a second call status=%d retry=%q body=%s", res.status, res.headers.Get("Retry-After"), res.body)
	}
	var errorBody map[string]string
	if err := json.Unmarshal(res.body, &errorBody); err != nil || errorBody["error"] != "rate limit exceeded" {
		t.Fatalf("unexpected 429 body: %s", res.body)
	}
	// Tenant B is unaffected by A's exhausted bucket.
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", bearerB, nil); res.status != http.StatusOK {
		t.Fatalf("tenant-b first call status=%d body=%s", res.status, res.body)
	}
	// Invalid credentials still get 401, never 429.
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", map[string]string{"Authorization": "Bearer invalid-token"}, nil); res.status != http.StatusUnauthorized {
		t.Fatalf("invalid key status=%d body=%s", res.status, res.body)
	}
	// Bearer and cookie sessions of tenant A share one bucket; auth endpoints
	// are not rate limited.
	cookieA, _ := loginTenant(t, base, keyA.Key)
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", map[string]string{"Cookie": authCookieHeader(cookieA)}, nil); res.status != http.StatusTooManyRequests {
		t.Fatalf("tenant-a cookie should share bearer bucket: status=%d body=%s", res.status, res.body)
	}
	// Admin has its own bucket, shared by admin token and admin cookie.
	adminBearer := map[string]string{"Authorization": "Bearer " + adminToken}
	if res := multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", adminBearer, nil); res.status != http.StatusOK {
		t.Fatalf("admin first call status=%d body=%s", res.status, res.body)
	}
	if res := multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", adminBearer, nil); res.status != http.StatusTooManyRequests || res.headers.Get("Retry-After") != "1" {
		t.Fatalf("admin second call status=%d body=%s", res.status, res.body)
	}
	adminCookie, _ := loginAdmin(t, base, adminToken)
	if res := multitenantDo(t, http.MethodGet, base+"/admin/v1/tenants", map[string]string{"Cookie": authCookieHeader(adminCookie)}, nil); res.status != http.StatusTooManyRequests {
		t.Fatalf("admin cookie should share admin bucket: status=%d body=%s", res.status, res.body)
	}
	// Non-limited endpoints remain reachable even while buckets are empty.
	for _, path := range []string{"/healthz", "/openapi.yaml", "/auth/session"} {
		for i := 0; i < 2; i++ {
			if res := multitenantDo(t, http.MethodGet, base+path, nil, nil); res.status != http.StatusOK {
				t.Fatalf("%s status=%d body=%s", path, res.status, res.body)
			}
		}
	}
	// Tokens refill after one second.
	time.Sleep(1100 * time.Millisecond)
	if res := multitenantDo(t, http.MethodGet, base+"/v1/agents", bearerA, nil); res.status != http.StatusOK {
		t.Fatalf("tenant-a after refill status=%d body=%s", res.status, res.body)
	}
}

func TestMultitenantOpenAPIAndHardening(t *testing.T) {
	env := newMultitenantEnv(t, 20)
	base := env.server.URL
	keyA := env.tenantWithKey(t, base, "tenant-a")
	registerAgentWithPolicy(t, base, "tenant-a", "hardening-a", "shared")

	res := multitenantDo(t, http.MethodGet, base+"/openapi.yaml", nil, nil)
	if res.status != http.StatusOK {
		t.Fatalf("/openapi.yaml status=%d", res.status)
	}
	if got := res.headers.Get("Content-Type"); got != "application/yaml; charset=utf-8" {
		t.Fatalf("/openapi.yaml Content-Type=%q", got)
	}
	if len(res.body) == 0 {
		t.Fatal("empty /openapi.yaml body")
	}
	requestIDHeaders := map[string]string{"Authorization": "Bearer " + keyA.Key, "X-Request-Id": "multitenant-req-1"}
	res = multitenantDo(t, http.MethodGet, base+"/v1/agents", requestIDHeaders, nil)
	if res.status != http.StatusOK {
		t.Fatalf("/v1/agents status=%d body=%s", res.status, res.body)
	}
	for name, want := range map[string]string{
		"X-Content-Type-Options":  "nosniff",
		"X-Frame-Options":         "DENY",
		"Referrer-Policy":         "no-referrer",
		"Content-Security-Policy": "frame-ancestors 'none'",
		"X-Request-Id":            "multitenant-req-1",
	} {
		if got := res.headers.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}

	// Generated request ID on unauthenticated endpoints too.
	res = multitenantDo(t, http.MethodGet, base+"/healthz", nil, nil)
	if res.status != http.StatusOK || res.headers.Get("X-Request-Id") == "" ||
		res.headers.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("healthz status=%d headers=%v", res.status, res.headers)
	}

	// Unknown route -> 404 JSON; wrong method -> 405 JSON.
	res = multitenantDo(t, http.MethodGet, base+"/v1/unknown", nil, nil)
	if res.status != http.StatusNotFound {
		t.Fatalf("unknown route status=%d body=%s", res.status, res.body)
	}
	var errorBody map[string]string
	if err := json.Unmarshal(res.body, &errorBody); err != nil || errorBody["error"] != "not found" {
		t.Fatalf("404 body=%s", res.body)
	}
	if res.headers.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("404 missing security headers: %v", res.headers)
	}
	res = multitenantDo(t, http.MethodPost, base+"/openapi.yaml", nil, nil)
	if res.status != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method status=%d body=%s", res.status, res.body)
	}
	errorBody = map[string]string{}
	if err := json.Unmarshal(res.body, &errorBody); err != nil || errorBody["error"] != "method not allowed" {
		t.Fatalf("405 body=%s", res.body)
	}
}
