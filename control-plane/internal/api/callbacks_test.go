package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type callbackAPIStore struct {
	RequestStore
	mu        sync.Mutex
	tenants   map[string]bool
	agents    map[uuid.UUID]domain.Agent
	endpoints map[uuid.UUID]domain.CallbackEndpoint
	requests  map[string]domain.Request
	now       time.Time
}

func newCallbackAPIStore() *callbackAPIStore {
	return &callbackAPIStore{
		tenants:   map[string]bool{"tenant-a": true, "tenant-b": true},
		agents:    map[uuid.UUID]domain.Agent{},
		endpoints: map[uuid.UUID]domain.CallbackEndpoint{},
		requests:  map[string]domain.Request{},
		now:       time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC),
	}
}

func (s *callbackAPIStore) Authenticate(_ context.Context, token string) (string, error) {
	switch token {
	case "tenant-key-a":
		return "tenant-a", nil
	case "tenant-key-b":
		return "tenant-b", nil
	default:
		return "", pgx.ErrNoRows
	}
}

func (s *callbackAPIStore) GetTenant(_ context.Context, id string) (domain.Tenant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.tenants[id] {
		return domain.Tenant{}, pgx.ErrNoRows
	}
	return domain.Tenant{ID: id, CreatedAt: s.now}, nil
}

func (s *callbackAPIStore) GetAgent(_ context.Context, tenantID string, id uuid.UUID) (domain.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	agent, ok := s.agents[id]
	if !ok || agent.TenantID != tenantID {
		return domain.Agent{}, pgx.ErrNoRows
	}
	return agent, nil
}

func (s *callbackAPIStore) addAgent(tenantID, name string) domain.Agent {
	s.mu.Lock()
	defer s.mu.Unlock()
	agent := domain.Agent{ID: uuid.New(), TenantID: tenantID, Name: name, Enabled: true, IsolationPolicy: "shared"}
	s.agents[agent.ID] = agent
	return agent
}

func (s *callbackAPIStore) CreateCallbackEndpoint(_ context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.tenants[endpoint.TenantID] {
		return domain.CallbackEndpoint{}, pgx.ErrNoRows
	}
	if endpoint.AgentID != nil {
		agent, ok := s.agents[*endpoint.AgentID]
		if !ok || agent.TenantID != endpoint.TenantID {
			return domain.CallbackEndpoint{}, pgx.ErrNoRows
		}
	}
	for _, existing := range s.endpoints {
		if existing.TenantID == endpoint.TenantID && existing.URL == endpoint.URL {
			return domain.CallbackEndpoint{}, store.ErrConflict
		}
	}
	endpoint.CreatedAt, endpoint.UpdatedAt = s.now, s.now
	s.endpoints[endpoint.ID] = endpoint
	return endpoint, nil
}

func (s *callbackAPIStore) ListCallbackEndpoints(_ context.Context, tenantID string) ([]domain.CallbackEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := []domain.CallbackEndpoint{}
	for _, endpoint := range s.endpoints {
		if endpoint.TenantID == tenantID {
			result = append(result, endpoint)
		}
	}
	return result, nil
}

func (s *callbackAPIStore) GetCallbackEndpoint(_ context.Context, tenantID string, id uuid.UUID) (domain.CallbackEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	endpoint, ok := s.endpoints[id]
	if !ok || endpoint.TenantID != tenantID {
		return domain.CallbackEndpoint{}, pgx.ErrNoRows
	}
	return endpoint, nil
}

func (s *callbackAPIStore) UpdateCallbackEndpoint(_ context.Context, endpoint domain.CallbackEndpoint) (domain.CallbackEndpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.endpoints[endpoint.ID]
	if !ok || existing.TenantID != endpoint.TenantID {
		return domain.CallbackEndpoint{}, pgx.ErrNoRows
	}
	if endpoint.AgentID != nil {
		agent, found := s.agents[*endpoint.AgentID]
		if !found || agent.TenantID != endpoint.TenantID {
			return domain.CallbackEndpoint{}, pgx.ErrNoRows
		}
	}
	endpoint.URL = existing.URL
	endpoint.CreatedAt = existing.CreatedAt
	endpoint.UpdatedAt = s.now.Add(time.Minute)
	s.endpoints[endpoint.ID] = endpoint
	return endpoint, nil
}

func (s *callbackAPIStore) DeleteCallbackEndpoint(_ context.Context, tenantID string, id uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	endpoint, ok := s.endpoints[id]
	if !ok || endpoint.TenantID != tenantID {
		return pgx.ErrNoRows
	}
	delete(s.endpoints, id)
	return nil
}

func (s *callbackAPIStore) ResolveCallbackEndpointForRequest(_ context.Context, tenantID string, agentID uuid.UUID, rawURL string) (uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, endpoint := range s.endpoints {
		if endpoint.TenantID == tenantID && endpoint.Enabled && endpoint.URL == rawURL &&
			(endpoint.AgentID == nil || *endpoint.AgentID == agentID) {
			return endpoint.ID, nil
		}
	}
	return uuid.Nil, store.ErrCallbackEndpointNotRegistered
}

func (s *callbackAPIStore) CreateRequestWithCallbackEndpoint(_ context.Context, tenantID string, agentID uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, _ ...*domain.ModelRef) (domain.Request, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tenantID + "/" + agentID.String() + "/" + requestID
	if existing, ok := s.requests[key]; ok {
		return existing, false, nil
	}
	if callbackURL != nil {
		found := false
		for _, endpoint := range s.endpoints {
			if endpoint.TenantID == tenantID && endpoint.Enabled && endpoint.URL == *callbackURL &&
				(endpoint.AgentID == nil || *endpoint.AgentID == agentID) {
				found = true
				break
			}
		}
		if !found {
			return domain.Request{}, false, store.ErrCallbackEndpointNotRegistered
		}
	}
	request := domain.Request{
		ID: uuid.New(), TenantID: tenantID, AgentID: agentID, RequestID: requestID,
		AggregateID: aggregateID, Prompt: prompt, PromptHash: domain.HashPrompt(prompt),
		Status: "queued", CallbackURL: callbackURL, CreatedAt: s.now, UpdatedAt: s.now,
	}
	s.requests[key] = request
	return request, true, nil
}

func (s *callbackAPIStore) CreateRequestWithBindingWithCallbackEndpoint(_ context.Context, tenantID string, agentID, _ uuid.UUID, requestID, aggregateID, prompt string, callbackURL *string, models ...*domain.ModelRef) (domain.Request, bool, error) {
	return s.CreateRequestWithCallbackEndpoint(context.Background(), tenantID, agentID, requestID, aggregateID, prompt, callbackURL, models...)
}

func newCallbackAPITestEnv(t *testing.T) (*httptest.Server, *callbackAPIStore, *policy.KeyRing, *bytes.Buffer) {
	t.Helper()
	store := newCallbackAPIStore()
	ring, err := policy.ParseKeyRing(strings.Repeat("ab", 32), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	api := API{
		Store: store, AdminToken: strings.Repeat("z", 32), Logger: logger,
		Metrics: metrics.New(), PolicyKeyRing: ring,
	}
	server := httptest.NewServer(api.Router())
	t.Cleanup(server.Close)
	return server, store, ring, &logs
}

func callbackHTTP(t *testing.T, method, url, token string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res.StatusCode, raw
}

func TestCallbackEndpointAdminCRUDValidationRedactionAndEncryption(t *testing.T) {
	server, st, ring, logs := newCallbackAPITestEnv(t)
	base := server.URL + "/admin/v1/tenants/tenant-a/callback-endpoints"
	adminToken := strings.Repeat("z", 32)
	const secret = "CALLBACK_SUPER_SECRET"

	// Admin-only; tenant key is rejected and admin token rejected on tenant API.
	if status, _ := callbackHTTP(t, http.MethodGet, base, "tenant-key-a", nil); status != http.StatusUnauthorized {
		t.Fatalf("tenant token admin list status=%d", status)
	}
	if status, _ := callbackHTTP(t, http.MethodGet, server.URL+"/v1/callback-endpoints", adminToken, nil); status != http.StatusUnauthorized {
		t.Fatalf("admin token tenant list status=%d", status)
	}

	// Missing encryption key: create with secret fails 503.
	noKeyStore := newCallbackAPIStore()
	noKeyServer := httptest.NewServer(API{Store: noKeyStore, AdminToken: adminToken, Metrics: metrics.New()}.Router())
	defer noKeyServer.Close()
	status, raw := callbackHTTP(t, http.MethodPost, noKeyServer.URL+"/admin/v1/tenants/tenant-a/callback-endpoints", adminToken,
		map[string]any{"url": "https://hooks.example.com/cb", "secret": secret})
	if status != http.StatusServiceUnavailable || !strings.Contains(string(raw), "secret encryption unavailable") {
		t.Fatalf("missing key create status=%d raw=%s", status, raw)
	}

	status, raw = callbackHTTP(t, http.MethodPost, base, adminToken,
		map[string]any{"url": "https://hooks.example.com/cb", "secret": secret})
	if status != http.StatusCreated {
		t.Fatalf("create status=%d raw=%s", status, raw)
	}
	for _, forbidden := range []string{secret, `"secret"`, "secretCiphertext", "secretKeyVersion"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("create response leaked %q: %s", forbidden, raw)
		}
	}
	var created struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	ep := created.Endpoint
	if ep.ID == uuid.Nil || ep.TenantID != "tenant-a" || ep.URL != "https://hooks.example.com/cb" ||
		!ep.Enabled || !ep.HasSecret || ep.TimeoutMS != 10000 || len(ep.Events) != 3 {
		t.Fatalf("created endpoint = %+v", ep)
	}
	st.mu.Lock()
	stored := st.endpoints[ep.ID]
	st.mu.Unlock()
	if len(stored.SecretCiphertext) == 0 || strings.Contains(string(stored.SecretCiphertext), secret) {
		t.Fatalf("stored ciphertext insecure: %q", stored.SecretCiphertext)
	}
	if plain, err := ring.Decrypt(stored.SecretCiphertext, stored.SecretKeyVersion); err != nil || string(plain) != secret {
		t.Fatalf("decrypt stored secret = %q err=%v", plain, err)
	}

	// Admin list/get and tenant list redact secrets.
	for _, path := range []string{
		base, base + "/" + ep.ID.String(), server.URL + "/v1/callback-endpoints",
	} {
		token := adminToken
		if !strings.Contains(path, "/admin/v1/") {
			token = "tenant-key-a"
		}
		status, raw := callbackHTTP(t, http.MethodGet, path, token, nil)
		if status != http.StatusOK || strings.Contains(string(raw), secret) ||
			strings.Contains(string(raw), `"secret"`) || strings.Contains(string(raw), "secretCiphertext") {
			t.Fatalf("GET %s status=%d raw=%s", path, status, raw)
		}
	}
	// Cross-tenant GET is 404.
	if status, _ := callbackHTTP(t, http.MethodGet, base+"/"+ep.ID.String(), adminToken, nil); status != http.StatusOK {
		t.Fatalf("get status=%d", status)
	}
	if status, _ := callbackHTTP(t, http.MethodGet, server.URL+"/admin/v1/tenants/tenant-b/callback-endpoints/"+ep.ID.String(), adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant get status=%d", status)
	}
	if status, _ := callbackHTTP(t, http.MethodGet, server.URL+"/admin/v1/tenants/missing/callback-endpoints", adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("unknown tenant list status=%d", status)
	}

	// Create validation cases.
	agent := st.addAgent("tenant-a", "agent-a")
	cases := []struct {
		name string
		body map[string]any
		want int
	}{
		{"missing_url", map[string]any{"secret": "s"}, 400},
		{"http_url", map[string]any{"url": "http://hooks.example.com/cb", "secret": "s"}, 400},
		{"userinfo", map[string]any{"url": "https://u:p@hooks.example.com/cb", "secret": "s"}, 400},
		{"fragment", map[string]any{"url": "https://hooks.example.com/cb#frag", "secret": "s"}, 400},
		{"missing_secret", map[string]any{"url": "https://hooks.example.com/other"}, 400},
		{"null_secret", map[string]any{"url": "https://hooks.example.com/other", "secret": nil}, 400},
		{"empty_secret", map[string]any{"url": "https://hooks.example.com/other", "secret": ""}, 400},
		{"too_long_secret", map[string]any{"url": "https://hooks.example.com/other", "secret": strings.Repeat("s", 513)}, 400},
		{"invalid_secret_type", map[string]any{"url": "https://hooks.example.com/other", "secret": 123}, 400},
		{"invalid_events", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "events": []string{"other"}}, 400},
		{"empty_events", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "events": []string{}}, 400},
		{"invalid_timeout_low", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "timeoutMs": 999}, 400},
		{"invalid_timeout_high", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "timeoutMs": 30001}, 400},
		{"invalid_agent", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "agentId": "not-a-uuid"}, 400},
		{"unknown_field", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "extra": true}, 400},
		{"duplicate", map[string]any{"url": "https://hooks.example.com/cb", "secret": "s"}, 409},
		{"unknown_agent", map[string]any{"url": "https://hooks.example.com/other", "secret": "s", "agentId": uuid.NewString()}, 404},
		{"unknown_tenant", map[string]any{"url": "https://hooks.example.com/other", "secret": "s"}, 404},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			path := base
			if test.name == "unknown_tenant" {
				path = server.URL + "/admin/v1/tenants/missing/callback-endpoints"
			}
			status, raw := callbackHTTP(t, http.MethodPost, path, adminToken, test.body)
			if status != test.want {
				t.Fatalf("%s status=%d want=%d raw=%s", test.name, status, test.want, raw)
			}
		})
	}

	// PATCH preserves secret when omitted, rejects URL clear/empty secret, rotates.
	status, raw = callbackHTTP(t, http.MethodPatch, base+"/"+ep.ID.String(), adminToken,
		map[string]any{"enabled": false, "events": []string{"request.waiting"}, "timeoutMs": 1500, "agentId": agent.ID.String()})
	if status != http.StatusOK {
		t.Fatalf("patch status=%d raw=%s", status, raw)
	}
	st.mu.Lock()
	preserved := st.endpoints[ep.ID]
	st.mu.Unlock()
	if preserved.Enabled || preserved.TimeoutMS != 1500 || len(preserved.Events) != 1 ||
		preserved.Events[0] != "request.waiting" || preserved.AgentID == nil || *preserved.AgentID != agent.ID ||
		!bytes.Equal(preserved.SecretCiphertext, stored.SecretCiphertext) {
		t.Fatalf("patched endpoint = %+v", preserved)
	}
	for _, invalid := range []map[string]any{
		{"url": "https://hooks.example.com/new"}, {"secret": nil}, {"secret": ""},
		{"events": []string{}}, {"timeoutMs": 999}, {"agentId": "bad"}, {"extra": 1},
	} {
		if status, raw := callbackHTTP(t, http.MethodPatch, base+"/"+ep.ID.String(), adminToken, invalid); status != http.StatusBadRequest {
			t.Fatalf("invalid patch %v status=%d raw=%s", invalid, status, raw)
		}
	}
	if status, raw := callbackHTTP(t, http.MethodPatch, base+"/"+ep.ID.String(), adminToken,
		map[string]any{"secret": "ROTATED_SECRET", "agentId": nil}); status != http.StatusOK ||
		strings.Contains(string(raw), "ROTATED_SECRET") {
		t.Fatalf("rotate secret status=%d raw=%s", status, raw)
	}
	st.mu.Lock()
	rotated := st.endpoints[ep.ID]
	st.mu.Unlock()
	if rotated.AgentID != nil || bytes.Equal(rotated.SecretCiphertext, stored.SecretCiphertext) {
		t.Fatalf("rotated = %+v", rotated)
	}
	if plain, err := ring.Decrypt(rotated.SecretCiphertext, rotated.SecretKeyVersion); err != nil || string(plain) != "ROTATED_SECRET" {
		t.Fatalf("decrypt rotated = %q err=%v", plain, err)
	}

	// Delete returns 204 then 404.
	if status, _ := callbackHTTP(t, http.MethodDelete, base+"/"+ep.ID.String(), adminToken, nil); status != http.StatusNoContent {
		t.Fatalf("delete status=%d", status)
	}
	if status, _ := callbackHTTP(t, http.MethodGet, base+"/"+ep.ID.String(), adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("get after delete status=%d", status)
	}
	if strings.Contains(logs.String(), secret) || strings.Contains(logs.String(), "ROTATED_SECRET") {
		t.Fatalf("audit log leaked secret: %s", logs.String())
	}
}

func TestCallbackEndpointTestSignsEventAndReportsSafeErrors(t *testing.T) {
	_, st, _, _ := newCallbackAPITestEnv(t)
	adminToken := strings.Repeat("z", 32)
	const secret = "CALLBACK_TEST_SECRET"
	var gotHeaders http.Header
	var gotBody []byte
	stub := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer stub.Close()
	api := API{
		Store: st, AdminToken: adminToken, Metrics: metrics.New(),
		PolicyKeyRing: mustTestKeyRing(t), CallbackHTTPClient: stub.Client(), Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}
	apiServer := httptest.NewServer(api.Router())
	defer apiServer.Close()
	base := apiServer.URL + "/admin/v1/tenants/tenant-a/callback-endpoints"

	status, raw := callbackHTTP(t, http.MethodPost, base, adminToken,
		map[string]any{"url": stub.URL, "secret": secret})
	if status != http.StatusCreated {
		t.Fatalf("create status=%d raw=%s", status, raw)
	}
	var created struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatal(err)
	}
	status, raw = callbackHTTP(t, http.MethodPost, base+"/"+created.Endpoint.ID.String()+"/test", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) ||
		!strings.Contains(string(raw), `"statusCode":202`) {
		t.Fatalf("test status=%d raw=%s", status, raw)
	}
	if gotHeaders.Get(callback.EventHeader) != callback.EventTest ||
		gotHeaders.Get(callback.DeliveryHeader) == "" ||
		gotHeaders.Get(callback.EndpointIDHeader) != created.Endpoint.ID.String() ||
		gotHeaders.Get(callback.TimestampHeader) == "" ||
		!callback.VerifySignature([]byte(secret), gotHeaders.Get(callback.TimestampHeader), gotBody, gotHeaders.Get(callback.SignatureHeader)) {
		t.Fatalf("signed headers = %v body=%s", gotHeaders, gotBody)
	}
	var payload map[string]any
	if err := json.Unmarshal(gotBody, &payload); err != nil || payload["event"] != callback.EventTest ||
		payload["id"] != gotHeaders.Get(callback.DeliveryHeader) || payload["attempt"] != float64(1) {
		t.Fatalf("test payload = %s err=%v", gotBody, err)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatalf("test response leaked secret: %s", raw)
	}

	// No key ring -> 200 secret_unavailable.
	noKey := httptest.NewServer(API{Store: st, AdminToken: adminToken, Metrics: metrics.New(), CallbackHTTPClient: stub.Client()}.Router())
	defer noKey.Close()
	status, raw = callbackHTTP(t, http.MethodPost, noKey.URL+"/admin/v1/tenants/tenant-a/callback-endpoints/"+created.Endpoint.ID.String()+"/test", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"error":"secret_unavailable"`) {
		t.Fatalf("secret unavailable test status=%d raw=%s", status, raw)
	}

	// Default guarded client blocks loopback (no allowlist).
	guarded := httptest.NewServer(API{Store: st, AdminToken: adminToken, Metrics: metrics.New(), PolicyKeyRing: mustTestKeyRing(t)}.Router())
	defer guarded.Close()
	status, raw = callbackHTTP(t, http.MethodPost, guarded.URL+"/admin/v1/tenants/tenant-a/callback-endpoints/"+created.Endpoint.ID.String()+"/test", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"error":"blocked"`) {
		t.Fatalf("blocked test status=%d raw=%s", status, raw)
	}

	// Non-2xx returns low-cardinality http_status + statusCode.
	errorStub := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer errorStub.Close()
	status, raw = callbackHTTP(t, http.MethodPost, base, adminToken,
		map[string]any{"url": errorStub.URL, "secret": secret})
	if status != http.StatusCreated {
		t.Fatalf("create error stub status=%d raw=%s", status, raw)
	}
	var errorEndpoint struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	_ = json.Unmarshal(raw, &errorEndpoint)
	errorAPI := httptest.NewServer(API{
		Store: st, AdminToken: adminToken, Metrics: metrics.New(),
		PolicyKeyRing: mustTestKeyRing(t), CallbackHTTPClient: errorStub.Client(),
	}.Router())
	defer errorAPI.Close()
	status, raw = callbackHTTP(t, http.MethodPost,
		errorAPI.URL+"/admin/v1/tenants/tenant-a/callback-endpoints/"+errorEndpoint.Endpoint.ID.String()+"/test", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"error":"http_status"`) ||
		!strings.Contains(string(raw), `"statusCode":500`) {
		t.Fatalf("error test status=%d raw=%s", status, raw)
	}
}

func TestSubmitCallbackURLValidationReplayAndEcho(t *testing.T) {
	server, st, _, _ := newCallbackAPITestEnv(t)
	adminToken := strings.Repeat("z", 32)
	agent := st.addAgent("tenant-a", "agent-a")
	otherAgent := st.addAgent("tenant-a", "agent-b")
	base := server.URL + "/admin/v1/tenants/tenant-a/callback-endpoints"

	status, raw := callbackHTTP(t, http.MethodPost, base, adminToken,
		map[string]any{"url": "https://hooks.example.com/cb", "secret": "s", "agentId": agent.ID.String()})
	if status != http.StatusCreated {
		t.Fatalf("create endpoint status=%d raw=%s", status, raw)
	}
	submit := func(agentID uuid.UUID, body map[string]any) (int, map[string]any) {
		t.Helper()
		status, raw := callbackHTTP(t, http.MethodPost, server.URL+"/v1/agents/"+agentID.String()+"/requests", "tenant-key-a", body)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		return status, decoded
	}

	status, decoded := submit(agent.ID, map[string]any{
		"requestId": "r1", "prompt": "hello", "callbackUrl": "https://hooks.example.com/cb",
	})
	if status != http.StatusAccepted || decoded["created"] != true {
		t.Fatalf("submit matched status=%d body=%v", status, decoded)
	}
	request := decoded["request"].(map[string]any)
	if request["callbackUrl"] != "https://hooks.example.com/cb" {
		t.Fatalf("submit echo = %v", request)
	}
	// Idempotent replay ignores later callbackUrl and keeps first echo.
	status, decoded = submit(agent.ID, map[string]any{
		"requestId": "r1", "prompt": "hello", "callbackUrl": "https://unregistered.example.com/cb",
	})
	if status != http.StatusAccepted || decoded["created"] != false {
		t.Fatalf("replay status=%d body=%v", status, decoded)
	}
	if decoded["request"].(map[string]any)["callbackUrl"] != "https://hooks.example.com/cb" {
		t.Fatalf("replay overwrote echo = %v", decoded)
	}

	// Unknown, wrong-agent (scoped endpoint), and disabled endpoints are 400.
	for name, testAgent := range map[string]uuid.UUID{
		"unknown":     agent.ID,
		"wrong_agent": otherAgent.ID,
	} {
		rawURL := "https://hooks.example.com/cb"
		if name == "unknown" {
			rawURL = "https://hooks.example.com/missing"
		}
		status, decoded := submit(testAgent, map[string]any{"prompt": "hello", "callbackUrl": rawURL})
		if status != http.StatusBadRequest || decoded["error"] != "callback endpoint not registered" {
			t.Fatalf("%s status=%d body=%v", name, status, decoded)
		}
	}
	// Disable endpoint then match fails.
	status, raw = callbackHTTP(t, http.MethodPost, base, adminToken,
		map[string]any{"url": "https://hooks.example.com/disabled", "secret": "s"})
	if status != http.StatusCreated {
		t.Fatalf("create disabled status=%d raw=%s", status, raw)
	}
	var disabled struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	_ = json.Unmarshal(raw, &disabled)
	status, _ = callbackHTTP(t, http.MethodPatch, base+"/"+disabled.Endpoint.ID.String(), adminToken,
		map[string]any{"enabled": false})
	if status != http.StatusOK {
		t.Fatalf("disable status=%d", status)
	}
	status, decoded = submit(agent.ID, map[string]any{"prompt": "hello", "callbackUrl": "https://hooks.example.com/disabled"})
	if status != http.StatusBadRequest || decoded["error"] != "callback endpoint not registered" {
		t.Fatalf("disabled status=%d body=%v", status, decoded)
	}
	// Tenant GET is tenant-scoped and safe.
	status, raw = callbackHTTP(t, http.MethodGet, server.URL+"/v1/callback-endpoints", "tenant-key-b", nil)
	if status != http.StatusOK || strings.Contains(string(raw), "hooks.example.com") {
		t.Fatalf("tenant-b list status=%d raw=%s", status, raw)
	}
}

func mustTestKeyRing(t *testing.T) *policy.KeyRing {
	t.Helper()
	ring, err := policy.ParseKeyRing(strings.Repeat("cd", 32), "", 1)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}
