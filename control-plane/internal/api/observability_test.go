package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
)

type observabilityStore struct {
	RequestStore
	request domain.Request
}

func (s *observabilityStore) Authenticate(context.Context, string) (string, error) {
	return "acme", nil
}

func (s *observabilityStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	if s.request.ID == id && s.request.TenantID == tenantID {
		return s.request, nil
	}
	return domain.Request{}, errors.New("request not found")
}

func (s *observabilityStore) CreateTenant(context.Context, string) error { return nil }

func (s *observabilityStore) IssueKey(_ context.Context, tenantID string) (domain.APIKey, error) {
	return domain.APIKey{ID: uuid.New(), TenantID: tenantID, Key: "secret-issued-api-key"}, nil
}

func (s *observabilityStore) RevokeKey(context.Context, string, uuid.UUID) error { return nil }

func (s *observabilityStore) RegisterAgent(_ context.Context, tenantID string, registration domain.Registration, binding domain.Binding) (domain.RegisteredAgent, error) {
	return domain.RegisteredAgent{
		Agent: domain.Agent{
			ID: uuid.New(), TenantID: tenantID, Name: registration.Name, Enabled: true,
			IsolationPolicy: registration.IsolationPolicy,
		},
		Binding: binding,
	}, nil
}

func (s *observabilityStore) SetAgentEnabled(_ context.Context, tenantID string, id uuid.UUID, enabled bool) (domain.Agent, error) {
	return domain.Agent{ID: id, TenantID: tenantID, Enabled: enabled}, nil
}

type observabilityProber struct{}

func (observabilityProber) Probe(_ context.Context, registration domain.Registration) (domain.Binding, error) {
	return domain.Binding{
		ID: uuid.New(), ClusterID: registration.ClusterID, Atespace: registration.Atespace,
		ActorName: registration.ActorName, ActorUID: "uid-1", HarnessID: "harness-1",
		CredentialRef: registration.CredentialRef,
	}, nil
}

func TestMetricsEndpointAndRouteNormalization(t *testing.T) {
	m := metrics.New()
	store := &observabilityStore{}
	server := httptest.NewServer(API{Store: store, Metrics: m}.Router())
	defer server.Close()

	res, err := http.Get(server.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	id := uuid.NewString()
	req, err := http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+id, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tenant-token")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	res, err = http.Get(server.URL + "/unmatched/" + id)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()

	res, err = http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var body bytes.Buffer
	_, _ = body.ReadFrom(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", res.StatusCode)
	}
	text := body.String()
	for _, want := range []string{
		"vela_http_requests_total",
		"vela_http_request_duration_seconds",
		"vela_sse_connections_active",
		`route="/v1/requests/:id"`,
		`route="unmatched"`,
		`route="/healthz"`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("/metrics output missing %q", want)
		}
	}
	if strings.Contains(text, id) {
		t.Fatal("raw UUID leaked into /metrics output")
	}
	if strings.Contains(text, "tenant-token") {
		t.Fatal("bearer token leaked into /metrics output")
	}
}

func TestMetricsEndpointDisabled(t *testing.T) {
	server := httptest.NewServer(API{Store: &observabilityStore{}, MetricsDisabled: true}.Router())
	defer server.Close()
	res, err := http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("disabled /metrics status = %d, want 404", res.StatusCode)
	}
}

func TestSSEActiveGaugeReturnsToBaseline(t *testing.T) {
	m := metrics.New()
	id := uuid.New()
	store := &observabilityStore{request: domain.Request{
		ID: id, TenantID: "acme", Status: "completed", UpdatedAt: time.Now(),
	}}
	server := httptest.NewServer(API{Store: store, Metrics: m}.Router())
	defer server.Close()
	req, err := http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+id.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tenant-token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	// Closing the client response only cancels the request context; the
	// handler goroutine decrements the gauge via defer when it returns. Poll
	// briefly instead of racing that cleanup on the very next line.
	deadline := time.Now().Add(2 * time.Second)
	for {
		families, err := m.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		found := false
		got := 0.0
		for _, family := range families {
			if family.GetName() != "vela_sse_connections_active" {
				continue
			}
			found = true
			if len(family.GetMetric()) > 0 {
				got = family.GetMetric()[0].GetGauge().GetValue()
			}
		}
		if !found {
			t.Fatal("vela_sse_connections_active not registered")
		}
		if got == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("SSE active gauge after stream ended = %v, want 0", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAdminMutationsEmitAuditWithoutSecrets(t *testing.T) {
	const adminToken = "admin-token-0123456789abcdef0123456789"
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	store := &observabilityStore{}
	server := httptest.NewServer(API{
		Store: store, AdminToken: adminToken, Prober: observabilityProber{},
		Logger: logger, Metrics: metrics.New(),
	}.Router())
	defer server.Close()

	do := func(method, path, token string, payload any, wantStatus int) string {
		t.Helper()
		var reader *bytes.Reader
		if payload != nil {
			raw, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(raw)
		} else {
			reader = bytes.NewReader(nil)
		}
		req, err := http.NewRequest(method, server.URL+path, reader)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var out bytes.Buffer
		_, _ = out.ReadFrom(res.Body)
		if res.StatusCode != wantStatus {
			t.Fatalf("%s %s status=%d body=%s want=%d", method, path, res.StatusCode, out.String(), wantStatus)
		}
		return out.String()
	}

	do(http.MethodPost, "/admin/v1/tenants", adminToken, map[string]string{"id": "acme"}, http.StatusCreated)
	issued := do(http.MethodPost, "/admin/v1/tenants/acme/api-keys", adminToken, nil, http.StatusCreated)
	var issuedKey domain.APIKey
	if err := json.Unmarshal([]byte(issued), &issuedKey); err != nil {
		t.Fatal(err)
	}
	do(http.MethodDelete, "/admin/v1/tenants/acme/api-keys/"+issuedKey.ID.String(), adminToken, nil, http.StatusNoContent)
	registered := do(http.MethodPost, "/admin/v1/tenants/acme/agents", adminToken, map[string]any{
		"name": "agent-a", "clusterId": "substrate", "atespace": "test",
		"actorName": "agent-a-actor", "credentialRef": "vela", "isolationPolicy": "shared",
	}, http.StatusCreated)
	var registeredAgent domain.RegisteredAgent
	if err := json.Unmarshal([]byte(registered), &registeredAgent); err != nil {
		t.Fatal(err)
	}
	agentPath := "/admin/v1/tenants/acme/agents/" + registeredAgent.Agent.ID.String()
	do(http.MethodPatch, agentPath, adminToken, map[string]any{"enabled": false}, http.StatusOK)
	do(http.MethodPatch, agentPath, adminToken, map[string]any{"enabled": true}, http.StatusOK)
	// Unauthorized admin request must emit auth.denied without the token.
	do(http.MethodGet, "/admin/v1/tenants", "wrong-token-value", nil, http.StatusUnauthorized)

	events := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(logBuffer.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		if entry["audit"] != true {
			continue
		}
		event, _ := entry["audit_event"].(string)
		result, _ := entry["audit_result"].(string)
		events[event] = result
	}
	for event, result := range map[string]string{
		"tenant.create":  "success",
		"api_key.issue":  "success",
		"api_key.revoke": "success",
		"agent.register": "success",
		"agent.enable":   "success",
		"agent.disable":  "success",
		"auth.denied":    "denied",
	} {
		if got, ok := events[event]; !ok || got != result {
			t.Errorf("audit event %s = %q (present=%v), want %q", event, got, ok, result)
		}
	}
	logs := logBuffer.String()
	for _, secret := range []string{adminToken, "secret-issued-api-key", "wrong-token-value"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("audit logs leaked secret %q", secret)
		}
	}
	if strings.Contains(logs, "Bearer") {
		t.Fatal("audit logs leaked Authorization header")
	}
}
