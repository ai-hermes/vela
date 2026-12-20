package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type rateLimitStore struct {
	RequestStore
	agents map[string][]domain.Agent
}

func (s *rateLimitStore) Authenticate(_ context.Context, token string) (string, error) {
	switch token {
	case "tenant-a-token":
		return "tenant-a", nil
	case "tenant-b-token":
		return "tenant-b", nil
	default:
		return "", pgx.ErrNoRows
	}
}

func (s *rateLimitStore) ListAgents(_ context.Context, tenantID string) ([]domain.Agent, error) {
	return s.agents[tenantID], nil
}

func (s *rateLimitStore) ListTenants(context.Context) ([]domain.Tenant, error) {
	return []domain.Tenant{}, nil
}

func rateLimitRequest(t *testing.T, method, url, token string, headers map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, res.Header, body
}

func TestRateLimiterTokenBucketAndRefill(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	limiter := NewRateLimiter(2, 2)
	limiter.now = func() time.Time { return now }

	first := limiter.Allow("tenant-a")
	second := limiter.Allow("tenant-a")
	if !first.Allowed || !second.Allowed {
		t.Fatalf("initial burst denied: %#v %#v", first, second)
	}
	if first.Remaining != 1 || second.Remaining != 0 || second.Limit != 2 {
		t.Fatalf("unexpected remaining: %#v %#v", first, second)
	}
	denied := limiter.Allow("tenant-a")
	if denied.Allowed || denied.RetryAfterSeconds != 1 || denied.Remaining != 0 {
		t.Fatalf("expected denial after burst: %#v", denied)
	}
	// Independent identity is unaffected.
	other := limiter.Allow("tenant-b")
	if !other.Allowed {
		t.Fatalf("tenant-b should have its own bucket: %#v", other)
	}
	// Half a second at 2 rps refills one token.
	now = now.Add(500 * time.Millisecond)
	refilled := limiter.Allow("tenant-a")
	if !refilled.Allowed {
		t.Fatalf("expected refill after 500ms: %#v", refilled)
	}
	// Another immediate call is denied again.
	if next := limiter.Allow("tenant-a"); next.Allowed {
		t.Fatalf("expected denial after consuming refilled token: %#v", next)
	}
}

func TestRateLimiterDefaultBurstAndCleanup(t *testing.T) {
	if NewRateLimiter(0, 10) != nil {
		t.Fatal("rps 0 must disable the limiter")
	}
	limiter := NewRateLimiter(3, 0)
	if limiter.burst != 6 {
		t.Fatalf("default burst = %d, want 6", limiter.burst)
	}
	if NewRateLimiter(1, -5).burst != 2 {
		t.Fatalf("negative burst should fall back to rps*2")
	}
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	limiter.now = func() time.Time { return now }
	limiter.idleTTL = time.Minute
	limiter.maxBuckets = 4
	for _, key := range []string{"a", "b", "c", "d"} {
		limiter.Allow(key)
	}
	if len(limiter.buckets) != 4 {
		t.Fatalf("buckets = %d", len(limiter.buckets))
	}
	now = now.Add(2 * time.Minute)
	limiter.Allow("e")
	if len(limiter.buckets) != 1 {
		t.Fatalf("idle buckets were not cleaned up: %d", len(limiter.buckets))
	}
	// Exceeding maxBuckets evicts the oldest entries.
	limiter.now = func() time.Time { return now }
	limiter.lastCleanup = now
	for i := 0; i < 10; i++ {
		limiter.now = func() time.Time { return now.Add(time.Duration(i) * time.Millisecond) }
		limiter.Allow("k" + strconv.Itoa(i))
	}
	if len(limiter.buckets) > 4 {
		t.Fatalf("bucket map exceeded cap: %d", len(limiter.buckets))
	}
}

func TestRateLimitMiddlewareTenantAndAdminBuckets(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{
		"tenant-a": {{ID: uuid.New(), TenantID: "tenant-a", Name: "a"}},
		"tenant-b": {{ID: uuid.New(), TenantID: "tenant-b", Name: "b"}},
	}}
	server := httptest.NewServer(API{
		Store: store, AdminToken: "admin-token-32-characters-long",
		RateLimitRPS: 1, RateLimitBurst: 2,
	}.Router())
	defer server.Close()

	// tenant-a consumes both tokens, third call is limited.
	for i := 0; i < 2; i++ {
		status, headers, _ := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil)
		if status != http.StatusOK {
			t.Fatalf("tenant-a call %d status = %d", i, status)
		}
		if headers.Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("missing X-RateLimit-Limit: %v", headers)
		}
	}
	status, headers, body := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil)
	if status != http.StatusTooManyRequests {
		t.Fatalf("tenant-a limited status = %d body=%s", status, body)
	}
	if headers.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", headers.Get("Retry-After"))
	}
	var errorBody map[string]string
	if err := json.Unmarshal(body, &errorBody); err != nil || errorBody["error"] != "rate limit exceeded" {
		t.Fatalf("unexpected 429 body: %s", body)
	}

	// tenant-b has its own bucket.
	if status, _, _ := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-b-token", nil); status != http.StatusOK {
		t.Fatalf("tenant-b status = %d", status)
	}

	// Admin bucket is independent from tenant buckets.
	for i := 0; i < 2; i++ {
		status, _, body := rateLimitRequest(t, http.MethodGet, server.URL+"/admin/v1/tenants", "admin-token-32-characters-long", nil)
		if status != http.StatusOK {
			t.Fatalf("admin call %d status = %d body=%s", i, status, body)
		}
	}
	status, headers, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/admin/v1/tenants", "admin-token-32-characters-long", nil)
	if status != http.StatusTooManyRequests || headers.Get("Retry-After") != "1" {
		t.Fatalf("admin limited status=%d retry=%q", status, headers.Get("Retry-After"))
	}

	// Unauthorized requests return 401, not 429, even when the tenant bucket
	// is exhausted, and never consume a bucket.
	status, _, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "unknown-token", nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("invalid token status = %d, want 401", status)
	}
	status, _, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/admin/v1/tenants", "wrong-admin-token", nil)
	if status != http.StatusUnauthorized {
		t.Fatalf("invalid admin token status = %d, want 401", status)
	}
	// Still limited with valid credentials.
	status, _, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil)
	if status != http.StatusTooManyRequests {
		t.Fatalf("tenant-a status after 401 = %d, want 429", status)
	}
}

func TestRateLimitExcludedEndpoints(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	server := httptest.NewServer(API{
		Store: store, AdminToken: "admin-token-32-characters-long",
		RateLimitRPS: 1, RateLimitBurst: 1,
	}.Router())
	defer server.Close()

	// Exhaust tenant bucket first.
	if status, _, _ := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil); status != http.StatusOK {
		t.Fatalf("initial tenant call status = %d", status)
	}
	if status, _, _ := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil); status != http.StatusTooManyRequests {
		t.Fatalf("tenant call should be limited")
	}
	for _, path := range []string{"/healthz", "/openapi.yaml", "/auth/session", "/metrics"} {
		for i := 0; i < 3; i++ {
			status, _, body := rateLimitRequest(t, http.MethodGet, server.URL+path, "", nil)
			if status == http.StatusTooManyRequests {
				t.Fatalf("%s must not be rate limited: %d body=%s", path, status, body)
			}
			if path == "/healthz" && status != http.StatusOK {
				t.Fatalf("/healthz status = %d", status)
			}
			if path == "/openapi.yaml" && status != http.StatusOK {
				t.Fatalf("/openapi.yaml status = %d", status)
			}
			if path == "/auth/session" && status != http.StatusOK {
				t.Fatalf("/auth/session status = %d", status)
			}
		}
	}
	// Admin login is not rate limited either.
	if status, _, _ := rateLimitRequest(t, http.MethodPost, server.URL+"/auth/admin/login", "", nil); status == http.StatusTooManyRequests {
		t.Fatal("admin login must not be rate limited")
	}
}

func TestRateLimitDisabledByDefault(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	server := httptest.NewServer(API{Store: store}.Router())
	defer server.Close()
	for i := 0; i < 10; i++ {
		status, headers, body := rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil)
		if status != http.StatusOK {
			t.Fatalf("call %d status = %d body=%s", i, status, body)
		}
		if headers.Get("X-RateLimit-Limit") != "" || headers.Get("Retry-After") != "" {
			t.Fatalf("rate limit headers present when disabled: %v", headers)
		}
	}
}

func TestAuthRateLimitPerClientIP(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	server := httptest.NewServer(API{Store: store, AuthRateLimiter: NewRateLimiter(1, 1)}.Router())
	defer server.Close()

	// First request from one client IP is admitted and reports the bucket.
	status, headers, _ := rateLimitRequest(t, http.MethodGet, server.URL+"/auth/session", "",
		map[string]string{"X-Forwarded-For": "203.0.113.10"})
	if status != http.StatusOK {
		t.Fatalf("first auth request status = %d", status)
	}
	if headers.Get("X-RateLimit-Limit") != "1" || headers.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("missing rate limit headers: %v", headers)
	}

	// Second request from the same client IP is throttled.
	status, headers, body := rateLimitRequest(t, http.MethodGet, server.URL+"/auth/session", "",
		map[string]string{"X-Forwarded-For": "203.0.113.10"})
	if status != http.StatusTooManyRequests {
		t.Fatalf("second auth request status = %d, want 429 (body=%s)", status, body)
	}
	if headers.Get("Retry-After") == "" || headers.Get("X-RateLimit-Limit") != "1" {
		t.Fatalf("missing 429 headers: %v", headers)
	}

	// A different client IP has its own bucket.
	status, _, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/auth/session", "",
		map[string]string{"X-Forwarded-For": "203.0.113.11"})
	if status != http.StatusOK {
		t.Fatalf("different client IP status = %d, want 200", status)
	}

	// Exhausting the auth bucket must not consume the tenant bucket.
	status, _, _ = rateLimitRequest(t, http.MethodGet, server.URL+"/v1/agents", "tenant-a-token", nil)
	if status != http.StatusOK {
		t.Fatalf("tenant call status = %d, want 200", status)
	}
}

func TestAuthRateLimitDisabledDoesNotBlock(t *testing.T) {
	server := httptest.NewServer(API{Store: &rateLimitStore{}}.Router())
	defer server.Close()
	for i := 0; i < 5; i++ {
		status, headers, body := rateLimitRequest(t, http.MethodPost, server.URL+"/auth/logout", "",
			map[string]string{"X-Forwarded-For": "203.0.113.10"})
		if status != http.StatusNoContent {
			t.Fatalf("logout %d status = %d body=%s", i, status, body)
		}
		if headers.Get("X-RateLimit-Limit") != "" {
			t.Fatalf("rate limit headers present when auth limiting disabled: %v", headers)
		}
	}
}
