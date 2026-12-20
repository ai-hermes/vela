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

// serveEngine drives the handler directly so tests control RemoteAddr (the
// direct peer) independently from any X-Forwarded-For header.
func serveEngine(t *testing.T, handler http.Handler, method, path, remoteAddr string, headers map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.RemoteAddr = remoteAddr
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	res := rec.Result()
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, res.Header, body
}

func TestAuthRateLimitLoginPerClientIP(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	handler := API{Store: store, AuthRateLimiter: NewRateLimiter(1, 1)}.Router()

	// First login attempt from one direct peer is admitted (the body is
	// malformed, so 400) and reports the login bucket.
	status, headers, _ := serveEngine(t, handler, http.MethodPost, "/auth/tenant/login", "203.0.113.10:4000", nil)
	if status == http.StatusTooManyRequests {
		t.Fatalf("first login attempt was rate limited: %d", status)
	}
	if headers.Get("X-RateLimit-Limit") != "1" || headers.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("missing rate limit headers: %v", headers)
	}

	// Second attempt from the same peer is throttled.
	status, headers, body := serveEngine(t, handler, http.MethodPost, "/auth/tenant/login", "203.0.113.10:4001", nil)
	if status != http.StatusTooManyRequests {
		t.Fatalf("second login attempt status = %d, want 429 (body=%s)", status, body)
	}
	if headers.Get("Retry-After") == "" || headers.Get("X-RateLimit-Limit") != "1" {
		t.Fatalf("missing 429 headers: %v", headers)
	}

	// A different direct peer has its own bucket.
	status, _, _ = serveEngine(t, handler, http.MethodPost, "/auth/tenant/login", "203.0.113.11:4000", nil)
	if status == http.StatusTooManyRequests {
		t.Fatalf("different peer status = %d, want not 429", status)
	}

	// Exhausting the login bucket must not consume the tenant bucket.
	if status, _, _ := serveEngine(t, handler, http.MethodGet, "/v1/agents", "203.0.113.10:4002",
		map[string]string{"Authorization": "Bearer tenant-a-token"}); status != http.StatusOK {
		t.Fatalf("tenant call status = %d, want 200", status)
	}
}

func TestAuthSessionRateLimitSeparateFromLoginBucket(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	// Only the login bucket is configured: opening a session many times must
	// never exhaust it, while credential attempts stay throttled.
	handler := API{Store: store, AuthRateLimiter: NewRateLimiter(1, 1)}.Router()
	peer := "198.51.100.7:1234"

	for i := 0; i < 20; i++ {
		status, headers, body := serveEngine(t, handler, http.MethodGet, "/auth/session", peer, nil)
		if status != http.StatusOK {
			t.Fatalf("session call %d status = %d body=%s", i, status, body)
		}
		if headers.Get("X-RateLimit-Limit") != "" {
			t.Fatalf("session must not be limited by the login bucket: %v", headers)
		}
	}

	// The login bucket was untouched by the session traffic.
	if status, _, _ := serveEngine(t, handler, http.MethodPost, "/auth/tenant/login", peer, nil); status == http.StatusTooManyRequests {
		t.Fatal("first login attempt consumed by session traffic")
	}
	if status, _, _ := serveEngine(t, handler, http.MethodPost, "/auth/tenant/login", peer, nil); status != http.StatusTooManyRequests {
		t.Fatalf("second login attempt status = %d, want 429", status)
	}
}

func TestAuthSessionRateLimitPerClientIP(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	handler := API{Store: store, AuthSessionRateLimiter: NewRateLimiter(1, 1)}.Router()

	status, headers, body := serveEngine(t, handler, http.MethodGet, "/auth/session", "203.0.113.20:5000", nil)
	if status != http.StatusOK {
		t.Fatalf("first session status = %d body=%s", status, body)
	}
	if headers.Get("X-RateLimit-Limit") != "1" || headers.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("missing session rate limit headers: %v", headers)
	}

	status, headers, body = serveEngine(t, handler, http.MethodGet, "/auth/session", "203.0.113.20:5001", nil)
	if status != http.StatusTooManyRequests {
		t.Fatalf("second session status = %d, want 429 (body=%s)", status, body)
	}
	if headers.Get("Retry-After") == "" {
		t.Fatalf("missing Retry-After: %v", headers)
	}

	// A different peer keeps its own session bucket.
	if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", "203.0.113.21:5000", nil); status != http.StatusOK {
		t.Fatalf("different peer session status = %d, want 200", status)
	}
}

func TestAuthSessionRateLimitDisabledDoesNotBlock(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	handler := API{Store: store}.Router()
	for i := 0; i < 5; i++ {
		status, headers, body := serveEngine(t, handler, http.MethodGet, "/auth/session", "203.0.113.30:6000", nil)
		if status != http.StatusOK {
			t.Fatalf("session %d status = %d body=%s", i, status, body)
		}
		if headers.Get("X-RateLimit-Limit") != "" {
			t.Fatalf("rate limit headers present when session limiting disabled: %v", headers)
		}
	}
}

func TestTrustedProxiesIgnoreForwardedForWhenUnset(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	handler := API{Store: store, AuthSessionRateLimiter: NewRateLimiter(1, 1)}.Router()
	peer := "203.0.113.50:4000"

	// Two different spoofed XFF values from the same peer share one bucket
	// because no proxy is trusted: XFF must not be honored.
	if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
		map[string]string{"X-Forwarded-For": "10.0.0.1"}); status != http.StatusOK {
		t.Fatalf("first spoofed request status = %d", status)
	}
	if status, _, body := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
		map[string]string{"X-Forwarded-For": "10.0.0.2"}); status != http.StatusTooManyRequests {
		t.Fatalf("second spoofed request status = %d, want 429 (body=%s)", status, body)
	}
}

func TestTrustedProxiesHonorForwardedForWhenConfigured(t *testing.T) {
	store := &rateLimitStore{agents: map[string][]domain.Agent{}}
	newHandler := func(trusted []string) http.Handler {
		return API{Store: store, AuthSessionRateLimiter: NewRateLimiter(1, 1), TrustedProxies: trusted}.Router()
	}

	t.Run("ip", func(t *testing.T) {
		handler := newHandler([]string{"203.0.113.9"})
		peer := "203.0.113.9:4000"
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "10.0.0.1"}); status != http.StatusOK {
			t.Fatalf("xff 10.0.0.1 status = %d", status)
		}
		// A different forwarded client from the same trusted proxy has its own bucket.
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "10.0.0.2"}); status != http.StatusOK {
			t.Fatalf("xff 10.0.0.2 status = %d, want 200", status)
		}
		// Repeating one forwarded client is throttled.
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "10.0.0.1"}); status != http.StatusTooManyRequests {
			t.Fatalf("repeated xff status = %d, want 429", status)
		}
	})

	t.Run("cidr", func(t *testing.T) {
		handler := newHandler([]string{"10.0.0.0/8"})
		peer := "10.9.8.7:4000"
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "1.1.1.1"}); status != http.StatusOK {
			t.Fatalf("cidr xff 1.1.1.1 status = %d", status)
		}
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "2.2.2.2"}); status != http.StatusOK {
			t.Fatalf("cidr xff 2.2.2.2 status = %d, want 200", status)
		}
		if status, _, _ := serveEngine(t, handler, http.MethodGet, "/auth/session", peer,
			map[string]string{"X-Forwarded-For": "1.1.1.1"}); status != http.StatusTooManyRequests {
			t.Fatalf("cidr repeated xff status = %d, want 429", status)
		}
	})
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
