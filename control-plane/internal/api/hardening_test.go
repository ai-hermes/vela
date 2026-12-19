package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func assertSecurityHeaders(t *testing.T, headers http.Header) {
	t.Helper()
	for name, want := range map[string]string{
		"X-Content-Type-Options":  "nosniff",
		"X-Frame-Options":         "DENY",
		"Referrer-Policy":         "no-referrer",
		"Content-Security-Policy": "frame-ancestors 'none'",
	} {
		if got := headers.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if headers.Get("X-Request-Id") == "" {
		t.Error("missing X-Request-Id")
	}
}

func TestHardeningHeadersAndRequestID(t *testing.T) {
	server := httptest.NewServer(API{}.Router())
	defer server.Close()

	res, err := http.Get(server.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/healthz status = %d", res.StatusCode)
	}
	assertSecurityHeaders(t, res.Header)
	if _, err := uuid.Parse(res.Header.Get("X-Request-Id")); err != nil {
		t.Fatalf("generated X-Request-Id is not a UUID: %q", res.Header.Get("X-Request-Id"))
	}

	// Valid provided request ID is echoed.
	req, _ := http.NewRequest(http.MethodGet, server.URL+"/healthz", nil)
	req.Header.Set("X-Request-Id", "client-request-42")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if got := res.Header.Get("X-Request-Id"); got != "client-request-42" {
		t.Fatalf("X-Request-Id = %q, want echoed", got)
	}

	// Invalid provided IDs (spaces, too long) are replaced.
	for _, invalid := range []string{"has space", strings.Repeat("a", 129)} {
		req, _ := http.NewRequest(http.MethodGet, server.URL+"/healthz", nil)
		req.Header.Set("X-Request-Id", invalid)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		got := res.Header.Get("X-Request-Id")
		if got == invalid || got == "" {
			t.Fatalf("invalid request id %q was not replaced: %q", invalid, got)
		}
	}
	// Control characters and empty values are rejected by validation.
	for _, invalid := range []string{"", "line\nbreak", "tab\there", "del\x7f", "\x00"} {
		if validRequestID(invalid) {
			t.Fatalf("request id %q should be invalid", invalid)
		}
	}
	if !validRequestID(strings.Repeat("a", 128)) {
		t.Fatal("128-character request id should be valid")
	}
}

func TestHardeningNotFoundAndMethodNotAllowed(t *testing.T) {
	server := httptest.NewServer(API{}.Router())
	defer server.Close()

	res, err := http.Get(server.URL + "/does-not-exist")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown route status = %d body=%s", res.StatusCode, body)
	}
	assertSecurityHeaders(t, res.Header)
	var payload map[string]string
	if err := json.Unmarshal(body, &payload); err != nil || payload["error"] != "not found" {
		t.Fatalf("404 body = %s", body)
	}

	res, err = http.Post(server.URL+"/healthz", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method status = %d body=%s", res.StatusCode, body)
	}
	assertSecurityHeaders(t, res.Header)
	payload = map[string]string{}
	if err := json.Unmarshal(body, &payload); err != nil || payload["error"] != "method not allowed" {
		t.Fatalf("405 body = %s", body)
	}
}

func TestHardeningOpenAPIAndMetricsEndpoints(t *testing.T) {
	server := httptest.NewServer(API{}.Router())
	defer server.Close()

	res, err := http.Get(server.URL + "/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/openapi.yaml status = %d", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("Cache-Control = %q", res.Header.Get("Cache-Control"))
	}
	assertSecurityHeaders(t, res.Header)
	if len(body) == 0 {
		t.Fatal("empty OpenAPI spec")
	}

	res, err = http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d", res.StatusCode)
	}
	assertSecurityHeaders(t, res.Header)
}

type sseHardeningStore struct {
	RequestStore
}

func (sseHardeningStore) Authenticate(context.Context, string) (string, error) { return "acme", nil }

func (sseHardeningStore) GetRequest(_ context.Context, tenantID string, id uuid.UUID) (domain.Request, error) {
	return domain.Request{
		ID: id, TenantID: tenantID, Status: "completed",
		UpdatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
		CreatedAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC),
	}, nil
}

func TestHardeningSSEUnchanged(t *testing.T) {
	server := httptest.NewServer(API{Store: sseHardeningStore{}}.Router())
	defer server.Close()

	req, _ := http.NewRequest(http.MethodGet, server.URL+"/v1/requests/"+uuid.NewString()+"/events", nil)
	req.Header.Set("Authorization", "Bearer token")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d body=%s", res.StatusCode, body)
	}
	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q", ct)
	}
	if !strings.Contains(string(body), "event: request") {
		t.Fatalf("SSE body missing request event: %s", body)
	}
	assertSecurityHeaders(t, res.Header)
}
