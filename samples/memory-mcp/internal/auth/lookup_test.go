package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestLookupClientAndCacheSuccess(t *testing.T) {
	var calls atomic.Int32
	var gotAuth, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		gotAuth = r.Header.Get("Authorization")
		gotQuery = r.URL.RawQuery
		if r.URL.Path != "/admin/v1/actor-bindings/lookup" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(Binding{
			TenantID: "tenant-1", AgentID: "agent-1", Isolation: "shared",
		})
	}))
	defer srv.Close()

	client, err := NewLookupClient(srv.URL, "cp-admin-token", srv.Client())
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	now := time.Unix(1_800_000_000, 0)
	cache := NewBindingCache(client, 30*time.Second, func() time.Time { return now })

	b, err := cache.Lookup(context.Background(), "vela-runtime", "actor-a", "uid-a")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if b.TenantID != "tenant-1" || b.AgentID != "agent-1" || b.Isolation != "shared" {
		t.Fatalf("unexpected binding %+v", b)
	}
	if gotAuth != "Bearer cp-admin-token" {
		t.Fatalf("unexpected auth header %q", gotAuth)
	}
	if gotQuery != "atespace=vela-runtime&name=actor-a&uid=uid-a" {
		t.Fatalf("unexpected query %q", gotQuery)
	}

	// Cached within TTL.
	for i := 0; i < 3; i++ {
		if _, err := cache.Lookup(context.Background(), "vela-runtime", "actor-a", "uid-a"); err != nil {
			t.Fatalf("cached lookup: %v", err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 lookup, got %d", calls.Load())
	}

	// Expires at TTL and refetches.
	now = now.Add(31 * time.Second)
	if _, err := cache.Lookup(context.Background(), "vela-runtime", "actor-a", "uid-a"); err != nil {
		t.Fatalf("post-ttl lookup: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected refetch after ttl, got %d", calls.Load())
	}

	// Different uid is a different cache key.
	if _, err := cache.Lookup(context.Background(), "vela-runtime", "actor-a", "uid-b"); err != nil {
		t.Fatalf("other uid lookup: %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected lookup for different uid, got %d", calls.Load())
	}
}

func TestBindingCacheClampsTTLTo60Seconds(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(Binding{TenantID: "t", AgentID: "a", Isolation: "dedicated", AggregateID: "agg-1"})
	}))
	defer srv.Close()
	client, _ := NewLookupClient(srv.URL, "tok", srv.Client())
	now := time.Unix(1_800_000_000, 0)
	cache := NewBindingCache(client, 10*time.Minute, func() time.Time { return now })
	if _, err := cache.Lookup(context.Background(), "s", "n", "u"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(59 * time.Second)
	if _, err := cache.Lookup(context.Background(), "s", "n", "u"); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected cached at 59s, got %d calls", calls.Load())
	}
	now = now.Add(2 * time.Second)
	if _, err := cache.Lookup(context.Background(), "s", "n", "u"); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected refetch after 60s cap, got %d calls", calls.Load())
	}
}

func TestLookupFailures(t *testing.T) {
	tests := []struct {
		name        string
		status      int
		body        string
		wantNoBind  bool
		wantUnavail bool
	}{
		{name: "404 no binding", status: 404, body: `{}`, wantNoBind: true},
		{name: "500 unavailable", status: 500, body: `{}`, wantUnavail: true},
		{name: "401 upstream misconfig", status: 401, body: `{}`, wantUnavail: true},
		{name: "malformed json", status: 200, body: `not-json`, wantUnavail: true},
		{name: "missing fields", status: 200, body: `{"tenantId":"t"}`, wantUnavail: true},
		{name: "bad isolation", status: 200, body: `{"tenantId":"t","agentId":"a","isolation":"bogus"}`, wantUnavail: true},
		{name: "dedicated missing aggregate", status: 200, body: `{"tenantId":"t","agentId":"a","isolation":"dedicated"}`, wantUnavail: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			client, _ := NewLookupClient(srv.URL, "tok", srv.Client())
			cache := NewBindingCache(client, 30*time.Second, nil)
			_, err := cache.Lookup(context.Background(), "s", "n", "u")
			if err == nil {
				t.Fatal("expected error")
			}
			if tc.wantNoBind && !errors.Is(err, ErrNoBinding) {
				t.Fatalf("expected ErrNoBinding, got %v", err)
			}
			if tc.wantUnavail && !IsUnavailable(err) {
				t.Fatalf("expected unavailable, got %v", err)
			}
		})
	}

	t.Run("network failure fails closed and is not cached", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(500)
		}))
		client, _ := NewLookupClient(srv.URL, "tok", srv.Client())
		cache := NewBindingCache(client, 30*time.Second, nil)
		_, err1 := cache.Lookup(context.Background(), "s", "n", "u")
		srv.Close()
		_, err2 := cache.Lookup(context.Background(), "s", "n", "u")
		if !IsUnavailable(err1) || !IsUnavailable(err2) {
			t.Fatalf("expected unavailable errors, got %v / %v", err1, err2)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected failed lookup not cached, calls=%d", calls.Load())
		}
	})
}
