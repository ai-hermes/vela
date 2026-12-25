package actor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func newToolCallClient(t *testing.T, handler http.HandlerFunc) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	client, err := NewClient(router.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", 2*time.Second, routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client, server
}

func TestClientToolCallsForwardsQueryAndAuth(t *testing.T) {
	var gotPath, gotQuery, gotAuth string
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotQuery, gotAuth = r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tools":      []map[string]any{{"callId": "c1", "name": "read_file", "status": "done"}},
			"nextCursor": "next-1",
		})
	})
	page, err := client.ToolCalls(context.Background(), 41, 25, "cursor-1")
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/submissions/41/tools" {
		t.Fatalf("path = %q", gotPath)
	}
	if gotQuery != "cursor=cursor-1&limit=25" {
		t.Fatalf("query = %q", gotQuery)
	}
	if gotAuth != "Bearer actor-secret-token" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if len(page.Tools) != 1 || page.Tools[0].CallID != "c1" {
		t.Fatalf("unexpected page: %#v", page)
	}
	if page.NextCursor == nil || *page.NextCursor != "next-1" {
		t.Fatalf("nextCursor = %v", page.NextCursor)
	}
}

func TestClientToolCallsOmitsEmptyCursor(t *testing.T) {
	var gotQuery string
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		_, _ = w.Write([]byte(`{"tools":[],"nextCursor":null}`))
	})
	if _, err := client.ToolCalls(context.Background(), 7, 50, ""); err != nil {
		t.Fatal(err)
	}
	if gotQuery != "limit=50" {
		t.Fatalf("query = %q, want limit=50", gotQuery)
	}
}

func TestClientToolCallsMapsNotFound(t *testing.T) {
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"submission not found"}`))
	})
	if _, err := client.ToolCalls(context.Background(), 7, 50, ""); !errors.Is(err, ErrToolHistoryNotFound) {
		t.Fatalf("expected ErrToolHistoryNotFound, got %v", err)
	}
}

func TestClientToolCallsMapsUnavailable(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"server_error", http.StatusInternalServerError, `{"error":"boom"}`},
		{"bad_gateway", http.StatusBadGateway, `{}`},
		{"invalid_json", http.StatusOK, `not-json`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
			_, err := client.ToolCalls(context.Background(), 7, 50, "")
			if !errors.Is(err, ErrToolHistoryUnavailable) {
				t.Fatalf("expected ErrToolHistoryUnavailable, got %v", err)
			}
			if errors.Is(err, ErrToolHistoryNotFound) {
				t.Fatalf("unavailable error must not be NotFound: %v", err)
			}
		})
	}
}

func TestClientReadyWithoutWakeUsesHealthAndVerifiedIdentityCache(t *testing.T) {
	var paths []string
	healthCalls := 0
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		switch r.URL.Path {
		case "/health":
			if r.URL.Query().Get("controlPlane") != "1" {
				t.Errorf("health query = %q, want controlPlane=1", r.URL.RawQuery)
			}
			healthCalls++
			health := map[string]any{"state": "ready", "harnessId": "test:space/runtime"}
			if healthCalls == 1 {
				health["identity"] = map[string]string{"atespace": "space", "name": "runtime", "uid": "uid-1"}
			}
			_ = json.NewEncoder(w).Encode(health)
		case "/capabilities":
			_, _ = w.Write([]byte(`{"protocolVersion":"2","harness":"pi-durable"}`))
		case "/readyz":
			t.Error("non-waking readiness requested /readyz")
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	client.expected = &domain.Binding{
		Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime",
	}
	client.expectedHarness = "pi-durable"

	if err := client.ReadyWithoutWake(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The second health response omits identity, as an older runtime does.
	// The identity verified on this pinned client remains usable, and the
	// harness capability check remains cached.
	if err := client.ReadyWithoutWake(context.Background()); err != nil {
		t.Fatalf("cached identity fallback failed: %v", err)
	}
	if strings.Join(paths, ",") != "/health,/capabilities,/health" {
		t.Fatalf("runtime paths = %v", paths)
	}
}

func TestClientReadyWithoutWakeFailsClosedWithoutIdentity(t *testing.T) {
	paths := 0
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		paths++
		if r.URL.Path != "/health" {
			t.Errorf("unexpected path %s before identity verification", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"state":"ready","harnessId":"test:space/runtime"}`))
	})
	client.expected = &domain.Binding{
		Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime",
	}

	if err := client.ReadyWithoutWake(context.Background()); err == nil {
		t.Fatal("non-waking readiness accepted an unverified omitted identity")
	}
	if paths != 1 {
		t.Fatalf("runtime requests = %d, want health only", paths)
	}
}

func TestClientReadyWithoutWakePreservesHarnessConflict(t *testing.T) {
	client, _ := newToolCallClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"state":"ready","harnessId":"test:space/runtime","identity":{"atespace":"space","name":"runtime","uid":"uid-1"}}`))
		case "/capabilities":
			_, _ = w.Write([]byte(`{"protocolVersion":"2","harness":"openai-agents"}`))
		case "/readyz":
			t.Error("non-waking readiness requested /readyz")
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	client.expected = &domain.Binding{
		Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime",
	}
	client.expectedHarness = "pi-durable"

	if err := client.ReadyWithoutWake(context.Background()); !errors.Is(err, ErrHarnessConflict) {
		t.Fatalf("error = %v, want ErrHarnessConflict", err)
	}
}
