package actor

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type bindingStore struct {
	bindings map[uuid.UUID]domain.Binding
	agents   map[uuid.UUID]domain.Agent
}

func (s bindingStore) GetBinding(_ context.Context, id uuid.UUID) (domain.Binding, error) {
	b, ok := s.bindings[id]
	if !ok {
		return domain.Binding{}, errors.New("not found")
	}
	return b, nil
}

func (s bindingStore) GetAgent(_ context.Context, tenantID string, id uuid.UUID) (domain.Agent, error) {
	a, ok := s.agents[id]
	if !ok || a.TenantID != tenantID {
		return domain.Agent{}, errors.New("not found")
	}
	return a, nil
}

func TestResolverProbeIdentityAndPinnedRoute(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	var mu sync.Mutex
	uid, token, harness := "actor-uid", "safe-test-actor-token", "test:space/runtime"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path != "/readyz" && r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/readyz":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": harness,
				"identity": map[string]string{"atespace": "space", "name": "runtime", "uid": uid}})
		case "/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"state": "ready", "harnessId": harness})
		case "/capabilities":
			_ = json.NewEncoder(w).Encode(map[string]string{"protocolVersion": "1", "harness": "pi-durable"})
		case "/submissions":
			w.WriteHeader(202)
			_, _ = io.WriteString(w, `{"submissionId":1,"requestId":"one"}`)
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	store := bindingStore{bindings: make(map[uuid.UUID]domain.Binding), agents: make(map[uuid.UUID]domain.Agent)}
	resolver, err := NewResolver(store, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"}, CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime", CredentialRef: "vela"}
	b, err := resolver.Probe(context.Background(), input)
	if err != nil || b.ActorUID != "actor-uid" || b.HarnessID != harness {
		t.Fatalf("probe failed: %v", err)
	}
	b.ID, b.AgentID, b.TenantID = uuid.New(), uuid.New(), "tenant"
	// Dedicated bindings carry an aggregate_id. Binding must stay comparable
	// so the resolver cache detects real changes instead of pointer identity.
	b.AggregateID = "aggregate-a"
	store.bindings[b.ID] = b
	store.agents[b.AgentID] = domain.Agent{ID: b.AgentID, TenantID: b.TenantID, HarnessAdapter: domain.HarnessAdapterPiDurable}
	req := domain.Request{BindingID: b.ID, AgentID: b.AgentID, TenantID: b.TenantID, HarnessID: b.HarnessID}
	client, err := resolver.Resolve(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	again, err := resolver.Resolve(context.Background(), req)
	if err != nil || client != again {
		t.Fatal("client cache not reused")
	}
	req.TenantID = "other"
	if _, err := resolver.Resolve(context.Background(), req); err == nil {
		t.Fatal("cross-tenant route accepted")
	}
	mu.Lock()
	uid = "replacement-uid"
	mu.Unlock()
	tracked := &closeTrackingTransport{RoundTripper: client.(*Client).http.Transport}
	client.(*Client).http.Transport = tracked
	if err := client.Ready(context.Background()); err == nil {
		t.Fatal("replacement Actor accepted old binding")
	} else if !strings.Contains(err.Error(), "replacement-uid") || !strings.Contains(err.Error(), b.ActorUID) {
		t.Fatal("identity mismatch lacks expected/observed operator diagnostics")
	}
	if tracked.closes != 1 {
		t.Fatal("mismatched Actor tunnel was retained for reuse")
	}
	mu.Lock()
	uid = "actor-uid"
	harness = "wrong"
	mu.Unlock()
	if err := client.Ready(context.Background()); err == nil {
		t.Fatal("wrong Harness accepted")
	}
	mu.Lock()
	harness = b.HarnessID
	token = "rotated"
	mu.Unlock()
	if _, err := resolver.Probe(context.Background(), input); err == nil {
		t.Fatal("unauthenticated registration accepted")
	}
	input.ActorName = "runtime\r\ninjected: yes"
	if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, ErrRoute) {
		t.Fatal("unsafe route accepted")
	}
	input.ActorName = "runtime"
	input.Atespace = "other"
	if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, ErrRoute) {
		t.Fatal("unconfigured atespace accepted")
	}
}

type closeTrackingTransport struct {
	http.RoundTripper
	closes int
}

func (t *closeTrackingTransport) CloseIdleConnections() {
	t.closes++
	if transport, ok := t.RoundTripper.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}

func forwardingRouter(t *testing.T, backend string) (net.Listener, *RouterTLS) {
	t.Helper()
	pki := newTestPKI(t)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := tls.NewListener(raw, pki.server)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				req, err := http.ReadRequest(reader)
				if err != nil {
					return
				}
				if req.Method != "CONNECT" || req.Header.Get("ate-target-actor") == "" {
					return
				}
				upstream, err := net.Dial("tcp", backend)
				if err != nil {
					return
				}
				defer upstream.Close()
				_, _ = fmt.Fprint(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				done := make(chan struct{})
				go func() { _, _ = io.Copy(upstream, reader); _ = upstream.Close(); close(done) }()
				_, _ = io.Copy(conn, upstream)
				_ = conn.Close()
				<-done
			}()
		}
	}()
	return l, pki.routerTLS
}

func TestResolverCacheBound(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	store := bindingStore{bindings: make(map[uuid.UUID]domain.Binding), agents: make(map[uuid.UUID]domain.Agent)}
	r, err := NewResolver(store, map[string]Profile{"test": {RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"}, CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"}}}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var first uuid.UUID
	for i := 0; i < 140; i++ {
		b := domain.Binding{ID: uuid.New(), AgentID: uuid.New(), TenantID: "tenant", ClusterID: "test", Atespace: "space", ActorName: fmt.Sprintf("runtime-%d", i), ActorUID: fmt.Sprint(i), HarnessID: fmt.Sprint(i), CredentialRef: "vela"}
		if i == 0 {
			first = b.ID
		}
		store.bindings[b.ID] = b
		store.agents[b.AgentID] = domain.Agent{ID: b.AgentID, TenantID: b.TenantID}
		if _, err := r.Resolve(context.Background(), domain.Request{BindingID: b.ID, AgentID: b.AgentID, TenantID: b.TenantID, HarnessID: b.HarnessID}); err != nil {
			t.Fatal(err)
		}
	}
	if len(r.cache) != 128 || r.cache[first] != nil {
		t.Fatal("client cache is not bounded LRU")
	}
}

func TestResolverClientForBindingCachesAndPinsIdentity(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	var mu sync.Mutex
	uid := "actor-uid"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/readyz":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": "test:space/runtime",
				"identity": map[string]string{"atespace": "space", "name": "runtime", "uid": uid}})
		case "/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"state": "ready", "harnessId": "test:space/runtime"})
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	binding := domain.Binding{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(), AggregateID: "agg-a",
		ClusterID: "test", Atespace: "space", ActorName: "runtime",
		ActorUID: "actor-uid", HarnessID: "test:space/runtime", CredentialRef: "vela",
	}
	first, err := resolver.ClientForBinding(context.Background(), binding)
	if err != nil {
		t.Fatal(err)
	}
	second, err := resolver.ClientForBinding(context.Background(), binding)
	if err != nil || first != second {
		t.Fatalf("ClientForBinding did not reuse cache: second=%v err=%v", second, err)
	}
	if err := first.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	uid = "replacement-uid"
	mu.Unlock()
	if err := first.Ready(context.Background()); err == nil || !strings.Contains(err.Error(), "replacement-uid") {
		t.Fatalf("ClientForBinding client did not pin expected binding identity: %v", err)
	}
}

func TestProfileAdapterTemplateSelection(t *testing.T) {
	profile := Profile{
		ActorTemplate:    "runtime-v13",
		AdapterTemplates: map[string]string{"openai-agents": "runtime-openai-v1"},
	}
	if got := profile.AdapterTemplate(""); got != "runtime-v13" {
		t.Fatalf("pi-durable (empty) template = %q, want fallback actorTemplate", got)
	}
	if got := profile.AdapterTemplate("pi-durable"); got != "runtime-v13" {
		t.Fatalf("pi-durable template = %q, want fallback actorTemplate", got)
	}
	if got := profile.AdapterTemplate("openai-agents"); got != "runtime-openai-v1" {
		t.Fatalf("openai-agents template = %q", got)
	}
	// An explicit pi-durable entry wins over the legacy fallback.
	explicit := Profile{ActorTemplate: "legacy", AdapterTemplates: map[string]string{"pi-durable": "runtime-v13"}}
	if got := explicit.AdapterTemplate("pi-durable"); got != "runtime-v13" {
		t.Fatalf("explicit pi-durable template = %q", got)
	}
	// No mapping and no fallback for openai-agents fails closed with an empty
	// result so the provisioner errors instead of using another adapter.
	missing := Profile{ActorTemplate: "runtime-v13"}
	if got := missing.AdapterTemplate("openai-agents"); got != "" {
		t.Fatalf("missing openai template = %q, want empty", got)
	}
	custom := Profile{AdapterTemplates: map[string]string{"custom-adapter": "runtime-custom-v1"}}
	if got := custom.AdapterTemplate("custom-adapter"); got != "runtime-custom-v1" {
		t.Fatalf("custom adapter template = %q", got)
	}
	if got := custom.AdapterTemplate("other-adapter"); got != "" {
		t.Fatalf("unconfigured adapter template = %q, want empty", got)
	}
}

func TestNewResolverRejectsInvalidAdapterTemplates(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	base := Profile{RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"}}
	for _, templates := range []map[string]string{
		{"Bad_Adapter": "template"},
		{"": "template"},
		{"pi-durable": ""},
		{"custom-adapter": ""},
	} {
		profile := base
		profile.AdapterTemplates = templates
		if _, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}},
			map[string]Profile{"test": profile}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t))); err == nil {
			t.Fatalf("NewResolver accepted adapterTemplates %v", templates)
		}
	}
	if _, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}},
		map[string]Profile{"test": base}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t))); err != nil {
		t.Fatalf("NewResolver rejected a profile without adapterTemplates: %v", err)
	}
	// Custom adapter keys are operator-defined and accepted when well-formed.
	custom := base
	custom.AdapterTemplates = map[string]string{"custom-adapter": "runtime-custom-v1"}
	if _, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}},
		map[string]Profile{"test": custom}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t))); err != nil {
		t.Fatalf("NewResolver rejected custom adapterTemplates: %v", err)
	}
}

func newHarnessProbeServer(t *testing.T, harness string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer safe-test-actor-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/readyz":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": "test:space/runtime",
				"identity": map[string]string{"atespace": "space", "name": "runtime", "uid": "uid-1"}})
		case "/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"state": "ready", "harnessId": "test:space/runtime"})
		case "/capabilities":
			if harness == "" {
				_ = json.NewEncoder(w).Encode(map[string]string{"protocolVersion": "1"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"protocolVersion": "1", "harness": harness})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func TestResolverProbeHarnessAdapterMatch(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	server := newHarnessProbeServer(t, "openai-agents")
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
		CredentialRef: "vela", HarnessAdapter: "openai-agents"}
	if _, err := resolver.Probe(context.Background(), input); err != nil {
		t.Fatalf("matching harness rejected: %v", err)
	}
}

func TestResolverProbeHarnessAdapterMismatchFailsClosed(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	server := newHarnessProbeServer(t, "openai-agents")
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
		CredentialRef: "vela", HarnessAdapter: "pi-durable"}
	if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, ErrHarnessConflict) {
		t.Fatalf("mismatched harness error = %v, want ErrHarnessConflict", err)
	}
}

func TestResolverProbeCapabilitiesUnavailable(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	for name, test := range map[string]struct {
		harness string
		want    error
	}{
		"missing harness": {"", ErrCapabilitiesUnavailable},
		"invalid harness": {"pi", ErrHarnessConflict},
	} {
		t.Run(name, func(t *testing.T) {
			server := newHarnessProbeServer(t, test.harness)
			router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
			resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
				RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
				CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
			}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
			if err != nil {
				t.Fatal(err)
			}
			defer resolver.Close()
			input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
				CredentialRef: "vela", HarnessAdapter: "openai-agents"}
			if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, test.want) {
				t.Fatalf("error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestResolverProbeCustomAdapterTemplateAccepted(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	server := newHarnessProbeServer(t, "custom-adapter")
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv:    map[string]string{"vela": "TEST_ACTOR_TOKEN"},
		AdapterTemplates: map[string]string{"custom-adapter": "runtime-custom-v1"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
		CredentialRef: "vela", IsolationPolicy: "dedicated", HarnessAdapter: "custom-adapter"}
	if _, err := resolver.Probe(context.Background(), input); err != nil {
		t.Fatalf("configured custom adapter rejected: %v", err)
	}
}

func TestResolverProbeUnconfiguredAdapterRejected(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	server := newHarnessProbeServer(t, "custom-adapter")
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	resolver, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv:    map[string]string{"vela": "TEST_ACTOR_TOKEN"},
		AdapterTemplates: map[string]string{"openai-agents": "runtime-openai-v1"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	input := domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
		CredentialRef: "vela", IsolationPolicy: "dedicated", HarnessAdapter: "custom-adapter"}
	if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, ErrInvalidHarnessAdapter) {
		t.Fatalf("unconfigured adapter error = %v, want ErrInvalidHarnessAdapter", err)
	}
	input.HarnessAdapter = "Bad_Adapter"
	if _, err := resolver.Probe(context.Background(), input); !errors.Is(err, ErrInvalidHarnessAdapter) {
		t.Fatalf("invalid adapter format error = %v, want ErrInvalidHarnessAdapter", err)
	}
	// Shared Agents do not use actorTemplates, so a shared-only profile may omit
	// them entirely (regression: Probe is also used by maintainer/provision).
	input = domain.Registration{Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime",
		CredentialRef: "vela", HarnessAdapter: "custom-adapter"}
	if _, err := resolver.Probe(context.Background(), input); err != nil {
		t.Fatalf("shared adapter without templates rejected: %v", err)
	}
}
