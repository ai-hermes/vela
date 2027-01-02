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
	"github.com/google/uuid"
)

func TestRunBudgetCapabilities(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, features string
		fail, pending  bool
	}{
		{"omitted", `{}`, false, false},
		{"disabled", `{"runBudget":false}`, false, false},
		{"fail", `{"runBudget":"fail"}`, true, false},
		{"fail and pending", `{"runBudget":"fail+pending"}`, true, true},
		{"unknown mode", `{"runBudget":"pending"}`, false, false},
		{"invalid type", `{"runBudget":true}`, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var features CapabilitiesFeatures
			if err := json.Unmarshal([]byte(test.features), &features); err != nil {
				t.Fatal(err)
			}
			if fail, pending := features.SupportsRunBudget("fail"), features.SupportsRunBudget("pending"); fail != test.fail || pending != test.pending {
				t.Fatalf("supported modes = fail:%t pending:%t, want fail:%t pending:%t", fail, pending, test.fail, test.pending)
			}
		})
	}
}

func newCapabilitiesTestResolver(t *testing.T, agentAdapter string, capabilitiesStatus int, capabilitiesBody string) (*Resolver, bindingStore, domain.Binding, domain.Request) {
	t.Helper()
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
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
			w.WriteHeader(capabilitiesStatus)
			_, _ = w.Write([]byte(capabilitiesBody))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	agentID := uuid.New()
	binding := domain.Binding{
		ID: uuid.New(), TenantID: "tenant", AgentID: agentID, AggregateID: "agg-a",
		ClusterID: "test", Atespace: "space", ActorName: "runtime",
		ActorUID: "uid-1", HarnessID: "test:space/runtime", CredentialRef: "vela",
	}
	store := bindingStore{
		bindings: map[uuid.UUID]domain.Binding{binding.ID: binding},
		agents: map[uuid.UUID]domain.Agent{
			agentID: {ID: agentID, TenantID: "tenant", HarnessAdapter: agentAdapter},
		},
	}
	resolver, err := NewResolver(store, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"},
	}}, time.Second, routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(resolver.Close)
	req := domain.Request{BindingID: binding.ID, AgentID: agentID, TenantID: "tenant", HarnessID: binding.HarnessID}
	return resolver, store, binding, req
}

func TestClientReadsSubmissionIdentityWithoutGatingReadiness(t *testing.T) {
	for _, test := range []struct {
		name, features string
		supported      bool
	}{
		{"missing", `{}`, false},
		{"false", `{"submissionIdentity":false}`, false},
		{"legacy unknown type", `{"submissionIdentity":"true"}`, false},
		{"true", `{"submissionIdentity":true}`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			resolver, _, _, request := newCapabilitiesTestResolver(t, "pi-durable", http.StatusOK,
				`{"harness":"pi-durable","features":`+test.features+`}`)
			ctx := context.Background()
			runtime, err := resolver.Resolve(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			if err := runtime.Ready(ctx); err != nil {
				t.Fatalf("readiness failed: %v", err)
			}
			client := runtime.(*Client)
			if first, again := client.ClaimMissingSubmissionIdentityWarning(), client.ClaimMissingSubmissionIdentityWarning(); first != !test.supported || again {
				t.Fatalf("warning claimed first = %t, again = %t, support = %t", first, again, test.supported)
			}
		})
	}
}

func TestResolverReadyAcceptsMatchingHarnessAdapter(t *testing.T) {
	cases := []struct {
		name         string
		agentAdapter string
		harness      string
	}{
		{"default empty adapter", "", "pi-durable"},
		{"explicit pi-durable", "pi-durable", "pi-durable"},
		{"custom adapter", "custom-adapter", "custom-adapter"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			resolver, _, _, req := newCapabilitiesTestResolver(t, test.agentAdapter, http.StatusOK,
				`{"protocolVersion":"2","harness":"`+test.harness+`"}`)
			runtime, err := resolver.Resolve(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if err := runtime.Ready(context.Background()); err != nil {
				t.Fatalf("matching harness rejected: %v", err)
			}
		})
	}
}

func TestResolverReadyRejectsMismatchedHarnessAdapter(t *testing.T) {
	cases := []struct {
		name         string
		agentAdapter string
		harness      string
		want         string
	}{
		{"explicit mismatch", "openai-agents", "pi-durable", `requested "openai-agents" observed "pi-durable"`},
		{"defaulted mismatch", "", "openai-agents", `requested "pi-durable" observed "openai-agents"`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			resolver, _, _, req := newCapabilitiesTestResolver(t, test.agentAdapter, http.StatusOK,
				`{"protocolVersion":"2","harness":"`+test.harness+`"}`)
			runtime, err := resolver.Resolve(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			err = runtime.Ready(context.Background())
			if !errors.Is(err, ErrHarnessConflict) {
				t.Fatalf("Ready error = %v, want ErrHarnessConflict", err)
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Ready error lacks requested/observed details: %v", err)
			}
		})
	}
}

func TestResolverReadySurfacesCapabilitiesUnavailable(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"non-200", http.StatusServiceUnavailable, `{"error":"unavailable"}`},
		{"missing harness", http.StatusOK, `{"protocolVersion":"2"}`},
		{"invalid body", http.StatusOK, `not-json`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			resolver, _, _, req := newCapabilitiesTestResolver(t, "pi-durable", test.status, test.body)
			runtime, err := resolver.Resolve(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			err = runtime.Ready(context.Background())
			if !errors.Is(err, ErrCapabilitiesUnavailable) {
				t.Fatalf("Ready error = %v, want ErrCapabilitiesUnavailable", err)
			}
			if errors.Is(err, ErrHarnessConflict) {
				t.Fatalf("unavailable capabilities reported as harness conflict: %v", err)
			}
		})
	}
}

func TestResolverResolveFailsClosedWhenAgentLookupFails(t *testing.T) {
	resolver, store, _, req := newCapabilitiesTestResolver(t, "", http.StatusOK, `{"harness":"pi-durable"}`)
	delete(store.agents, req.AgentID)
	if _, err := resolver.Resolve(context.Background(), req); err == nil {
		t.Fatal("Resolve accepted a binding whose Agent could not be loaded")
	}
}

func TestResolverResolveUpgradesClientCachedWithoutHarness(t *testing.T) {
	resolver, _, binding, req := newCapabilitiesTestResolver(t, "custom-adapter", http.StatusOK,
		`{"protocolVersion":"2","harness":"custom-adapter"}`)
	direct, err := resolver.ClientForBinding(context.Background(), binding)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := resolver.Resolve(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resolved == direct {
		t.Fatal("Resolve reused a client cached without a harness expectation")
	}
	if err := resolved.Ready(context.Background()); err != nil {
		t.Fatalf("upgraded client failed readiness: %v", err)
	}
	again, err := resolver.Resolve(context.Background(), req)
	if err != nil || again != resolved {
		t.Fatalf("upgraded client not reused from cache: err=%v", err)
	}
}

func TestClientReadyWithoutExpectedHarnessSkipsCapabilities(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	capabilitiesCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/readyz":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": "test:space/runtime",
				"identity": map[string]string{"atespace": "space", "name": "runtime", "uid": "uid-1"}})
		case "/health":
			_ = json.NewEncoder(w).Encode(map[string]string{"state": "ready", "harnessId": "test:space/runtime"})
		case "/capabilities":
			capabilitiesCalls++
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	client, err := NewClient(router.Addr().String(), "space/runtime", "http://runtime:8787",
		"safe-test-actor-token", time.Second, routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	if capabilitiesCalls != 0 {
		t.Fatalf("direct NewClient Ready called /capabilities %d times", capabilitiesCalls)
	}
}

func TestSubmitConfigRevisionCapability(t *testing.T) {
	const wireConfig = `{"revisionId":"rev","digest":"opaque-nonempty-digest"}`
	for _, tc := range []struct {
		name, features, want string
		pin                  bool
	}{
		{"missing", `{}`, "", true},
		{"disabled", `{"configRevision":false}`, "", true},
		{"unknown", `{"configRevision":"future"}`, "", true},
		{"invalid type", `{"configRevision":true}`, "", true},
		{"echo", `{"configRevision":"echo"}`, wireConfig, true},
		{"verify", `{"configRevision":"verify"}`, wireConfig, true},
		{"no pin", `{"configRevision":"echo"}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/capabilities" {
					_, _ = w.Write([]byte(`{"harness":"pi-durable","features":` + tc.features + `}`))
					return
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || string(body["config"]) != tc.want {
					t.Errorf("config = %q, want %q, err=%v", body["config"], tc.want, err)
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"submissionId":1,"requestId":"r"}`))
			}))
			defer server.Close()
			client := &Client{baseURL: server.URL, http: server.Client()}
			input := SubmitRequest{RequestID: "r"}
			if tc.pin {
				input.Config = &domain.ConfigReference{RevisionID: "rev", Digest: "opaque-nonempty-digest"}
			}
			if _, err := client.Submit(context.Background(), input); err != nil {
				t.Fatal(err)
			}
		})
	}
}
