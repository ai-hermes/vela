package actor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestResolverCredentialFilesPreserveInboundBearerWire(t *testing.T) {
	const token = "file-source-actor-token"
	t.Setenv("TEST_ACTOR_TOKEN", "")
	path := filepath.Join(t.TempDir(), "vela")
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	observed := make([]string, 0, 6)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		observed = append(observed, auth)
		mu.Unlock()
		if auth != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/readyz", "/health":
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "ready", "harnessId": "test:space/runtime",
				"identity": map[string]string{"atespace": "space", "name": "runtime", "uid": "actor-uid"}})
		case "/capabilities":
			_ = json.NewEncoder(w).Encode(map[string]string{"protocolVersion": "1", "harness": "pi-durable"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	store := bindingStore{bindings: map[uuid.UUID]domain.Binding{}, agents: map[uuid.UUID]domain.Agent{}}
	resolver, err := NewResolver(store, map[string]Profile{"test": {
		RouterAddr: router.Addr().String(), Port: 8787, Atespaces: []string{"space"},
		CredentialFiles: map[string]string{"vela": path},
	}}, time.Second, routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	b, err := resolver.Probe(context.Background(), domain.Registration{
		Name: "agent", ClusterID: "test", Atespace: "space", ActorName: "runtime", CredentialRef: "vela",
	})
	if err != nil || b.ActorUID != "actor-uid" || b.HarnessID != "test:space/runtime" {
		t.Fatalf("probe failed: %v", err)
	}
	b.ID, b.AgentID, b.TenantID = uuid.New(), uuid.New(), "tenant"
	store.bindings[b.ID] = b
	store.agents[b.AgentID] = domain.Agent{ID: b.AgentID, TenantID: b.TenantID, HarnessAdapter: domain.HarnessAdapterPiDurable}
	runtime, err := resolver.Resolve(context.Background(), domain.Request{
		BindingID: b.ID, AgentID: b.AgentID, TenantID: b.TenantID, HarnessID: b.HarnessID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Ready(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(observed) < 4 {
		t.Fatalf("expected authenticated actor calls, observed %d", len(observed))
	}
	for _, auth := range observed {
		if auth != "Bearer "+token {
			t.Fatalf("unexpected Authorization header %q", auth)
		}
	}
}

func TestResolverCredentialSourcesValidationAndCompatibility(t *testing.T) {
	dir := t.TempDir()
	valid := filepath.Join(dir, "valid")
	if err := os.WriteFile(valid, []byte("file-source-actor-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	short := filepath.Join(dir, "short")
	if err := os.WriteFile(short, []byte("too-short\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oversized := filepath.Join(dir, "oversized")
	if err := os.WriteFile(oversized, []byte(strings.Repeat("x", maxCredentialFileBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_ACTOR_TOKEN", "env-source-actor-token")
	t.Setenv("TEST_UNSET_ACTOR_TOKEN", "")

	base := func() Profile {
		return Profile{RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"}}
	}
	withFiles := func(files map[string]string) Profile {
		p := base()
		p.CredentialFiles = files
		return p
	}
	withEnv := func(env map[string]string) Profile {
		p := base()
		p.CredentialEnv = env
		return p
	}
	for _, tc := range []struct {
		name    string
		profile Profile
		want    string
	}{
		{"no source", base(), "invalid or unavailable actor route"},
		{"missing file", withFiles(map[string]string{"vela": filepath.Join(dir, "missing")}), "not configured"},
		{"directory path", withFiles(map[string]string{"vela": dir}), "not configured"},
		{"short token", withFiles(map[string]string{"vela": short}), "not configured"},
		{"oversized file", withFiles(map[string]string{"vela": oversized}), "not configured"},
		{"empty path", withFiles(map[string]string{"vela": ""}), "not configured"},
		{"empty ref", withFiles(map[string]string{"": valid}), "not configured"},
		{"duplicate ref", Profile{
			RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"},
			CredentialFiles: map[string]string{"vela": valid},
			CredentialEnv:   map[string]string{"vela": "TEST_ACTOR_TOKEN"},
		}, "both credentialFiles and credentialEnv"},
		{"missing env", withEnv(map[string]string{"vela": "TEST_UNSET_ACTOR_TOKEN"}), "not configured"},
		{"empty env name", withEnv(map[string]string{"vela": ""}), "not configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}},
				map[string]Profile{"test": tc.profile}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewResolver error = %v, want %q", err, tc.want)
			}
			for _, secret := range []string{"file-source-actor-token", "env-source-actor-token", valid, short, oversized} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("error leaked credential material: %v", err)
				}
			}
		})
	}

	// During the transition a profile may keep legacy env refs alongside
	// migrated file refs.
	mixed, err := NewResolver(bindingStore{bindings: map[uuid.UUID]domain.Binding{}}, map[string]Profile{"test": {
		RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"},
		CredentialFiles: map[string]string{"file-ref": valid},
		CredentialEnv:   map[string]string{"env-ref": "TEST_ACTOR_TOKEN"},
	}}, time.Second, newTestPKI(t).routerTLS, WithCredentialEnvExemptions(approvedTestLegacyExemptions(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer mixed.Close()
	if mixed.tokens["test"]["file-ref"] != "file-source-actor-token" || mixed.tokens["test"]["env-ref"] != "env-source-actor-token" {
		t.Fatalf("mixed credential sources resolved incorrectly: %v", mixed.tokens["test"])
	}
}

func TestLoadProfilesAcceptsCredentialFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.json")
	content := `{
	  "substrate": {
	    "routerAddr": "127.0.0.1:18088",
	    "port": 8787,
	    "atespaces": ["vela-runtime"],
	    "credentialFiles": {"vela": "/run/secrets/vela-actor-token"}
	  }
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	profiles, err := LoadProfiles(path)
	if err != nil {
		t.Fatal(err)
	}
	if profiles["substrate"].CredentialFiles["vela"] != "/run/secrets/vela-actor-token" {
		t.Fatalf("credentialFiles not decoded: %+v", profiles["substrate"])
	}
}
