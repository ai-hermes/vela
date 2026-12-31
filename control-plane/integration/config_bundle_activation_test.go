//go:build integration

package integration

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
)

func TestConfigBundleActivationFailureRetryAndDisabled(t *testing.T) {
	ctx, store, conn := setupNotifyTest(t)
	const tenant = "integration"
	input := newIntegrationSkillRegistry(t, "skills/demo", buildIntegrationSkillLayer(t, "skill body"))
	materializer := &skills.Materializer{Root: configTempDir(t), RegistryURL: input.server.URL}
	off := newConfigRevisionServer(t, ctx, store, materializer, nil)
	agent := register(t, off.URL, tenant, "bundle-activation").Agent
	path := revisionPath(tenant, agent.ID)
	var requests, failure atomic.Int32
	output := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		switch failure.Load() {
		case 1:
			w.WriteHeader(http.StatusBadGateway)
			return
		case 2:
			<-r.Context().Done()
			return
		}
		if r.Method == http.MethodHead {
			return // Both digest-addressed blobs already exist.
		}
		if r.Method != http.MethodPut || !strings.Contains(r.URL.Path, "/manifests/") {
			t.Errorf("unexpected registry request %s %s", r.Method, r.URL.Path)
		}
		active, err := store.GetActiveConfigRevision(ctx, tenant, agent.ID)
		if err != nil || active.RevisionID != "echo" {
			t.Errorf("active at manifest PUT = %s, %v", active.RevisionID, err)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer output.Close()
	pusher, err := registry.NewPusher(config.Config{
		ConfigBundleRegistry: output.URL, ConfigBundleRepositoryPrefix: "vela",
		SkillRegistryAllowlist:  []string{output.URL},
		ConfigBundleCredentials: fmt.Sprintf(`{"write":{"host":%q,"token":"test"}}`, output.URL),
	})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &registry.Publisher{Store: store, Pusher: pusher, ApprovedSkills: []string{input.imageRef()}}
	insertDedicatedBinding(t, ctx, conn, agent.ID, "activation", "activation-uid", "suspended")
	record, err := store.GetAggregateBinding(ctx, tenant, agent.ID, "mem-activation")
	if err != nil {
		t.Fatal(err)
	}
	binding, err := store.GetBinding(ctx, *record.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	observe := func(mode string) {
		t.Helper()
		err := store.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{
			Mode: mode, SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	assertActive := func(want string) {
		t.Helper()
		active, err := store.GetActiveConfigRevision(ctx, tenant, agent.ID)
		if err != nil || active.RevisionID != want {
			t.Fatalf("active revision = %s, %v, want %s", active.RevisionID, err, want)
		}
	}
	create := func(name string, image string) domain.ConfigRevision {
		t.Helper()
		body := map[string]any{"prompt": name}
		if image != "" {
			body["skills"] = []map[string]any{{"image": image}}
		}
		return createRevision(t, off.URL, agent.ID, map[string]any{"revisionId": name, "config": body}, 201)
	}

	observe("verify")
	create("off", input.imageRef())
	call(t, off.URL, "POST", path+"/off/activate", adminToken, nil, 200, nil)
	on := httptest.NewServer(api.API{Store: store, AdminToken: adminToken, Skills: materializer,
		ConfigBundles: &api.ConfigBundleActivation{Publisher: publisher, Clusters: []string{"substrate"}, Timeout: 600 * time.Millisecond}}.Router())
	defer on.Close()
	observe("echo")
	create("echo", "")
	call(t, on.URL, "POST", path+"/echo/activate", adminToken, nil, 200, nil)
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.config_bundles WHERE tenant_id = $1`, tenant).Scan(&count); err != nil || count != 0 || requests.Load() != 0 {
		t.Fatalf("off/echo created %d bundles and made %d registry requests, err=%v", count, requests.Load(), err)
	}

	observe("verify")
	claim, err := db.New(conn).ClaimAggregateConfigSwitching(ctx, db.ClaimAggregateConfigSwitchingParams{
		TenantID: tenant, AgentID: agent.ID, AggregateID: binding.AggregateID, BindingID: binding.ID,
		LeaseOwner: "egress-worker", SwitchKind: "egress", LeaseMicros: time.Minute.Microseconds(),
	})
	if err != nil {
		t.Fatal(err)
	}
	create("unlicensed", "registry.example/skills/demo@sha256:"+strings.Repeat("1", 64))
	resp := adminRaw(t, on.URL, "POST", path+"/unlicensed/activate", adminToken, "", 400)
	if string(resp.body) != `{"error":"invalid skill artifact"}` || requests.Load() != 0 {
		t.Fatalf("unlicensed activation response=%q registry requests=%d", resp.body, requests.Load())
	}
	revision := create("target", input.imageRef())
	for _, mode := range []int32{1, 2} {
		failure.Store(mode)
		before := requests.Load()
		resp := adminRaw(t, on.URL, "POST", path+"/target/activate", adminToken, "", 503)
		if string(resp.body) != `{"error":"config bundle materialization failed"}` || requests.Load() <= before {
			t.Fatalf("failure %d response=%q registry requests=%d", mode, resp.body, requests.Load()-before)
		}
		assertActive("echo")
		target, err := store.GetConfigRevision(ctx, tenant, agent.ID, "target")
		if err != nil || target.Status != "draft" {
			t.Fatalf("target after failure = %s, %v", target.Status, err)
		}
		eventually(t, 4*time.Second, func() bool {
			var retryable bool
			err := conn.QueryRow(ctx, `SELECT status = 'pending' AND lease_owner IS NULL AND retry_at <= clock_timestamp()
FROM vela.config_bundles WHERE tenant_id = $1 AND config_digest = $2`, tenant, revision.Digest).Scan(&retryable)
			return err == nil && retryable
		})
	}
	failure.Store(0)
	call(t, on.URL, "POST", path+"/target/activate", adminToken, nil, 200, nil)
	assertActive("target")
	var ready bool
	if err := conn.QueryRow(ctx, `SELECT status = 'ready' AND manifest_digest IS NOT NULL AND unpacked_bytes > 0 AND attempts = 3
FROM vela.config_bundles WHERE tenant_id = $1 AND config_digest = $2`, tenant, revision.Digest).Scan(&ready); err != nil || !ready {
		t.Fatalf("retry bundle ready=%t, %v", ready, err)
	}
	var kind, owner string
	var epoch int64
	if err := conn.QueryRow(ctx, `SELECT switch_kind, lease_owner, config_fence_epoch FROM vela.aggregate_bindings
WHERE active_binding_id = $1 AND state = 'config_switching'`, binding.ID).Scan(&kind, &owner, &epoch); err != nil ||
		kind != "egress" || owner != "egress-worker" || epoch != claim.ConfigFenceEpoch {
		t.Fatalf("egress fence = %s/%s/%d, %v", kind, owner, epoch, err)
	}
}
