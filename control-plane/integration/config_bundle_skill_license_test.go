//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
)

type licenseTestRegistry struct {
	mu        sync.Mutex
	server    *httptest.Server
	manifests map[string][]byte
	blobs     map[string][]byte
	status    int
}

func newLicenseTestRegistry(t *testing.T) *licenseTestRegistry {
	r := &licenseTestRegistry{manifests: map[string][]byte{}, blobs: map[string][]byte{}}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.status != 0 {
			w.WriteHeader(r.status)
			return
		}
		if req.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if data, ok := r.manifests[req.URL.Path]; ok {
			_, _ = w.Write(data)
			return
		}
		if data, ok := r.blobs[req.URL.Path]; ok {
			_, _ = w.Write(data)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(r.server.Close)
	return r
}

func (r *licenseTestRegistry) add(t *testing.T, repo string, layer []byte, metadata string) string {
	t.Helper()
	manifestMap := map[string]any{
		"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest": integrationDigest(layer), "size": len(layer)}},
	}
	if metadata != "" {
		manifestMap["annotations"] = json.RawMessage(metadata)
	}
	manifest, err := json.Marshal(manifestMap)
	mustTestErr(t, err)
	digest := integrationDigest(manifest)
	r.mu.Lock()
	r.manifests["/v2/"+repo+"/manifests/"+digest] = manifest
	r.blobs["/v2/"+repo+"/blobs/"+integrationDigest(layer)] = layer
	r.mu.Unlock()
	return "registry.test/" + repo + "@" + digest
}

func (r *licenseTestRegistry) setStatus(status int) {
	r.mu.Lock()
	r.status = status
	r.mu.Unlock()
}

func newLicenseBundlePusher(t *testing.T) (*registry.Pusher, *atomic.Int32) {
	t.Helper()
	var writes atomic.Int32
	output := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			return
		}
		if r.Method != http.MethodPut {
			t.Errorf("unexpected registry request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		writes.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(output.Close)
	pusher, err := registry.NewPusher(config.Config{
		ConfigBundleRegistry: output.URL, ConfigBundleRepositoryPrefix: "vela",
		SkillRegistryAllowlist:  []string{output.URL},
		ConfigBundleCredentials: fmt.Sprintf(`{"write":{"host":%q,"token":"test"}}`, output.URL),
	})
	mustTestErr(t, err)
	return pusher, &writes
}

func mustTestErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func createLicenseRevision(t *testing.T, base string, agentID uuid.UUID, id, prompt string, images ...string) domain.ConfigRevision {
	t.Helper()
	config := map[string]any{"prompt": prompt}
	if len(images) > 0 {
		refs := make([]map[string]any, 0, len(images))
		for _, image := range images {
			refs = append(refs, map[string]any{"image": image})
		}
		config["skills"] = refs
	}
	return createRevision(t, base, agentID, map[string]any{"revisionId": id, "config": config}, 201)
}

func TestConfigBundleSkillLicenseActivationPolicy(t *testing.T) {
	ctx, store, conn := setupNotifyTest(t)
	const tenant = "integration"
	layer := buildIntegrationSkillLayer(t, "skill body")
	skillReg := newLicenseTestRegistry(t)
	allowed := skillReg.add(t, "skills/allowed", layer, `{"org.opencontainers.image.licenses":"MIT","io.vela.skill.redistributable":"true"}`)
	denied := skillReg.add(t, "skills/denied", layer, "")
	materializer := &skills.Materializer{Root: configTempDir(t), RegistryURL: skillReg.server.URL}
	off := newConfigRevisionServer(t, ctx, store, materializer, nil)
	agent := register(t, off.URL, tenant, "license-activation").Agent
	createLicenseRevision(t, off.URL, agent.ID, "base", "base")
	call(t, off.URL, "POST", revisionPath(tenant, agent.ID)+"/base/activate", adminToken, nil, 200, nil)
	insertDedicatedBinding(t, ctx, conn, agent.ID, "activation", "license-activation-uid", "suspended")
	record, err := store.GetAggregateBinding(ctx, tenant, agent.ID, "mem-activation")
	mustTestErr(t, err)
	binding, err := store.GetBinding(ctx, *record.ActiveBindingID)
	mustTestErr(t, err)
	mustTestErr(t, store.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{
		Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
	}))
	pusher, writes := newLicenseBundlePusher(t)
	trusted := []string{"registry.test/skills/allowed", "registry.test/skills/denied"}
	publisher := &registry.Publisher{Store: store, Pusher: pusher, EnforceSkillLicense: true, TrustedSkillRepositories: trusted}
	on := httptest.NewServer(api.API{Store: store, AdminToken: adminToken, Skills: materializer,
		ConfigBundles: &api.ConfigBundleActivation{Publisher: publisher, Clusters: []string{"substrate"}, Timeout: 2 * time.Second}}.Router())
	defer on.Close()
	flagOff := httptest.NewServer(api.API{Store: store, AdminToken: adminToken, Skills: materializer,
		ConfigBundles: &api.ConfigBundleActivation{Publisher: publisher, Timeout: 2 * time.Second}}.Router())
	defer flagOff.Close()
	assertActive := func(want string) {
		t.Helper()
		if got := activeRevisionID(t, off.URL, agent.ID); got != want {
			t.Fatalf("active revision = %q, want %q", got, want)
		}
	}
	assertNoPublish := func() {
		t.Helper()
		if writes.Load() != 0 || countConfigBundles(t, conn, tenant) != 0 {
			t.Fatalf("rejected activation published: writes=%d bundles=%d", writes.Load(), countConfigBundles(t, conn, tenant))
		}
	}
	createLicenseRevision(t, off.URL, agent.ID, "mixed", "mixed", allowed, denied)
	resp := adminRaw(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/mixed/activate", adminToken, "", 400)
	if string(resp.body) != `{"error":"invalid skill artifact"}` {
		t.Fatalf("mixed denial body = %s", resp.body)
	}
	assertActive("base")
	if revisionStatus(t, off.URL, agent.ID, "mixed") != "draft" {
		t.Fatal("mixed denial changed revision status")
	}
	assertNoPublish()

	createLicenseRevision(t, off.URL, agent.ID, "retry", "retry", allowed)
	skillReg.setStatus(http.StatusInternalServerError)
	resp = adminRaw(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/retry/activate", adminToken, "", 503)
	if string(resp.body) != `{"error":"config bundle materialization failed"}` {
		t.Fatalf("transient failure body = %s", resp.body)
	}
	assertActive("base")
	assertNoPublish()
	skillReg.setStatus(0)
	call(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/retry/activate", adminToken, nil, 200, nil)
	assertActive("retry")
	if writes.Load() == 0 {
		t.Fatal("successful retry did not push")
	}
	pushed := writes.Load()
	createLicenseRevision(t, off.URL, agent.ID, "ready-seed", "ready", allowed)
	call(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/ready-seed/activate", adminToken, nil, 200, nil)
	assertActive("ready-seed")
	pushed = writes.Load()
	createLicenseRevision(t, off.URL, agent.ID, "ready", "ready", allowed)
	publisher.TrustedSkillRepositories = []string{"registry.test/skills/denied"}
	resp = adminRaw(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/ready/activate", adminToken, "", 400)
	if string(resp.body) != `{"error":"invalid skill artifact"}` {
		t.Fatalf("ready-path denial body = %s", resp.body)
	}
	assertActive("ready-seed")
	if writes.Load() != pushed {
		t.Fatal("denied ready activation published")
	}
	publisher.TrustedSkillRepositories = trusted
	call(t, on.URL, "POST", revisionPath(tenant, agent.ID)+"/ready/activate", adminToken, nil, 200, nil)
	assertActive("ready")
	if writes.Load() != pushed {
		t.Fatalf("ready fast path re-pushed: %d -> %d", pushed, writes.Load())
	}
	bundles := countConfigBundles(t, conn, tenant)
	writesBefore := writes.Load()
	createLicenseRevision(t, off.URL, agent.ID, "off-allowed", "off-allowed", allowed)
	call(t, flagOff.URL, "POST", revisionPath(tenant, agent.ID)+"/off-allowed/activate", adminToken, nil, 200, nil)
	assertActive("off-allowed")
	createLicenseRevision(t, off.URL, agent.ID, "off-denied", "off-denied", denied)
	adminRaw(t, flagOff.URL, "POST", revisionPath(tenant, agent.ID)+"/off-denied/activate", adminToken, "", 400)
	assertActive("off-allowed")
	if writes.Load() != writesBefore || countConfigBundles(t, conn, tenant) != bundles {
		t.Fatal("echo/flag-off activation published a bundle")
	}
}

func TestConfigReconcilerSkillLicensePolicyAndReadyFastPath(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const tenant = "integration"
	layer := buildIntegrationSkillLayer(t, "skill body")
	skillReg := newLicenseTestRegistry(t)
	image := skillReg.add(t, "skills/demo", layer, `{"org.opencontainers.image.licenses":"Apache-2.0","io.vela.skill.redistributable":"true"}`)
	materializer := &skills.Materializer{Root: configTempDir(t), RegistryURL: skillReg.server.URL}
	off := newConfigRevisionServer(t, ctx, db, materializer, nil)
	agent := register(t, off.URL, tenant, "license-reconciler").Agent
	insertDedicatedBinding(t, ctx, conn, agent.ID, "reconcile", "license-reconcile-uid", "suspended")
	record, err := db.GetAggregateBinding(ctx, tenant, agent.ID, "mem-reconcile")
	mustTestErr(t, err)
	binding, err := db.GetBinding(ctx, *record.ActiveBindingID)
	mustTestErr(t, err)
	mustTestErr(t, db.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{
		Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
	}))
	createLicenseRevision(t, off.URL, agent.ID, "current", "current", image)
	call(t, off.URL, "POST", revisionPath(tenant, agent.ID)+"/current/activate", adminToken, nil, 200, nil)
	pusher, writes := newLicenseBundlePusher(t)
	publisher := &registry.Publisher{Store: db, Pusher: pusher, EnforceSkillLicense: true}
	planner := worker.ConfigReconciler{
		Store: db, Publisher: publisher, Skills: materializer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Profiles:      map[string]actor.Profile{"substrate": {SubstrateVersion: domain.ConfigImageVolumeVersion}},
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) { return true, nil },
		BaseStale:     func(context.Context, domain.Binding, store.ActorConfigAssignment) (bool, error) { return false, nil },
	}
	mustTestErr(t, planner.Reconcile(ctx))
	key := store.AssignmentKey{BindingID: binding.ID, ActorUID: binding.ActorUID}
	assignment, err := db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentRetryWait || writes.Load() != 0 || countConfigBundles(t, conn, tenant) != 0 {
		t.Fatalf("policy rejection assignment=%+v writes=%d", assignment, writes.Load())
	}
	publisher.TrustedSkillRepositories = []string{"registry.test/skills/demo"}
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() - interval '1 second' WHERE binding_id = $1`, binding.ID)
	mustTestErr(t, err)
	mustTestErr(t, planner.Reconcile(ctx))
	if writes.Load() == 0 || countConfigBundles(t, conn, tenant) != 1 {
		t.Fatalf("allowed reconciliation did not publish: writes=%d", writes.Load())
	}
	pushed := writes.Load()
	// B3 records a policy basis on the successful publish; drop it so this step
	// exercises a ready cache without any license basis (it must not bypass policy).
	_, err = conn.Exec(ctx, `DELETE FROM vela.ready_skill_license_basis`)
	mustTestErr(t, err)
	publisher.TrustedSkillRepositories = nil
	mustTestErr(t, planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentRetryWait || writes.Load() != pushed {
		t.Fatalf("ready fast path bypassed policy: assignment=%+v writes=%d", assignment, writes.Load())
	}
	planner.Switch = &provision.Provisioner{}
	publisher.Pusher = nil
	publisher.TrustedSkillRepositories = []string{"registry.test/skills/demo"}
	_, err = conn.Exec(ctx, `UPDATE vela.aggregate_bindings SET state = 'active' WHERE active_binding_id = $1`, binding.ID)
	mustTestErr(t, err)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() - interval '1 second' WHERE binding_id = $1`, binding.ID)
	mustTestErr(t, err)
	mustTestErr(t, planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentRetryWait || assignment.LastError == nil || *assignment.LastError != "config switch target unavailable" {
		t.Fatalf("pusher-less ready assignment=%+v", assignment)
	}
}
