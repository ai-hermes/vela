//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func seedReadyLicenseBasis(t *testing.T, ctx context.Context, conn *pgx.Conn, tenant string, agentID uuid.UUID, revisionID, configDigest, contentKey, manifestDigest, source string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO vela.config_bundles
(tenant_id, config_digest, schema_version, content_key, status, layer_diff_id, layer_blob_digest,
 registry_repository, manifest_digest, size_bytes, unpacked_bytes, unpacked_diff_id, builder_version)
VALUES ($1, $2, 1, $3, 'ready', $4, $4, 'registry.test/vela', $5, 1024, 1024, $4, 1)
ON CONFLICT (tenant_id, content_key) DO NOTHING`,
		tenant, configDigest, contentKey, "diff-"+contentKey, manifestDigest); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.ready_skill_license_basis
(tenant_id, agent_id, revision_id, config_digest, content_key, manifest_digest, basis_source)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id, agent_id, revision_id, config_digest, content_key) DO NOTHING`,
		tenant, agentID, revisionID, configDigest, contentKey, manifestDigest, source); err != nil {
		t.Fatal(err)
	}
}

func resetConfigAssignmentRetry(t *testing.T, ctx context.Context, conn *pgx.Conn, bindingID uuid.UUID) {
	t.Helper()
	if _, err := conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() - interval '1 second' WHERE binding_id = $1 AND status = 'retry_wait'`, bindingID); err != nil {
		t.Fatal(err)
	}
}

func TestConfigReconcilerSkillLicenseHistoricalBasis(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const tenant = "integration"
	layer := buildIntegrationSkillLayer(t, "skill body")
	skillReg := newLicenseTestRegistry(t)
	image := skillReg.add(t, "skills/demo", layer, `{"org.opencontainers.image.licenses":"Apache-2.0","io.vela.skill.redistributable":"true"}`)
	materializer := &skills.Materializer{Root: configTempDir(t), RegistryURL: skillReg.server.URL}
	off := newConfigRevisionServer(t, ctx, db, materializer, nil)
	agent := register(t, off.URL, tenant, "license-basis").Agent
	insertDedicatedBinding(t, ctx, conn, agent.ID, "basis", "basis-uid", "suspended")
	record, err := db.GetAggregateBinding(ctx, tenant, agent.ID, "mem-basis")
	mustTestErr(t, err)
	binding, err := db.GetBinding(ctx, *record.ActiveBindingID)
	mustTestErr(t, err)
	active := createLicenseRevision(t, off.URL, agent.ID, "active-rev", "active", image)
	call(t, off.URL, "POST", revisionPath(tenant, agent.ID)+"/active-rev/activate", adminToken, nil, 200, nil)
	old := createLicenseRevision(t, off.URL, agent.ID, "old-pin", "old-pin", image)
	// The request is created before the verify gate exists so it is not
	// auto-pinned to the active revision; its pin targets the old revision.
	request, created, err := db.CreateRequestWithBinding(ctx, tenant, agent.ID, binding.ID, "old-pin-request", "mem-basis", "hello")
	mustTestErr(t, err)
	if !created {
		t.Fatal("request not created")
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status = 'admitted' WHERE id = $1`, request.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_config_pins (request_id, config_revision_id)
SELECT $1, id FROM vela.agent_config_revisions WHERE tenant_id = $2 AND agent_id = $3 AND revision_id = $4`,
		request.ID, tenant, agent.ID, old.RevisionID); err != nil {
		t.Fatal(err)
	}
	mustTestErr(t, db.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{
		Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
	}))
	pusher, writes := newLicenseBundlePusher(t)
	publisher := &registry.Publisher{Store: db, Pusher: pusher, ApprovedSkills: []string{image}}
	planner := worker.ConfigReconciler{
		Store: db, Publisher: publisher, Skills: materializer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Profiles:      map[string]actor.Profile{"substrate": {SubstrateVersion: domain.ConfigImageVolumeVersion}},
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) { return true, nil },
		BaseStale:     func(context.Context, domain.Binding, store.ActorConfigAssignment) (bool, error) { return false, nil },
	}
	// Baseline publish before the B3 rollout has no license enforcement.
	mustTestErr(t, planner.Reconcile(ctx))
	if writes.Load() != 2 || countConfigBundles(t, conn, tenant) != 2 {
		t.Fatalf("baseline publish writes=%d bundles=%d", writes.Load(), countConfigBundles(t, conn, tenant))
	}
	importBasis := func(rev domain.ConfigRevision) {
		t.Helper()
		var contentKey, manifestDigest string
		if err := conn.QueryRow(ctx, `SELECT content_key, manifest_digest FROM vela.config_bundles
WHERE tenant_id = $1 AND config_digest = $2 AND schema_version = 1`, tenant, rev.Digest).Scan(&contentKey, &manifestDigest); err != nil {
			t.Fatal(err)
		}
		seedReadyLicenseBasis(t, ctx, conn, tenant, agent.ID, rev.RevisionID, rev.Digest, contentKey, manifestDigest, store.ReadySkillLicenseBasisHistorical)
	}
	importBasis(active)
	importBasis(old)
	// The current policy now denies the skill; the imported basis must keep the
	// active revision and the old in-flight pin readable without re-authorizing.
	publisher.EnforceSkillLicense = true
	mustTestErr(t, planner.Reconcile(ctx))
	key := store.AssignmentKey{BindingID: binding.ID, ActorUID: binding.ActorUID}
	assignment, err := db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentPending || writes.Load() != 2 {
		t.Fatalf("historical basis was not honored: assignment=%+v writes=%d", assignment, writes.Load())
	}
	var basis int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.ready_skill_license_basis WHERE tenant_id = $1`, tenant).Scan(&basis); err != nil || basis != 2 {
		t.Fatalf("basis rows = %d, %v, want 2", basis, err)
	}
	// A ready layer without a basis record (old cache) cannot bypass policy.
	if _, err := conn.Exec(ctx, `DELETE FROM vela.ready_skill_license_basis WHERE revision_id = $1 AND tenant_id = $2`, old.RevisionID, tenant); err != nil {
		t.Fatal(err)
	}
	resetConfigAssignmentRetry(t, ctx, conn, binding.ID)
	mustTestErr(t, planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentRetryWait || writes.Load() != 2 {
		t.Fatalf("ready layer without basis bypassed policy: assignment=%+v writes=%d", assignment, writes.Load())
	}
	importBasis(old)
	// A lost ready layer cannot be rebuilt on the historical exception.
	if _, err := conn.Exec(ctx, `UPDATE vela.config_bundles SET status = 'stale', unpacked_diff_id = NULL, unpacked_bytes = NULL
WHERE tenant_id = $1 AND config_digest = $2`, tenant, active.Digest); err != nil {
		t.Fatal(err)
	}
	resetConfigAssignmentRetry(t, ctx, conn, binding.ID)
	mustTestErr(t, planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentRetryWait || writes.Load() != 2 {
		t.Fatalf("stale layer reused historical exception: assignment=%+v writes=%d", assignment, writes.Load())
	}
	// Under the allowed policy the stale layer is re-authorized and rebuilt.
	publisher.TrustedSkillRepositories = []string{"registry.test/skills/demo"}
	resetConfigAssignmentRetry(t, ctx, conn, binding.ID)
	mustTestErr(t, planner.Reconcile(ctx))
	assignment, err = db.EnsureActorConfigAssignment(ctx, key)
	mustTestErr(t, err)
	if assignment.Status != store.AssignmentPending || writes.Load() != 3 {
		t.Fatalf("stale layer rebuild failed: assignment=%+v writes=%d", assignment, writes.Load())
	}
	// A new tenant has no historical basis for the same ready content.
	call(t, off.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	otherAgent := register(t, off.URL, "other", "other-agent").Agent
	otherRev, err := db.CreateConfigRevision(ctx, "other", otherAgent.ID, "rev",
		json.RawMessage(fmt.Sprintf(`{"prompt":"other","skills":[{"image":%q}]}`, image)), "test", false)
	mustTestErr(t, err)
	has, err := db.HasReadySkillLicenseBasis(ctx, "other", otherAgent.ID, "rev", otherRev.Digest, "legacy-key", "sha256:"+strings.Repeat("c", 64))
	mustTestErr(t, err)
	if has {
		t.Fatal("other tenant inherited a historical license basis")
	}
}

func TestConfigBundleSkillLicenseHistoricalBasisDoesNotAuthorizeNewActivations(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const tenant = "integration"
	layer := buildIntegrationSkillLayer(t, "skill body")
	skillReg := newLicenseTestRegistry(t)
	unannotated := skillReg.add(t, "skills/legacy", layer, "")
	annotated := skillReg.add(t, "skills/legacy", layer, `{"org.opencontainers.image.licenses":"MIT","io.vela.skill.redistributable":"true"}`)
	materializer := &skills.Materializer{Root: configTempDir(t), RegistryURL: skillReg.server.URL}
	off := newConfigRevisionServer(t, ctx, db, materializer, nil)
	agent := register(t, off.URL, tenant, "license-legacy").Agent
	path := revisionPath(tenant, agent.ID)
	seed := createLicenseRevision(t, off.URL, agent.ID, "seed", "legacy", unannotated)
	call(t, off.URL, "POST", path+"/seed/activate", adminToken, nil, 200, nil)
	// Historical approval for the ready layer in use at rollout.
	seedReadyLicenseBasis(t, ctx, conn, tenant, agent.ID, seed.RevisionID, seed.Digest, "legacy-key", "sha256:"+strings.Repeat("a", 64), store.ReadySkillLicenseBasisHistorical)
	publisher := &registry.Publisher{Store: db, EnforceSkillLicense: true}
	on := httptest.NewServer(api.API{Store: db, AdminToken: adminToken, Skills: materializer,
		ConfigBundles: &api.ConfigBundleActivation{Publisher: publisher, Timeout: 2 * time.Second}}.Router())
	defer on.Close()
	assertActive := func(want string) {
		t.Helper()
		if got := activeRevisionID(t, off.URL, agent.ID); got != want {
			t.Fatalf("active revision = %q, want %q", got, want)
		}
	}
	// A new activation reusing the same ready bytes must be re-authorized.
	twin := createLicenseRevision(t, off.URL, agent.ID, "twin", "legacy", unannotated)
	if twin.Digest != seed.Digest {
		t.Fatalf("twin digest %s != seed digest %s", twin.Digest, seed.Digest)
	}
	resp := adminRaw(t, on.URL, "POST", path+"/twin/activate", adminToken, "", 400)
	if string(resp.body) != `{"error":"invalid skill artifact"}` {
		t.Fatalf("twin denial body = %s", resp.body)
	}
	assertActive("seed")
	// A new tenant cannot inherit the historical basis either.
	call(t, off.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	otherAgent := register(t, off.URL, "other", "other-agent").Agent
	otherRev, err := db.CreateConfigRevision(ctx, "other", otherAgent.ID, "rev",
		json.RawMessage(fmt.Sprintf(`{"prompt":"legacy","skills":[{"image":%q}]}`, unannotated)), "test", false)
	mustTestErr(t, err)
	adminRaw(t, on.URL, "POST", revisionPath("other", otherAgent.ID)+"/"+otherRev.RevisionID+"/activate", adminToken, "", 400)
	assertActive("seed")
	// Re-annotated package with a new OCI digest switches normally.
	publisher.TrustedSkillRepositories = []string{"registry.test/skills/legacy"}
	createLicenseRevision(t, off.URL, agent.ID, "reannotated", "legacy", annotated)
	call(t, on.URL, "POST", path+"/reannotated/activate", adminToken, nil, 200, nil)
	assertActive("reannotated")
	var basis int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.ready_skill_license_basis WHERE tenant_id = $1`, tenant).Scan(&basis); err != nil || basis != 1 {
		t.Fatalf("basis rows = %d, %v, want 1", basis, err)
	}
}
