//go:build integration

// VELA-88: P2b2 activation pre-verification (test-only patch, no production
// code, migration or public config is touched).
//
// This file verifies, on current main, the existing transaction boundary and
// error branches of control-plane config activation before VELA-71 wires the
// synchronous build+push of revision config bundles into it:
//
//  1. failure preserves the previous active revision (the "original active" is
//     kept and still resolvable, the failed target stays draft),
//  2. retry of the same activation succeeds after the transient failure
//     clears, atomically archiving the previous active,
//  3. switch-off behavior: activation today never writes vela.config_bundles
//     rows and never contacts a config-bundle registry — the baseline that
//     VELA-71's default-off switch must preserve.
//
// Measured here vs deferred to VELA-71 (distinction required by VELA-88):
//
//   - MEASURED on current main: skill-materialization failure (registry HTTP 500
//     -> 503, unresolvable digest -> 400) preserves active; retry after the
//     transient failure succeeds; validation rejects before any mutation
//     (run budget, skills-not-materialized); context cancellation aborts before
//     any mutation; concurrent activations serialize to exactly one active
//     (already covered by TestAgentConfigRevisionConcurrentActivationSerializes).
//
//   - DEFERRED to VELA-71 (cannot be measured on current main — nothing is
//     wired yet): config-bundle registry push timeout / network failure mapping
//     to 503 {"error":"config bundle materialization failed"}; switch-on build
//
//   - push persisting config_bundles rows and marking them ready before
//     ActivateConfigRevision; retry after a failed push reusing the same
//     revision. Those tests belong with the wiring PR, not this one.
//
// Injection points for VELA-71 (where the switch-on path lands):
//
//   - toggle read: control-plane/internal/api/revisions.go activateConfigRevision,
//     before a.Skills.Materialize (line 378); default-off, VELA-63 switch style.
//     When off the handler must behave exactly as today (these tests pin that).
//   - build+push: between a.Skills.Materialize (api/revisions.go:378) and
//     store.ActivateConfigRevision (api/revisions.go:388). configbundle.Builder
//     and registry.Pusher already exist on main (#244/#247); the wiring must map
//     Pusher/PushError or timeout to 503 with the body
//     {"error":"config bundle materialization failed"}.
//   - transaction boundary: store.ActivateConfigRevision
//     (control-plane/internal/store/revisions.go:226) archives the previous
//     active (line 262) and activates the target (line 277) inside one
//     ReadCommitted transaction with LockAgentForUpdate (line 233); every
//     failure path rolls back, so the original active survives. The only
//     statements after the archive are the activate query (line 277, which
//     errors pgx.ErrNoRows -> ErrConfigTransition only if the target row
//     vanished, impossible while delete protection holds) and alias loading
//     (DB error -> rollback); there is no post-archive success path that can
//     drop the previous active. This is code evidence, not simulation: the
//     failure-after-archive cut cannot be forced without a production hook,
//     so the invariant is pinned by the observable API/store tests below plus
//     the existing concurrent-serialization test.
package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func countConfigBundles(t *testing.T, conn *pgx.Conn, tenantID string) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(context.Background(),
		`SELECT count(*) FROM vela.config_bundles WHERE tenant_id = $1`, tenantID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func activeRevisionID(t *testing.T, base string, agentID uuid.UUID) string {
	t.Helper()
	var response struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, base, "GET", revisionPath("integration", agentID)+"/active", adminToken, nil, 200, &response)
	return response.Revision.RevisionID
}

func revisionStatus(t *testing.T, base string, agentID uuid.UUID, revisionID string) string {
	t.Helper()
	var response struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, base, "GET", revisionPath("integration", agentID)+"/"+revisionID, adminToken, nil, 200, &response)
	return response.Revision.Status
}

func newSkillMaterializer(t *testing.T, registryURL string) *skills.Materializer {
	t.Helper()
	return &skills.Materializer{
		Root: configTempDir(t), RegistryURL: registryURL,
		Credentials: map[string]skills.Credential{"reg-cred": {
			Host: strings.TrimPrefix(registryURL, "http://"), Token: "registry-secret-token",
		}},
	}
}

// TestConfigActivationFailurePreservesActiveAndRetrySucceeds is the reusable
// fixture for VELA-71's acceptance item "4xx/503/保留原 active/重试":
// a transient materialization failure must keep the original active revision
// and the same activation retried later must succeed.
func TestConfigActivationFailurePreservesActiveAndRetrySucceeds(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	layer := buildIntegrationSkillLayer(t, "skill body")
	// Both fakes serve the same repo and content so the retry can re-resolve
	// the same image reference against the healthy registry.
	healthy := newIntegrationSkillRegistry(t, "skills/demo", layer)
	failing := newIntegrationSkillRegistry(t, "skills/demo", layer)
	materializer := newSkillMaterializer(t, healthy.server.URL)
	server := newConfigRevisionServer(t, ctx, db, materializer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent := register(t, server.URL, "integration", "tck-activation-retry-agent")

	// Baseline active: rev1 (no skills).
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev1", "config": map[string]any{"prompt": "first"},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev1/activate", adminToken, nil, 200, nil)
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev1" {
		t.Fatalf("active after rev1 activation = %q", got)
	}
	// No-skills activation must not contact the wired registry at all.
	if got := healthy.requestCount(); got != 0 {
		t.Fatalf("no-skill activation contacted the wired registry %d times, want 0", got)
	}

	// rev2 declares a skill resolved against a registry that fails during
	// materialization -> 503; the original active must survive and rev2 stays
	// draft, and the switch-off path must not persist any config bundle.
	// No credentialRef is used (the fake registry requires no auth), matching
	// the existing rev-registry-fail fixture.
	materializer.RegistryURL = failing.server.URL
	failing.mu.Lock()
	failing.status = http.StatusInternalServerError
	failing.mu.Unlock()
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev2",
		"config": map[string]any{
			"prompt": "second",
			"skills": []map[string]any{{"image": healthy.imageRef()}},
		},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev2/activate", adminToken, nil, 503, nil)
	// The failure branch really went through the wired registry: the 503 must
	// be caused by registry contact, not by a pre-registry rejection.
	if got := failing.requestCount(); got == 0 {
		t.Fatal("failed activation made no requests to the failing registry")
	}
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev1" {
		t.Fatalf("failed activation replaced active: got %q want rev1", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev2"); got != "draft" {
		t.Fatalf("failed activation changed rev2 status to %q", got)
	}
	if got := countConfigBundles(t, conn, "integration"); got != 0 {
		t.Fatalf("failed activation persisted %d config_bundles rows, want 0", got)
	}

	// Transient failure clears: retry of the SAME activation succeeds and
	// atomically archives the previous active; exactly one active remains.
	materializer.RegistryURL = healthy.server.URL
	failing.mu.Lock()
	failing.status = 0
	failing.mu.Unlock()
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev2/activate", adminToken, nil, 200, nil)
	// The retry genuinely re-pulled from the healthy wired registry.
	if got := healthy.requestCount(); got == 0 {
		t.Fatal("successful retry made no requests to the healthy registry")
	}
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev2" {
		t.Fatalf("active after retry = %q, want rev2", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev1"); got != "archived" {
		t.Fatalf("previous active after retry = %q, want archived", got)
	}
	var active, archived int
	if err := conn.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE status='active'),
		count(*) FILTER (WHERE status='archived')
		FROM vela.agent_config_revisions WHERE tenant_id='integration' AND agent_id=$1`,
		agent.Agent.ID).Scan(&active, &archived); err != nil {
		t.Fatal(err)
	}
	if active != 1 || archived != 1 {
		t.Fatalf("after retry active=%d archived=%d, want 1 and 1", active, archived)
	}
	if got := countConfigBundles(t, conn, "integration"); got != 0 {
		t.Fatalf("successful retry persisted %d config_bundles rows, want 0", got)
	}

	// Invalid input (unresolvable skill digest) -> 400; the active revision
	// and the target's draft status are both preserved.
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev3",
		"config": map[string]any{
			"skills": []map[string]any{{"image": "registry.test/skills/demo@sha256:" + strings.Repeat("0", 64)}},
		},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev3/activate", adminToken, nil, 400, nil)
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev2" {
		t.Fatalf("invalid-input activation replaced active: got %q want rev2", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev3"); got != "draft" {
		t.Fatalf("invalid-input activation changed rev3 status to %q", got)
	}
}

// TestConfigActivationSwitchOffBaseline pins the "switch off == today" contract
// for VELA-71's default-off toggle. The skill registry is the ONLY registry
// reachable from the served activation path on current main — it is wired
// through the materializer's RegistryURL injection point (api.API.Skills ->
// skills.Materializer.RegistryURL). Its request count is therefore the
// discriminating probe: no-skills activation must contact no registry at all,
// and a skills activation may contact exactly this one for materialization.
// A config-bundle registry cannot be wired today because build+push is not
// called anywhere on main; bundle-registry traffic assertions belong to the
// switch-on tests at the new injection point (VELA-71).
func TestConfigActivationSwitchOffBaseline(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	layer := buildIntegrationSkillLayer(t, "skill body")
	skillRegistry := newIntegrationSkillRegistry(t, "skills/demo", layer)
	materializer := newSkillMaterializer(t, skillRegistry.server.URL)
	server := newConfigRevisionServer(t, ctx, db, materializer, slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent := register(t, server.URL, "integration", "tck-switch-off-agent")

	// Plain activation (no skills): zero registry traffic through the wired
	// injection point.
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "plain", "config": map[string]any{"prompt": "p"},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/plain/activate", adminToken, nil, 200, nil)
	if got := skillRegistry.requestCount(); got != 0 {
		t.Fatalf("no-skill activation contacted the wired registry %d times, want 0", got)
	}

	// Skill activation: the wired registry sees exactly the materialization
	// pulls (manifest + blob) and nothing else.
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "with-skills",
		"config": map[string]any{
			"prompt": "s",
			"skills": []map[string]any{{"image": skillRegistry.imageRef(), "name": "demo", "credentialRef": "reg-cred"}},
		},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/with-skills/activate", adminToken, nil, 200, nil)
	if got := skillRegistry.requestCount(); got == 0 {
		t.Fatal("skills activation made no requests to the wired registry")
	}

	// Switch-off contract: no config bundle is persisted by any activation.
	if got := countConfigBundles(t, conn, "integration"); got != 0 {
		t.Fatalf("switch-off activation persisted %d config_bundles rows, want 0", got)
	}
}

// TestConfigActivationStoreTransactionBoundary drives the store transaction
// directly with local fakes: validation and context errors abort before the
// archive mutation, and a retry with a valid materialization succeeds.
func TestConfigActivationStoreTransactionBoundary(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agent := register(t, server.URL, "integration", "tck-store-boundary-agent")
	tenant := "integration"

	if _, err := db.CreateConfigRevision(ctx, tenant, agent.Agent.ID, "rev1",
		json.RawMessage(`{"prompt":"first"}`), "admin", false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ActivateConfigRevision(ctx, tenant, agent.Agent.ID, "rev1", "admin", nil); err != nil {
		t.Fatal(err)
	}
	skillImage := "registry.test/skills/demo@sha256:" + strings.Repeat("1", 64)
	if _, err := db.CreateConfigRevision(ctx, tenant, agent.Agent.ID, "rev2",
		json.RawMessage(`{"prompt":"second","skills":[{"image":"`+skillImage+`"}]}`), "admin", false); err != nil {
		t.Fatal(err)
	}

	// Validation failure (skills declared, nothing materialized) aborts BEFORE
	// the archive mutation: active stays rev1, rev2 stays draft.
	if _, err := db.ActivateConfigRevision(ctx, tenant, agent.Agent.ID, "rev2", "admin", nil); !errors.Is(err, domain.ErrSkillsNotMaterialized) {
		t.Fatalf("expected ErrSkillsNotMaterialized, got %v", err)
	}
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev1" {
		t.Fatalf("validation failure replaced active: got %q want rev1", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev2"); got != "draft" {
		t.Fatalf("validation failure changed rev2 status to %q", got)
	}

	// Retry with a local fake materialization succeeds and archives rev1.
	fake := &domain.ConfigMaterialization{Skills: []domain.MaterializedSkill{
		{Name: "demo", Image: skillImage, Digest: "sha256:" + strings.Repeat("1", 64)},
	}}
	if _, err := db.ActivateConfigRevision(ctx, tenant, agent.Agent.ID, "rev2", "admin", fake); err != nil {
		t.Fatalf("retry activation: %v", err)
	}
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev2" {
		t.Fatalf("active after retry = %q, want rev2", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev1"); got != "archived" {
		t.Fatalf("previous active after retry = %q, want archived", got)
	}

	// Context cancellation aborts before any mutation.
	if _, err := db.CreateConfigRevision(ctx, tenant, agent.Agent.ID, "rev3",
		json.RawMessage(`{"prompt":"third"}`), "admin", false); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.ActivateConfigRevision(cancelled, tenant, agent.Agent.ID, "rev3", "admin", nil); err == nil {
		t.Fatal("cancelled-context activation succeeded")
	}
	if got := activeRevisionID(t, server.URL, agent.Agent.ID); got != "rev2" {
		t.Fatalf("cancelled activation replaced active: got %q want rev2", got)
	}
	if got := revisionStatus(t, server.URL, agent.Agent.ID, "rev3"); got != "draft" {
		t.Fatalf("cancelled activation changed rev3 status to %q", got)
	}
	if got := countConfigBundles(t, conn, tenant); got != 0 {
		t.Fatalf("store-boundary activation persisted %d config_bundles rows, want 0", got)
	}
}
