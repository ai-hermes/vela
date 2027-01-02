//go:build integration

package integration

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
)

func configTempDir(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() {
		_ = filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if entry.IsDir() {
				_ = os.Chmod(current, 0o700)
			} else {
				_ = os.Chmod(current, 0o600)
			}
			return nil
		})
	})
	return root
}

func newConfigRevisionServer(t *testing.T, ctx context.Context, db *store.Store, materializer *skills.Materializer, logger *slog.Logger) *httptest.Server {
	t.Helper()
	return newConfigRevisionServerWithToken(t, ctx, db, materializer, logger, adminToken)
}

func newConfigRevisionServerWithToken(t *testing.T, ctx context.Context, db *store.Store, materializer *skills.Materializer, logger *slog.Logger, token string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: token, Prober: fakeProber{},
		Skills: materializer, Logger: logger,
		EventPollInterval: 10 * time.Millisecond,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func revisionPath(tenantID string, agentID uuid.UUID) string {
	return "/admin/v1/tenants/" + tenantID + "/agents/" + agentID.String() + "/config-revisions"
}

func createRevision(t *testing.T, base string, agentID uuid.UUID, body any, status int) domain.ConfigRevision {
	t.Helper()
	var response struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, base, "POST", revisionPath("integration", agentID), adminToken, body, status, &response)
	return response.Revision
}

func adminRaw(t *testing.T, base, method, path, token, body string, status int) multitenantResponse {
	t.Helper()
	headers := map[string]string{"Authorization": "Bearer " + token}
	response := multitenantDo(t, method, base+path, headers, body)
	if response.status != status {
		t.Fatalf("%s %s status=%d want=%d body=%s", method, path, response.status, status, response.body)
	}
	return response
}

func TestAgentConfigRevisionToolPolicyCompatibility(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agent := register(t, server.URL, "integration", "tool-policy-agent")
	path := revisionPath("integration", agent.Agent.ID)

	const legacy = `{"approvalConfig":{"tools":null},"toolConfig":{"allow":"read","custom":true}}`
	sum := sha256.Sum256([]byte(legacy))
	digest := "sha256:" + hex.EncodeToString(sum[:])
	// Simulate a revision created before the known fields were validated.
	if _, err := conn.Exec(ctx, `
		INSERT INTO vela.agent_config_revisions
			(tenant_id, agent_id, revision_id, status, digest, config, canonical_config, created_by)
		VALUES ('integration', $1, 'legacy', 'draft', $2, convert_from($3::bytea, 'UTF8')::jsonb, $3, 'legacy-admin')
	`, agent.Agent.ID, digest, []byte(legacy)); err != nil {
		t.Fatal(err)
	}
	var response struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "GET", path+"/legacy", adminToken, nil, 200, &response)
	if string(response.Revision.Config) != legacy || response.Revision.Digest != digest {
		t.Fatalf("legacy revision changed: %#v", response.Revision)
	}
	call(t, server.URL, "POST", path+"/legacy/activate", adminToken, nil, 200, &response)
	call(t, server.URL, "GET", path+"/active", adminToken, nil, 200, &response)
	if response.Revision.Status != "active" || string(response.Revision.Config) != legacy || response.Revision.Digest != digest {
		t.Fatalf("legacy active revision changed: %#v", response.Revision)
	}

	for _, invalid := range []struct {
		config string
		field  string
	}{
		{legacy, "toolConfig.allow"},
		{`{"toolConfig":{"deny":["mcp:store/get*"]}}`, "toolConfig.deny[0]"},
		{`{"approvalConfig":{"tools":["mcp:store/*"]}}`, "approvalConfig.tools[0]"},
	} {
		got := adminRaw(t, server.URL, "POST", path, adminToken, `{"config":`+invalid.config+`}`, 400)
		if !bytes.Contains(got.body, []byte(invalid.field)) {
			t.Errorf("error response %s did not identify %s", got.body, invalid.field)
		}
	}

	const input = `{"toolConfig":{"future":{"z":2.0,"a":"<"},"allow":["read"]},"approvalConfig":{"future":[1,true],"tools":[]}}`
	const canonical = `{"approvalConfig":{"future":[1,true],"tools":[]},"toolConfig":{"allow":["read"],"future":{"a":"<","z":2}}}`
	created := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "with-extensions", "config": json.RawMessage(input),
	}, 201)
	call(t, server.URL, "GET", path+"/with-extensions", adminToken, nil, 200, &response)
	sum = sha256.Sum256([]byte(canonical))
	if string(created.Config) != canonical || string(response.Revision.Config) != canonical ||
		created.Digest != "sha256:"+hex.EncodeToString(sum[:]) || response.Revision.Digest != created.Digest {
		t.Fatalf("extension config failed canonical round trip: created %s, read %s", created.Config, response.Revision.Config)
	}
}

func TestAgentConfigRevisionsLifecycleInvariantsAndMigration(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != migrations.Version {
		t.Fatalf("schema version = %d, want %d", version, migrations.Version)
	}
	if migrations.Version != 64 {
		t.Fatalf("migrations.Version = %d, want 64", migrations.Version)
	}
	agentA := register(t, server.URL, "integration", "config-agent-a")
	agentB := register(t, server.URL, "integration", "config-agent-b")
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	var otherKey domain.APIKey
	call(t, server.URL, "POST", "/admin/v1/tenants/other/api-keys", adminToken, nil, 201, &otherKey)
	register(t, server.URL, "other", "config-agent-other")

	// Admin-only: tenant key cannot create/list revisions; admin token cannot
	// call the tenant active lookup.
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID), testAPIToken,
		map[string]any{"config": map[string]any{"prompt": "x"}}, 401, nil)
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID), testAPIToken, nil, 401, nil)
	call(t, server.URL, "GET", "/v1/agents/"+agentA.Agent.ID.String()+"/config-revisions/active", adminToken, nil, 401, nil)

	rev1 := createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-a1",
		"config": map[string]any{
			"prompt":   "hello",
			"metadata": map[string]any{"b": 2, "a": map[string]any{"y": true, "x": 1}},
		},
	}, 201)
	if rev1.Status != "draft" || !strings.HasPrefix(rev1.CreatedBy, "admin-token:") || !strings.HasPrefix(rev1.Digest, "sha256:") || len(rev1.Digest) != 71 {
		t.Fatalf("unexpected created revision: %#v", rev1)
	}
	if len(rev1.Aliases) != 0 {
		t.Fatalf("unexpected aliases: %#v", rev1.Aliases)
	}
	// Same revisionId is scoped to (tenant, agent).
	createRevision(t, server.URL, agentB.Agent.ID, map[string]any{
		"revisionId": "rev-a1", "config": map[string]any{"prompt": "other agent"},
	}, 201)
	// Duplicate revisionId for the same agent conflicts.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-a1", "config": map[string]any{"prompt": "dup"},
	}, 409)
	// Invalid config, revisionId and self alias fail validation.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-invalid", "config": map[string]any{"prompt": "x", "unknown": true},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "bad id", "config": map[string]any{"prompt": "x"},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "active", "config": map[string]any{"prompt": "x"},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-self", "config": map[string]any{"subagents": map[string]string{"self": agentA.Agent.ID.String()}},
	}, 400)

	// Canonicalization (RFC 8785 JCS): key order/whitespace/number form does
	// not change the digest, and the returned config bytes hash to digest.
	rawOne := adminRaw(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID), adminToken,
		`{"revisionId":"rev-order-1","config":{"prompt":"canon<&> ","modelParams":{"ratio":1.50},"metadata":{"b":2,"a":1}}}`, 201)
	var parsedOne struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	if err := json.Unmarshal(rawOne.body, &parsedOne); err != nil {
		t.Fatal(err)
	}
	if integrationDigest([]byte(parsedOne.Revision.Config)) != parsedOne.Revision.Digest {
		t.Fatalf("returned config bytes hash %s, digest %s", integrationDigest([]byte(parsedOne.Revision.Config)), parsedOne.Revision.Digest)
	}
	if !strings.Contains(string(parsedOne.Revision.Config), `"ratio":1.5`) || strings.Contains(string(parsedOne.Revision.Config), "1.50") {
		t.Fatalf("number not canonicalized per JCS: %s", parsedOne.Revision.Config)
	}
	if !strings.Contains(string(parsedOne.Revision.Config), "canon<&> ") ||
		strings.Contains(string(parsedOne.Revision.Config), `\u003c`) || strings.Contains(string(parsedOne.Revision.Config), `\u2028`) {
		t.Fatalf("returned canonical bytes were re-escaped: %s", rawOne.body)
	}
	rawTwo := adminRaw(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID), adminToken,
		`{"config":{"metadata":{"a":1,"b":2},"prompt":"canon<&> ","modelParams":{"ratio":1.5}},"revisionId":"rev-order-2"}`, 201)
	var parsedTwo struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	if err := json.Unmarshal(rawTwo.body, &parsedTwo); err != nil {
		t.Fatal(err)
	}
	if parsedOne.Revision.Digest != parsedTwo.Revision.Digest {
		t.Fatalf("canonical digests differ: %s vs %s", parsedOne.Revision.Digest, parsedTwo.Revision.Digest)
	}
	if string(parsedOne.Revision.Config) != string(parsedTwo.Revision.Config) {
		t.Fatalf("canonical config differs: %s vs %s", parsedOne.Revision.Config, parsedTwo.Revision.Config)
	}
	// Canonical bytes survive the PostgreSQL round-trip exactly.
	roundTrip := adminRaw(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"/rev-order-1", adminToken, "", 200)
	var roundTripParsed struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	if err := json.Unmarshal(roundTrip.body, &roundTripParsed); err != nil {
		t.Fatal(err)
	}
	if string(roundTripParsed.Revision.Config) != string(parsedOne.Revision.Config) {
		t.Fatalf("round-trip config bytes changed: %s vs %s", roundTripParsed.Revision.Config, parsedOne.Revision.Config)
	}
	if integrationDigest([]byte(roundTripParsed.Revision.Config)) != roundTripParsed.Revision.Digest {
		t.Fatalf("round-trip config does not hash to digest")
	}

	pending := createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-pending", "requireApproval": true,
		"config": map[string]any{"prompt": "needs approval"},
	}, 201)
	if pending.Status != "pending_approval" {
		t.Fatalf("pending status = %q", pending.Status)
	}

	var listed struct {
		Revisions []domain.ConfigRevision `json:"revisions"`
	}
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID), adminToken, nil, 200, &listed)
	if len(listed.Revisions) < 4 {
		t.Fatalf("expected revisions, got %d", len(listed.Revisions))
	}
	var fetched struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"/rev-a1", adminToken, nil, 200, &fetched)
	if fetched.Revision.RevisionID != "rev-a1" || fetched.Revision.Digest != rev1.Digest {
		t.Fatalf("unexpected fetched revision: %#v", fetched.Revision)
	}
	call(t, server.URL, "GET", revisionPath("other", agentA.Agent.ID)+"/rev-a1", adminToken, nil, 404, nil)
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"/missing", adminToken, nil, 404, nil)

	// Activate rev1, then activate pending: previous active is archived in the
	// same transaction and exactly one active remains. pending_approval rejects
	// self-approval by the creator principal, including cookie sessions derived
	// from the same admin token, and is approved by a distinct admin credential.
	activated1 := struct {
		Revision domain.ConfigRevision `json:"revision"`
	}{}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-a1/activate", adminToken, nil, 200, &activated1)
	if activated1.Revision.Status != "active" || activated1.Revision.ActivatedAt == nil {
		t.Fatalf("activation result = %#v", activated1.Revision)
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-pending/activate", adminToken, nil, 403, nil)
	adminCookie, adminLogin := loginAdmin(t, server.URL, adminToken)
	adminHeaders := map[string]string{"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken}
	// A cookie session derived from the same admin token is the same principal
	// and must not bypass the self-approval check.
	samePrincipal := multitenantDo(t, "POST", server.URL+revisionPath("integration", agentA.Agent.ID)+"/rev-pending/activate", adminHeaders, nil)
	if samePrincipal.status != 403 {
		t.Fatalf("same admin credential cookie activation status=%d body=%s", samePrincipal.status, samePrincipal.body)
	}
	// A genuinely different admin credential is a distinct principal and can approve.
	otherAdminToken := "integration-other-admin-token-32-chars"
	otherServer := newConfigRevisionServerWithToken(t, ctx, db, nil, nil, otherAdminToken)
	call(t, otherServer.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-pending/activate", otherAdminToken, nil, 200, &activated1)
	if activated1.Revision.Status != "active" || activated1.Revision.RevisionID != "rev-pending" {
		t.Fatalf("second activation result = %#v", activated1.Revision)
	}
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"/rev-a1", adminToken, nil, 200, &fetched)
	if fetched.Revision.Status != "archived" || fetched.Revision.ArchivedAt == nil {
		t.Fatalf("previous active not archived: %#v", fetched.Revision)
	}
	var activeCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.agent_config_revisions WHERE tenant_id='integration' AND agent_id=$1 AND status='active'`, agentA.Agent.ID).Scan(&activeCount); err != nil {
		t.Fatal(err)
	}
	if activeCount != 1 {
		t.Fatalf("active revision count = %d, want 1", activeCount)
	}
	// Illegal transitions.
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-pending/activate", adminToken, nil, 409, nil)
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-pending/reject", adminToken, map[string]string{"reason": "no"}, 409, nil)
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-a1/activate", adminToken, nil, 409, nil)

	// Reject / archive transitions.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{"revisionId": "rev-reject", "config": map[string]any{"prompt": "r"}}, 201)
	var rejected struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-reject/reject", adminToken,
		map[string]string{"reason": "not needed"}, 200, &rejected)
	if rejected.Revision.Status != "rejected" || rejected.Revision.RejectedReason == nil || *rejected.Revision.RejectedReason != "not needed" {
		t.Fatalf("reject result = %#v", rejected.Revision)
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-reject/reject", adminToken, nil, 409, nil)
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-reject/activate", adminToken, nil, 409, nil)
	var archived struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-reject/archive", adminToken, nil, 200, &archived)
	if archived.Revision.Status != "archived" {
		t.Fatalf("archive result = %#v", archived.Revision)
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-reject/archive", adminToken, nil, 409, nil)
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-pending/archive", adminToken, nil, 200, &archived)
	if archived.Revision.Status != "archived" {
		t.Fatalf("active archive result = %#v", archived.Revision)
	}
	call(t, server.URL, "GET", "/v1/agents/"+agentA.Agent.ID.String()+"/config-revisions/active", testAPIToken, nil, 404, nil)

	// Database invariants: revision content is immutable, legal status
	// transitions are enforced, and at most one active revision exists.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{"revisionId": "rev-db-1", "config": map[string]any{"prompt": "db1"}}, 201)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{"revisionId": "rev-db-2", "config": map[string]any{"prompt": "db2"}}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-db-1/activate", adminToken, nil, 200, nil)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET config='{}'::jsonb WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='rev-db-1'`, agentA.Agent.ID); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("config immutability error = %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET canonical_config='{}'::bytea WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='rev-db-1'`, agentA.Agent.ID); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("canonical_config immutability error = %v", err)
	}
	if _, err := conn.Exec(ctx, `DELETE FROM vela.agent_config_revisions WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='rev-db-1'`, agentA.Agent.ID); err == nil || !strings.Contains(err.Error(), "deleted") {
		t.Fatalf("revision delete protection error = %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='draft' WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='rev-db-1'`, agentA.Agent.ID); err == nil || !strings.Contains(err.Error(), "invalid agent config revision status transition") {
		t.Fatalf("status transition error = %v", err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active', activated_at=clock_timestamp() WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='rev-db-2'`, agentA.Agent.ID); err == nil {
		t.Fatal("second active revision was accepted")
	}
}

func TestAgentConfigRevisionConcurrentActivationSerializes(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agent := register(t, server.URL, "integration", "concurrent-revision-agent")
	revisionIDs := []string{"rev-concurrent-a", "rev-concurrent-b"}
	for _, revisionID := range revisionIDs {
		if _, err := db.CreateConfigRevision(ctx, "integration", agent.Agent.ID, revisionID,
			json.RawMessage(`{"prompt":"`+revisionID+`"}`), "admin", false); err != nil {
			t.Fatalf("create revision %s: %v", revisionID, err)
		}
	}
	var wg sync.WaitGroup
	failures := make(chan error, len(revisionIDs))
	for _, revisionID := range revisionIDs {
		wg.Add(1)
		go func(revisionID string) {
			defer wg.Done()
			if _, err := db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, revisionID, "admin", nil); err != nil {
				failures <- err
			}
		}(revisionID)
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatalf("concurrent activation: %v", err)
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
		t.Fatalf("concurrent activation active=%d archived=%d, want 1 and 1", active, archived)
	}
}

func TestAgentConfigRevisionAliasesValidationAndResolution(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "alias-agent-a")
	agentB := register(t, server.URL, "integration", "alias-agent-b")
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	otherAgent := register(t, server.URL, "other", "alias-agent-other")

	rev := createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-alias",
		"config": map[string]any{
			"subagents": map[string]string{"analyst": agentB.Agent.ID.String(), "helper": agentB.Agent.ID.String()},
		},
	}, 201)
	if len(rev.Aliases) != 2 || rev.Aliases[0].Alias != "analyst" || rev.Aliases[1].Alias != "helper" {
		t.Fatalf("aliases = %#v", rev.Aliases)
	}
	var listed struct {
		Aliases []domain.SubagentAlias `json:"aliases"`
	}
	call(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"/rev-alias/aliases", adminToken, nil, 200, &listed)
	if len(listed.Aliases) != 2 || listed.Aliases[0].TargetAgentID != agentB.Agent.ID {
		t.Fatalf("listed aliases = %#v", listed.Aliases)
	}

	// No active revision yet -> clear error.
	if _, err := db.ResolveSubagentAlias(ctx, "integration", agentA.Agent.ID, "analyst"); !errors.Is(err, domain.ErrNoActiveConfigRevision) {
		t.Fatalf("resolve before active err = %v", err)
	}
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-alias/activate", adminToken, nil, 200, nil)
	target, err := db.ResolveSubagentAlias(ctx, "integration", agentA.Agent.ID, "analyst")
	if err != nil || target != agentB.Agent.ID {
		t.Fatalf("resolve active alias = %v, err=%v", target, err)
	}
	if _, err := db.ResolveSubagentAlias(ctx, "integration", agentA.Agent.ID, "unknown"); !errors.Is(err, domain.ErrAliasNotFound) {
		t.Fatalf("unknown alias err = %v", err)
	}
	if _, err := db.ResolveSubagentAlias(ctx, "integration", agentA.Agent.ID, "Bad_Alias"); !errors.Is(err, domain.ErrInvalidAlias) {
		t.Fatalf("invalid alias err = %v", err)
	}
	if _, err := db.ResolveSubagentAlias(ctx, "other", agentA.Agent.ID, "analyst"); !errors.Is(err, domain.ErrNoActiveConfigRevision) {
		t.Fatalf("cross-tenant resolve err = %v", err)
	}
	if _, err := db.ResolveSubagentAlias(ctx, "integration", agentB.Agent.ID, "analyst"); !errors.Is(err, domain.ErrNoActiveConfigRevision) {
		t.Fatalf("agent isolation resolve err = %v", err)
	}

	// Validation: cross-tenant target, self target, duplicate JSON key and
	// malformed alias/target are rejected at create.
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-cross", "config": map[string]any{"subagents": map[string]string{"x": otherAgent.Agent.ID.String()}},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-self2", "config": map[string]any{"subagents": map[string]string{"self": agentA.Agent.ID.String()}},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-bad-alias", "config": map[string]any{"subagents": map[string]string{"Bad_Alias": agentB.Agent.ID.String()}},
	}, 400)
	alias64 := strings.Repeat("a", 64)
	alias65 := strings.Repeat("a", 65)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-alias-64", "config": map[string]any{"subagents": map[string]string{alias64: agentB.Agent.ID.String()}},
	}, 201)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-alias-65", "config": map[string]any{"subagents": map[string]string{alias65: agentB.Agent.ID.String()}},
	}, 400)
	createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
		"revisionId": "rev-missing-target", "config": map[string]any{"subagents": map[string]string{"x": uuid.NewString()}},
	}, 400)
	adminRaw(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID), adminToken,
		`{"revisionId":"rev-dup-key","config":{"subagents":{"analyst":"`+agentB.Agent.ID.String()+`","analyst":"`+agentB.Agent.ID.String()+`"}}}`, 400)

	// Alias table constraints: duplicate key, self target, cross-tenant target
	// and malformed alias are rejected by PostgreSQL as defense in depth.
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_config_aliases (tenant_id, agent_id, revision_id, alias, target_agent_id) VALUES ('integration', $1, 'rev-alias', 'analyst', $2)`, agentA.Agent.ID, agentB.Agent.ID); err == nil {
		t.Fatal("duplicate alias row accepted")
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_config_aliases (tenant_id, agent_id, revision_id, alias, target_agent_id) VALUES ('integration', $1, 'rev-alias', 'self', $1)`, agentA.Agent.ID); err == nil {
		t.Fatal("self-target alias accepted")
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_config_aliases (tenant_id, agent_id, revision_id, alias, target_agent_id) VALUES ('integration', $1, 'rev-alias', 'cross', $2)`, agentA.Agent.ID, otherAgent.Agent.ID); err == nil {
		t.Fatal("cross-tenant alias target accepted")
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_config_aliases (tenant_id, agent_id, revision_id, alias, target_agent_id) VALUES ('integration', $1, 'rev-alias', 'Bad_Alias', $2)`, agentA.Agent.ID, agentB.Agent.ID); err == nil {
		t.Fatal("malformed alias accepted")
	}

	// Archiving the active revision removes alias resolution.
	call(t, server.URL, "POST", revisionPath("integration", agentA.Agent.ID)+"/rev-alias/archive", adminToken, nil, 200, nil)
	if _, err := db.ResolveSubagentAlias(ctx, "integration", agentA.Agent.ID, "analyst"); !errors.Is(err, domain.ErrNoActiveConfigRevision) {
		t.Fatalf("resolve after archive err = %v", err)
	}
}

func buildIntegrationSkillLayer(t *testing.T, body string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	gzipWriter := gzip.NewWriter(&buffer)
	archive := tar.NewWriter(gzipWriter)
	if err := archive.WriteHeader(&tar.Header{Name: "SKILL.md", Mode: 0o644, Size: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func integrationDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

type integrationSkillRegistry struct {
	mu             sync.Mutex
	server         *httptest.Server
	repo           string
	manifest       []byte
	manifestDigest string
	blob           []byte
	blobDigest     string
	status         int
	requests       int
	authHeaders    []string
}

func newIntegrationSkillRegistry(t *testing.T, repo string, layer []byte) *integrationSkillRegistry {
	t.Helper()
	layerDigest := integrationDigest(layer)
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    layerDigest,
			"size":      len(layer),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	registry := &integrationSkillRegistry{
		repo: repo, manifest: manifest, manifestDigest: integrationDigest(manifest),
		blob: layer, blobDigest: layerDigest,
	}
	registry.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		registry.mu.Lock()
		defer registry.mu.Unlock()
		registry.requests++
		registry.authHeaders = append(registry.authHeaders, r.Header.Get("Authorization"))
		if registry.status != 0 {
			w.WriteHeader(registry.status)
			return
		}
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		manifestPrefix := "/v2/" + registry.repo + "/manifests/"
		blobPrefix := "/v2/" + registry.repo + "/blobs/"
		switch {
		case strings.HasPrefix(r.URL.Path, manifestPrefix):
			_, _ = w.Write(registry.manifest)
		case strings.HasPrefix(r.URL.Path, blobPrefix) && strings.TrimPrefix(r.URL.Path, blobPrefix) == registry.blobDigest:
			_, _ = w.Write(registry.blob)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(registry.server.Close)
	return registry
}

func (r *integrationSkillRegistry) imageRef() string {
	return "registry.test/" + r.repo + "@" + r.manifestDigest
}

func (r *integrationSkillRegistry) requestCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requests
}

func (r *integrationSkillRegistry) headers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.authHeaders...)
}

func TestAgentConfigRevisionOCISkillMaterialization(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	layer := buildIntegrationSkillLayer(t, "skill body")
	registry := newIntegrationSkillRegistry(t, "skills/demo", layer)
	root := configTempDir(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	materializer := &skills.Materializer{
		Root: root, RegistryURL: registry.server.URL,
		Credentials: map[string]skills.Credential{"reg-cred": {
			Host: strings.TrimPrefix(registry.server.URL, "http://"), Token: "registry-secret-token",
		}},
	}
	server := newConfigRevisionServer(t, ctx, db, materializer, logger)
	agent := register(t, server.URL, "integration", "skill-agent")
	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other"}, 201, nil)
	var otherKey domain.APIKey
	call(t, server.URL, "POST", "/admin/v1/tenants/other/api-keys", adminToken, nil, 201, &otherKey)

	rev := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev-skill",
		"config": map[string]any{
			"prompt": "use skill",
			"skills": []map[string]any{{
				"image": registry.imageRef(), "name": "demo", "credentialRef": "reg-cred",
			}},
		},
	}, 201)
	if registry.requestCount() != 0 {
		t.Fatal("create revision pulled skills before activation")
	}
	t.Run("budget_rejected_before_materialization", func(t *testing.T) {
		budget := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
			"revisionId": "rev-budget-skill",
			"config": map[string]any{
				"runBudget": map[string]int{"maxTokens": 1000},
				"skills":    []map[string]string{{"image": registry.imageRef(), "name": "demo", "credentialRef": "reg-cred"}},
			},
		}, 201)
		path := revisionPath("integration", agent.Agent.ID) + "/" + budget.RevisionID + "/activate"
		adminRaw(t, server.URL, "POST", path, adminToken, "", 400)
		if count := registry.requestCount(); count != 0 {
			t.Fatalf("budget revision activation made %d registry requests, want 0", count)
		}
	})
	var activated struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	rawActivated := adminRaw(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev-skill/activate", adminToken, "", 200)
	if strings.Contains(string(rawActivated.body), root) || strings.Contains(string(rawActivated.body), "materializedPath") || strings.Contains(string(rawActivated.body), `"path"`) {
		t.Fatalf("activation response exposed local cache path: %s", rawActivated.body)
	}
	if err := json.Unmarshal(rawActivated.body, &activated); err != nil {
		t.Fatal(err)
	}
	if activated.Revision.Status != "active" || activated.Revision.MaterializedAt == nil || len(activated.Revision.MaterializedSkills) != 1 {
		t.Fatalf("activation result = %#v", activated.Revision)
	}
	skill := activated.Revision.MaterializedSkills[0]
	if skill.Name != "demo" || skill.Digest != registry.manifestDigest || skill.Path != "" {
		t.Fatalf("materialized skill metadata = %#v", skill)
	}
	var skillDir string
	if err := filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && entry.Name() == "SKILL.md" {
			skillDir = filepath.Dir(current)
			return filepath.SkipAll
		}
		return nil
	}); err != nil || skillDir == "" {
		t.Fatalf("materialized skill dir not found: dir=%q err=%v", skillDir, err)
	}
	content, err := os.ReadFile(filepath.Join(skillDir, "SKILL.md"))
	if err != nil || string(content) != "skill body" {
		t.Fatalf("materialized content = %q, err=%v", content, err)
	}
	fileInfo, err := os.Stat(filepath.Join(skillDir, "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	if fileInfo.Mode().Perm() != 0o444 {
		t.Fatalf("materialized file mode = %o, want 444", fileInfo.Mode().Perm())
	}
	dirInfo, err := os.Stat(skillDir)
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o555 {
		t.Fatalf("materialized dir mode = %o, want 555", dirInfo.Mode().Perm())
	}
	for _, header := range registry.headers() {
		if header != "Bearer registry-secret-token" {
			t.Fatalf("unexpected auth header %q", header)
		}
	}
	if strings.Contains(logBuffer.String(), "registry-secret-token") || strings.Contains(logBuffer.String(), root) {
		t.Fatal("audit/log output leaked registry secret or local cache path")
	}

	// Tenant active lookup exposes config/digest but not materialized paths.
	tenantResponse := multitenantDo(t, "GET", server.URL+"/v1/agents/"+agent.Agent.ID.String()+"/config-revisions/active",
		map[string]string{"Authorization": "Bearer " + testAPIToken}, nil)
	if tenantResponse.status != 200 {
		t.Fatalf("tenant active status = %d body=%s", tenantResponse.status, tenantResponse.body)
	}
	if strings.Contains(string(tenantResponse.body), "materializedPath") || strings.Contains(string(tenantResponse.body), "materializedSkills") || strings.Contains(string(tenantResponse.body), root) {
		t.Fatalf("tenant response leaked materialization metadata: %s", tenantResponse.body)
	}
	var tenantView struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	if err := json.Unmarshal(tenantResponse.body, &tenantView); err != nil {
		t.Fatal(err)
	}
	if tenantView.Revision.Digest != rev.Digest || tenantView.Revision.Status != "active" {
		t.Fatalf("tenant active revision = %#v", tenantView.Revision)
	}
	call(t, server.URL, "GET", "/v1/agents/"+agent.Agent.ID.String()+"/config-revisions/active", otherKey.Key, nil, 404, nil)
	call(t, server.URL, "GET", "/v1/agents/"+uuid.NewString()+"/config-revisions/active", testAPIToken, nil, 404, nil)

	// Invalid skill artifact: digest mismatch rejects activation and leaves the
	// revision in draft with the previous active revision untouched.
	bad := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev-bad-skill",
		"config": map[string]any{"skills": []map[string]any{{
			"image": "registry.test/skills/demo@sha256:" + strings.Repeat("0", 64),
		}}},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev-bad-skill/activate", adminToken, nil, 400, nil)
	var fetched struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, server.URL, "GET", revisionPath("integration", agent.Agent.ID)+"/"+bad.RevisionID, adminToken, nil, 200, &fetched)
	if fetched.Revision.Status != "draft" {
		t.Fatalf("failed materialization changed status to %s", fetched.Revision.Status)
	}
	call(t, server.URL, "GET", revisionPath("integration", agent.Agent.ID)+"/active", adminToken, nil, 200, &fetched)
	if fetched.Revision.RevisionID != "rev-skill" {
		t.Fatalf("failed activation replaced active revision: %#v", fetched.Revision)
	}

	// Registry failure returns 503 and leaves the revision in draft.
	failing := newIntegrationSkillRegistry(t, "skills/fail", layer)
	failing.mu.Lock()
	failing.status = http.StatusInternalServerError
	failing.mu.Unlock()
	materializer.RegistryURL = failing.server.URL
	createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev-registry-fail",
		"config": map[string]any{"skills": []map[string]any{{
			"image": "registry.test/skills/fail@sha256:" + strings.Repeat("1", 64),
		}}},
	}, 201)
	call(t, server.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev-registry-fail/activate", adminToken, nil, 503, nil)
	call(t, server.URL, "GET", revisionPath("integration", agent.Agent.ID)+"/rev-registry-fail", adminToken, nil, 200, &fetched)
	if fetched.Revision.Status != "draft" {
		t.Fatalf("registry failure changed status to %s", fetched.Revision.Status)
	}
}

func TestAgentConfigRevisionApprovalPrincipalAndDraftDirectActivation(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agent := register(t, server.URL, "integration", "approval-agent")
	cookieA, loginA := loginAdmin(t, server.URL, adminToken)
	cookieB, loginB := loginAdmin(t, server.URL, adminToken)
	headersA := map[string]string{"Cookie": authCookieHeader(cookieA), "X-CSRF-Token": loginA.CSRFToken}
	headersB := map[string]string{"Cookie": authCookieHeader(cookieB), "X-CSRF-Token": loginB.CSRFToken}

	// Draft activation is allowed directly by its creator (no approval was requested).
	created := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID), headersA,
		map[string]any{"revisionId": "rev-draft-session", "config": map[string]any{"prompt": "draft"}})
	if created.status != 201 {
		t.Fatalf("draft create status=%d body=%s", created.status, created.body)
	}
	draftActivated := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-draft-session/activate", headersA, nil)
	if draftActivated.status != 200 {
		t.Fatalf("draft self-activate status=%d body=%s", draftActivated.status, draftActivated.body)
	}

	// pending_approval cannot be approved by the creating session, nor by
	// another session derived from the same admin token.
	pending := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID), headersA,
		map[string]any{"revisionId": "rev-pending-session", "requireApproval": true, "config": map[string]any{"prompt": "needs other"}})
	if pending.status != 201 {
		t.Fatalf("pending create status=%d body=%s", pending.status, pending.body)
	}
	selfApproval := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-session/activate", headersA, nil)
	if selfApproval.status != 403 || !strings.Contains(string(selfApproval.body), "different admin principal") {
		t.Fatalf("self approval status=%d body=%s", selfApproval.status, selfApproval.body)
	}
	secondSessionApproval := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-session/activate", headersB, nil)
	if secondSessionApproval.status != 403 || !strings.Contains(string(secondSessionApproval.body), "different admin principal") {
		t.Fatalf("same-credential second session approval status=%d body=%s", secondSessionApproval.status, secondSessionApproval.body)
	}

	// Regression: bearer creates pending_approval, then cookie login from the
	// same admin token cannot approve it.
	bearerPending := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev-pending-bearer", "requireApproval": true, "config": map[string]any{"prompt": "bearer pending"},
	}, 201)
	if !strings.HasPrefix(bearerPending.CreatedBy, "admin-token:") {
		t.Fatalf("bearer createdBy = %q", bearerPending.CreatedBy)
	}
	cookieApprove := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-bearer/activate", headersA, nil)
	if cookieApprove.status != 403 || !strings.Contains(string(cookieApprove.body), "different admin principal") {
		t.Fatalf("bearer->cookie self approval status=%d body=%s", cookieApprove.status, cookieApprove.body)
	}

	// A truly different admin credential principal can still approve.
	otherAdminToken := "integration-other-admin-token-32-chars"
	otherServer := newConfigRevisionServerWithToken(t, ctx, db, nil, nil, otherAdminToken)
	otherApproval := multitenantDo(t, "POST", otherServer.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-bearer/activate",
		map[string]string{"Authorization": "Bearer " + otherAdminToken}, nil)
	if otherApproval.status != 200 {
		t.Fatalf("different principal approval status=%d body=%s", otherApproval.status, otherApproval.body)
	}
	// And a revision created by the distinct credential cannot be self-approved
	// by that same credential, but can be approved by the original admin token.
	var otherPending struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	call(t, otherServer.URL, "POST", revisionPath("integration", agent.Agent.ID), otherAdminToken, map[string]any{
		"revisionId": "rev-pending-other", "requireApproval": true, "config": map[string]any{"prompt": "other pending"},
	}, 201, &otherPending)
	if !strings.HasPrefix(otherPending.Revision.CreatedBy, "admin-token:") || otherPending.Revision.CreatedBy == bearerPending.CreatedBy {
		t.Fatalf("other createdBy = %q (want distinct from %q)", otherPending.Revision.CreatedBy, bearerPending.CreatedBy)
	}
	call(t, otherServer.URL, "POST", revisionPath("integration", agent.Agent.ID)+"/rev-pending-other/activate", otherAdminToken, nil, 403, nil)
	approveFromOriginal := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-other/activate", headersA, nil)
	if approveFromOriginal.status != 200 {
		t.Fatalf("original admin approval of other pending status=%d body=%s", approveFromOriginal.status, approveFromOriginal.body)
	}
	// Store-level fail-closed check when approver principal is unavailable or same.
	pending2 := createRevision(t, server.URL, agent.Agent.ID, map[string]any{
		"revisionId": "rev-pending-store", "requireApproval": true, "config": map[string]any{"prompt": "store"},
	}, 201)
	if _, err := db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, pending2.RevisionID, "", nil); !errors.Is(err, domain.ErrApprovalPrincipal) {
		t.Fatalf("empty approver err = %v, want approval principal error", err)
	}
	if _, err := db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, pending2.RevisionID, pending2.CreatedBy, nil); !errors.Is(err, domain.ErrApprovalPrincipal) {
		t.Fatalf("same approver err = %v, want approval principal error", err)
	}
	// Rejecting a pending revision with the creating admin is allowed.
	rejected := multitenantDo(t, "POST", server.URL+revisionPath("integration", agent.Agent.ID)+"/rev-pending-store/reject", headersA, map[string]string{"reason": "withdraw"})
	if rejected.status != 200 {
		t.Fatalf("reject status=%d body=%s", rejected.status, rejected.body)
	}
}

func TestAgentConfigRevisionPaginationAndBatchAliases(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentA := register(t, server.URL, "integration", "page-agent-a")
	agentB := register(t, server.URL, "integration", "page-agent-b")
	createdIDs := make([]string, 0, 5)
	for i := 0; i < 5; i++ {
		id := "rev-page-" + string(rune('0'+i))
		createRevision(t, server.URL, agentA.Agent.ID, map[string]any{
			"revisionId": id,
			"config": map[string]any{
				"prompt":    "page",
				"subagents": map[string]string{"target": agentB.Agent.ID.String()},
			},
		}, 201)
		createdIDs = append(createdIDs, id)
	}
	seen := make(map[string]bool)
	var all []domain.ConfigRevision
	cursor := ""
	pages := 0
	for {
		path := revisionPath("integration", agentA.Agent.ID) + "?limit=2"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		response := adminRaw(t, server.URL, "GET", path, adminToken, "", 200)
		var page struct {
			Revisions  []domain.ConfigRevision `json:"revisions"`
			NextCursor *string                 `json:"nextCursor"`
		}
		if err := json.Unmarshal(response.body, &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Revisions) == 0 || len(page.Revisions) > 2 {
			t.Fatalf("page size = %d", len(page.Revisions))
		}
		for _, revision := range page.Revisions {
			if seen[revision.RevisionID] {
				t.Fatalf("duplicate revision %s across pages", revision.RevisionID)
			}
			seen[revision.RevisionID] = true
			if len(revision.Aliases) != 1 || revision.Aliases[0].Alias != "target" {
				t.Fatalf("batch alias missing for %s: %#v", revision.RevisionID, revision.Aliases)
			}
			all = append(all, revision)
		}
		pages++
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
		if pages > 10 {
			t.Fatal("pagination did not terminate")
		}
	}
	if len(all) != len(createdIDs) {
		t.Fatalf("listed %d revisions, want %d", len(all), len(createdIDs))
	}
	for _, id := range createdIDs {
		if !seen[id] {
			t.Fatalf("revision %s missing from paginated list", id)
		}
	}
	adminRaw(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"?limit=0", adminToken, "", 400)
	adminRaw(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"?limit=101", adminToken, "", 400)
	adminRaw(t, server.URL, "GET", revisionPath("integration", agentA.Agent.ID)+"?cursor=not-a-cursor", adminToken, "", 400)
	adminRaw(t, server.URL, "GET", revisionPath("integration", uuid.New()), adminToken, "", 404)
}

func TestRestoreConfigRevision(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	server := httptest.NewServer(api.API{Store: db, AdminToken: adminToken, Prober: fakeProber{}, AuditEventsEnabled: true}.Router())
	defer server.Close()
	id := register(t, server.URL, "integration", "restore-agent").Agent.ID
	child := register(t, server.URL, "integration", "restore-child").Agent.ID
	path := revisionPath("integration", id)
	src := createRevision(t, server.URL, id, map[string]any{
		"revisionId": "src", "config": map[string]any{
			"mcpServers": map[string]any{}, "subagents": map[string]string{"helper": child.String()},
		},
	}, 201)
	key := uuid.NewString()
	restore := func(base, token, target, k, body string, status int) multitenantResponse {
		t.Helper()
		r := multitenantDo(t, "POST", base+target+"/restore", map[string]string{
			"Authorization": "Bearer " + token, "Idempotency-Key": k,
		}, body)
		if r.status != status || bytes.Contains(r.body, []byte(key)) {
			t.Fatalf("restore status=%d want=%d body=%s", r.status, status, r.body)
		}
		return r
	}
	source := path + "/src"
	restore(server.URL, adminToken, source, "", "", 400)
	restore(server.URL, adminToken, source, key, "null", 400)
	restore(server.URL, adminToken, source, key, `{"requireApproval":false}`, 400)
	restore(server.URL, adminToken, source, key, "", 409)
	call(t, server.URL, "POST", source+"/activate", adminToken, nil, 200, nil)
	restore(server.URL, adminToken, source, key, "", 409)
	call(t, server.URL, "POST", source+"/archive", adminToken, nil, 200, nil)
	first := restore(server.URL, adminToken, source, key, "{}", 201)
	var result struct {
		Revision domain.ConfigRevision `json:"revision"`
	}
	if err := json.Unmarshal(first.body, &result); err != nil {
		t.Fatal(err)
	}
	r := result.Revision
	loc := first.headers.Get("Location")
	if r.Status != "pending_approval" || r.RestoredFrom != "src" || !strings.HasPrefix(r.RevisionID, "rev_") ||
		loc != path+"/"+r.RevisionID || r.Digest != src.Digest || !bytes.Equal(r.Config, src.Config) ||
		len(r.Aliases) != 1 || r.Aliases[0].TargetAgentID != child || r.ActivatedAt != nil || r.ArchivedAt != nil {
		t.Fatalf("unexpected restored copy %s at %s", first.body, loc)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET restore_idempotency_key=gen_random_uuid()
		WHERE tenant_id='integration' AND agent_id=$1 AND revision_id=$2`, id, r.RevisionID); err == nil {
		t.Fatal("mutable restore key")
	}
	restore(server.URL, adminToken, path+"/missing", key, "", 404)
	restore(server.URL, adminToken, revisionPath("other", id)+"/src", key, "", 404)
	restore(server.URL, adminToken, revisionPath("integration", child)+"/src", key, "", 404)
	conflict := restore(server.URL, adminToken, loc, key, "", 409)
	if string(conflict.body) != `{"error":"idempotency key conflict"}` {
		t.Fatal(string(conflict.body))
	}
	const otherToken = "integration-other-admin-token-32-chars"
	other := newConfigRevisionServerWithToken(t, ctx, db, nil, nil, otherToken)
	restore(other.URL, otherToken, source, key, "", 409)
	call(t, server.URL, "POST", loc+"/activate", adminToken, nil, 403, nil)
	call(t, other.URL, "POST", loc+"/activate", otherToken, nil, 200, nil)
	replay := restore(server.URL, adminToken, source, key, "", 200)
	if replay.headers.Get("Location") != loc || !bytes.Contains(replay.body, []byte(`"status":"active"`)) {
		t.Fatal(string(replay.body))
	}
	for _, suffix := range []string{"", "/active", "/" + r.RevisionID} {
		got := adminRaw(t, server.URL, "GET", path+suffix, adminToken, "", 200)
		if !bytes.Contains(got.body, []byte(`"restoredFrom":"src"`)) {
			t.Fatal(string(got.body))
		}
	}
	cookie, login := loginAdmin(t, server.URL, adminToken)
	headers := map[string]string{"Cookie": authCookieHeader(cookie), "Idempotency-Key": key}
	if got := multitenantDo(t, "POST", server.URL+source+"/restore", headers, nil); got.status != 403 {
		t.Fatalf("missing CSRF token: %d", got.status)
	}
	headers["X-CSRF-Token"] = login.CSRFToken
	if got := multitenantDo(t, "POST", server.URL+source+"/restore", headers, nil); got.status != 200 || got.headers.Get("Location") != loc {
		t.Fatalf("cookie replay: %d %s", got.status, got.body)
	}
	if _, err := db.AppendPendingAuditEvents(ctx, 50); err != nil {
		t.Fatal(err)
	}
	var page struct {
		Items []struct {
			Event, Actor, Result string
			Attrs                map[string]string
		}
	}
	call(t, server.URL, "GET", "/v1/audit-events", testAPIToken, nil, 200, &page)
	var successes, failures int
	for _, e := range page.Items {
		if e.Event != "config_revision.restore" {
			continue
		}
		if e.Actor != "admin" || e.Attrs["agentId"] != id.String() {
			t.Fatalf("invalid restore actor or agent: %+v", e)
		}
		if e.Result == "success" {
			successes++
			if len(e.Attrs) != 3 || e.Attrs["revisionId"] != r.RevisionID || e.Attrs["restoredFrom"] != "src" {
				t.Fatalf("restore projection: %+v", e)
			}
		} else if e.Result == "failure" {
			failures++
			if len(e.Attrs) != 2 || (e.Attrs["restoredFrom"] != "src" && e.Attrs["restoredFrom"] != r.RevisionID) {
				t.Fatalf("failure projection: %+v", e)
			}
		}
	}
	// Two ineligible states and two key conflicts. Missing sources stay private.
	if successes != 1 || failures != 4 {
		t.Fatalf("restore successes=%d failures=%d", successes, failures)
	}
	// A second key racing on the same archived source creates one additional copy.
	newKey := uuid.New()
	type outcome struct {
		rev     domain.ConfigRevision
		created bool
		err     error
	}
	results := make(chan outcome, 4)
	for range cap(results) {
		go func() {
			rev, created, err := db.RestoreConfigRevision(ctx, "integration", id, "src", r.CreatedBy, newKey)
			results <- outcome{rev, created, err}
		}()
	}
	var created int
	var target string
	for range cap(results) {
		got := <-results
		if got.err != nil || got.rev.RevisionID == r.RevisionID || target != "" && target != got.rev.RevisionID {
			t.Fatalf("concurrent restore: %+v", got)
		}
		target = got.rev.RevisionID
		if got.created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created %d copies", created)
	}
}
