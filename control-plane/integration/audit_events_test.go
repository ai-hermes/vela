//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/errgroup"
)

func TestSkillLicenseAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	const tenant = "integration"
	const archiveBody = "archive-body-private"
	const annotation = "annotation-private"
	layer := buildIntegrationSkillLayer(t, archiveBody)
	skillReg := newLicenseTestRegistry(t)
	denied := skillReg.add(t, "skills/denied", layer,
		`{"org.opencontainers.image.licenses":"`+annotation+`","io.vela.skill.redistributable":"true"}`)
	allowed := skillReg.add(t, "skills/allowed", layer,
		`{"org.opencontainers.image.licenses":"MIT","io.vela.skill.redistributable":"true"}`)
	approvalLeaf := skillReg.add(t, "skills/approved", layer, `{"ignored":"`+annotation+`"}`)
	_, leafDigest, _ := strings.Cut(approvalLeaf, "@")
	leafPath := "/v2/skills/approved/manifests/" + leafDigest
	skillReg.mu.Lock()
	index := []byte(fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json",
		"manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"size":%d}]}`,
		leafDigest, len(skillReg.manifests[leafPath])))
	indexDigest := integrationDigest(index)
	skillReg.manifests["/v2/skills/approved/manifests/"+indexDigest] = index
	skillReg.mu.Unlock()
	approved := "registry.test/skills/approved@" + indexDigest
	materializer := newSkillMaterializer(t, skillReg.server.URL)
	pusher, writes := newLicenseBundlePusher(t)
	publisher := &registry.Publisher{
		Store: db, Pusher: pusher, EnforceSkillLicense: true,
		ApprovedSkills: []string{approved}, TrustedSkillRepositories: []string{"registry.test/skills/allowed"},
	}
	server := httptest.NewServer(api.API{Store: db, AdminToken: adminToken, Prober: fakeProber{},
		AuditEventsEnabled: true, Skills: materializer,
		ConfigBundles: &api.ConfigBundleActivation{Publisher: publisher}}.Router())
	defer server.Close()
	agentID := register(t, server.URL, tenant, "license-audit").Agent.ID
	activate := func(revisionID string, status int) {
		t.Helper()
		call(t, server.URL, http.MethodPost, revisionPath(tenant, agentID)+"/"+revisionID+"/activate", adminToken, nil, status, nil)
	}
	assertStatus := func(rev domain.ConfigRevision, want string) {
		t.Helper()
		current, err := db.GetConfigRevision(ctx, tenant, agentID, rev.RevisionID)
		mustTestErr(t, err)
		if current.Status != want {
			t.Fatalf("revision %s status = %s, want %s", rev.RevisionID, current.Status, want)
		}
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := conn.Exec(ctx, sql, args...)
		mustTestErr(t, err)
	}

	rejected := createLicenseRevision(t, server.URL, agentID, "rejected", "rejected", denied)
	activate(rejected.RevisionID, 400)
	assertStatus(rejected, domain.ConfigRevisionStatusDraft)
	revision := createRevision(t, server.URL, agentID, map[string]any{"revisionId": "approved", "config": map[string]any{
		"skills": []map[string]string{{"image": approved, "credentialRef": "reg-cred"}, {"image": allowed}},
	}}, 201)
	exec(`CREATE FUNCTION vela.test_reject_license_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'test rejected license audit insert'; END; $$;
		CREATE TRIGGER test_reject_license_audit BEFORE INSERT ON vela.audit_outbox
			FOR EACH ROW WHEN (NEW.result = 'success' AND NEW.attrs ? 'skillLicenseDecisions')
			EXECUTE FUNCTION vela.test_reject_license_audit()`)
	activate(revision.RevisionID, 503)
	assertStatus(revision, domain.ConfigRevisionStatusDraft)
	exec(`DROP TRIGGER test_reject_license_audit ON vela.audit_outbox`)
	activate(revision.RevisionID, 200)
	activate(revision.RevisionID, 409)
	if writes.Load() != 0 {
		t.Fatal("read-only activation published a bundle")
	}

	insertDedicatedBinding(t, ctx, conn, agentID, "license-audit", "license-audit-uid", "suspended")
	aggregate, err := db.GetAggregateBinding(ctx, tenant, agentID, "mem-license-audit")
	mustTestErr(t, err)
	binding, err := db.GetBinding(ctx, *aggregate.ActiveBindingID)
	mustTestErr(t, err)
	mustTestErr(t, db.ObserveBindingConfigGate(ctx, binding, domain.BindingConfigGate{
		Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now(),
	}))
	planner := worker.ConfigReconciler{
		Store: db, Publisher: publisher, Skills: materializer, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Profiles:      map[string]actor.Profile{"substrate": {SubstrateVersion: domain.ConfigImageVolumeVersion}},
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) { return true, nil },
	}
	reconcile := func() {
		t.Helper()
		exec(`UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp()
			WHERE binding_id = $1 AND status = 'retry_wait'`, binding.ID)
		mustTestErr(t, planner.Reconcile(ctx))
	}
	publisher.ApprovedSkills = nil
	reconcile()
	reconcile()
	if writes.Load() != 0 {
		t.Fatal("rejected reconciliation published a bundle")
	}
	publisher.ApprovedSkills = []string{approved}
	exec(`CREATE TRIGGER test_reject_license_audit BEFORE INSERT ON vela.audit_outbox
		FOR EACH ROW WHEN (NEW.event = 'config_bundle.publish' AND NEW.result = 'success')
		EXECUTE FUNCTION vela.test_reject_license_audit()`)
	reconcile()
	status, _, _, _, err := db.ConfigLayer(ctx, tenant, revision.Digest)
	mustTestErr(t, err)
	if status == "ready" {
		t.Fatal("background publication became ready despite failed audit insert")
	}
	exec(`DROP TRIGGER test_reject_license_audit ON vela.audit_outbox`)
	exec(`UPDATE vela.config_bundles SET retry_at = clock_timestamp() WHERE tenant_id = $1 AND config_digest = $2`,
		tenant, revision.Digest)
	reconcile()
	status, _, _, _, err = db.ConfigLayer(ctx, tenant, revision.Digest)
	mustTestErr(t, err)
	if status != "ready" {
		t.Fatalf("background publication status = %s, want ready", status)
	}
	published := writes.Load()
	exec(`DELETE FROM vela.ready_skill_license_basis WHERE tenant_id = $1 AND revision_id = $2`, tenant, revision.RevisionID)
	reconcile()
	if published == 0 || writes.Load() != published {
		t.Fatalf("background publish/replay writes = %d/%d", published, writes.Load())
	}

	checkAudit := func(event, result string, rev domain.ConfigRevision, want ...domain.SkillLicenseAuditDecision) {
		t.Helper()
		rows, err := conn.Query(ctx, `SELECT actor, attrs FROM vela.audit_outbox
			WHERE tenant_id = $1 AND event = $2 AND result = $3 AND attrs->>'revisionId' = $4`,
			tenant, event, result, rev.RevisionID)
		mustTestErr(t, err)
		defer rows.Close()
		if !rows.Next() {
			t.Fatalf("missing %s %s for %s: %v", event, result, rev.RevisionID, rows.Err())
		}
		var actor string
		var raw []byte
		mustTestErr(t, rows.Scan(&actor, &raw))
		if rows.Next() {
			t.Fatalf("duplicate %s %s for %s", event, result, rev.RevisionID)
		}
		mustTestErr(t, rows.Err())
		var attrs struct {
			AgentID               string
			ConfigDigest          string
			SkillLicenseDecisions []domain.SkillLicenseAuditDecision
		}
		mustTestErr(t, json.Unmarshal(raw, &attrs))
		wantActor := "admin"
		if event == "config_bundle.publish" {
			wantActor = "system"
		}
		if actor != wantActor || attrs.AgentID != agentID.String() || attrs.ConfigDigest != rev.Digest {
			t.Fatalf("unexpected %s evidence: actor=%s attrs=%s", event, actor, raw)
		}
		got := make(map[string]domain.SkillLicenseAuditDecision)
		for _, decision := range attrs.SkillLicenseDecisions {
			got[decision.Image] = decision
		}
		for _, decision := range want {
			if got[decision.Image] != decision {
				t.Errorf("%s decision = %+v, want %+v", event, got[decision.Image], decision)
			}
		}
		if len(attrs.SkillLicenseDecisions) != len(want) {
			t.Errorf("%s decisions = %+v, want %+v", event, attrs.SkillLicenseDecisions, want)
		}
		for _, secret := range []string{annotation, archiveBody, "reg-cred", "registry-secret-token", materializer.Root} {
			if bytes.Contains(raw, []byte(secret)) {
				t.Errorf("%s contains private input %q", event, secret)
			}
		}
	}
	_, deniedDigest, _ := strings.Cut(denied, "@")
	checkAudit("config_revision.activate", "failure", rejected, domain.SkillLicenseAuditDecision{
		Image: denied, LeafDigest: deniedDigest, Source: "oci_manifest", PolicyVersion: "v1",
		Decision: "deny", ReasonCode: "spdx_not_allowed",
	})
	_, allowedDigest, _ := strings.Cut(allowed, "@")
	manifestDecision := domain.SkillLicenseAuditDecision{Image: allowed, LeafDigest: allowedDigest, Source: "oci_manifest",
		SPDXID: "MIT", PolicyVersion: "v1", Decision: "allow", ReasonCode: "allowed_by_manifest"}
	approvalDecision := domain.SkillLicenseAuditDecision{Image: approved, LeafDigest: leafDigest, Source: "operations_approval",
		PolicyVersion: "v1", Decision: "allow", ReasonCode: "allowed_by_approval"}
	checkAudit("config_revision.activate", "success", revision, approvalDecision, manifestDecision)
	checkAudit("config_bundle.publish", "success", revision, approvalDecision, manifestDecision)
	approvalDecision.Source, approvalDecision.Decision, approvalDecision.ReasonCode = "oci_manifest", "deny", "missing_metadata"
	// The canonical skill order stops at the first denied ref.
	checkAudit("config_bundle.publish", "failure", revision, approvalDecision)

	n, err := db.AppendPendingAuditEvents(ctx, 20)
	mustTestErr(t, err)
	if n != 6 {
		t.Fatalf("appended audit events = %d, want 6", n)
	}
	var page struct {
		Items []struct {
			Event string
			Attrs map[string]any
		}
	}
	call(t, server.URL, http.MethodGet, "/v1/audit-events", testAPIToken, nil, 200, &page)
	if len(page.Items) != 4 {
		t.Fatalf("tenant audit projection = %+v", page.Items)
	}
	for _, item := range page.Items {
		revisionID := item.Attrs["revisionId"]
		want := map[string]any{"agentId": agentID.String(), "revisionId": revisionID}
		if item.Event != "config_revision.activate" || (revisionID != rejected.RevisionID && revisionID != revision.RevisionID) ||
			!reflect.DeepEqual(item.Attrs, want) {
			t.Errorf("unexpected tenant audit item %+v", item)
		}
	}
}

func TestAuditOutboxAndChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgx.Connect(ctx, testDatabaseURL)
	check(err)
	defer admin.Close(context.Background())
	exec := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		check(err)
	}
	exec(`CREATE ROLE vela_control_runtime NOLOGIN NOSUPERUSER;
		CREATE ROLE audit_test_dml NOLOGIN NOSUPERUSER;`)
	defer func() {
		_, err := admin.Exec(context.Background(), `DROP OWNED BY vela_control_runtime, audit_test_dml;
			DROP ROLE vela_control_runtime, audit_test_dml;`)
		check(err)
	}()
	db, err := store.Open(ctx, testDatabaseURL)
	check(err)
	defer db.Close()
	check(db.Migrate(ctx))
	exec(`GRANT USAGE ON SCHEMA vela TO vela_control_runtime, audit_test_dml;
		GRANT INSERT ON vela.tenants TO vela_control_runtime;
		GRANT SELECT, UPDATE, DELETE, TRUNCATE ON vela.audit_events TO audit_test_dml;`)
	runtimeURL, err := url.Parse(testDatabaseURL)
	check(err)
	runtimeURL.RawQuery = runtimeURL.Query().Encode() + "&role=vela_control_runtime"
	runtimeConn, err := pgx.Connect(ctx, runtimeURL.String())
	check(err)
	defer runtimeConn.Close(context.Background())
	runtimeStore, err := store.Open(ctx, runtimeURL.String())
	check(err)
	defer runtimeStore.Close()
	if privileged, err := runtimeStore.AuditStorePrivilegedRuntime(ctx); err != nil || privileged {
		t.Fatalf("runtime audit privilege check: want false, got %t, err=%v", privileged, err)
	}
	if privileged, err := db.AuditStorePrivilegedRuntime(ctx); err != nil || !privileged {
		t.Fatalf("superuser audit privilege check: want true, got %t, err=%v", privileged, err)
	}
	tenantA, tenantB := "committed", "other"
	enqueue := func(source string, tenant *string, withBusinessWrite bool) {
		t.Helper()
		tx, err := runtimeConn.Begin(ctx)
		check(err)
		defer tx.Rollback(context.Background())
		if withBusinessWrite {
			_, err := tx.Exec(ctx, "INSERT INTO vela.tenants (id) VALUES ($1)", source)
			check(err)
		}
		check(store.EnqueueAuditEvent(ctx, tx, source, store.AuditEvent{
			TenantID: tenant, Event: "audit.test", Actor: "system", Result: "success",
		}))
		if source == "rolled-back" {
			check(tx.Rollback(ctx))
		} else {
			check(tx.Commit(ctx))
		}
	}
	enqueue("rolled-back", &tenantA, true)
	enqueue("committed", &tenantA, true)
	var businessRows, pendingRows, chainRows int
	check(admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM vela.tenants),
		(SELECT count(*) FROM vela.audit_outbox), (SELECT count(*) FROM vela.audit_events)`).Scan(&businessRows, &pendingRows, &chainRows))
	if businessRows != 1 || pendingRows != 1 || chainRows != 0 {
		t.Fatalf("paused consumer: business=%d outbox=%d chain=%d", businessRows, pendingRows, chainRows)
	}
	exec(`ALTER TABLE vela.audit_events ADD CONSTRAINT audit_test_commit FOREIGN KEY (id)
		REFERENCES vela.agents DEFERRABLE INITIALLY DEFERRED`)
	var pgErr *pgconn.PgError
	if n, err := runtimeStore.AppendPendingAuditEvents(ctx, 1); n != 0 || !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("failed commit: appended=%d err=%v", n, err)
	}
	pending, age, err := runtimeStore.AuditOutboxBacklog(ctx)
	if err != nil || pending != 1 || age <= 0 {
		t.Fatalf("failed commit backlog: pending=%d age=%f err=%v", pending, age, err)
	}
	exec("ALTER TABLE vela.audit_events DROP CONSTRAINT audit_test_commit")
	tenants := []*string{&tenantA, &tenantB, nil}
	for i := range 24 {
		enqueue(fmt.Sprint(i), tenants[i%len(tenants)], false)
	}
	enqueue("committed", &tenantA, false)
	var workers errgroup.Group
	for range 6 {
		workers.Go(func() error {
			_, err := runtimeStore.AppendPendingAuditEvents(ctx, 30)
			return err
		})
	}
	check(workers.Wait())
	enqueue("committed", &tenantA, false)
	if n, err := runtimeStore.AppendPendingAuditEvents(ctx, 1); n != 0 || err != nil {
		t.Fatalf("replay appended=%d err=%v", n, err)
	}
	var chains, invalidLinks int
	check(admin.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE prev_hash <> expected), (SELECT count(*) FROM vela.audit_chain_heads)
		FROM (SELECT prev_hash, lag(hash, 1, decode(repeat('00', 32), 'hex')) OVER
			(PARTITION BY tenant_id ORDER BY created_at) AS expected FROM vela.audit_events) e`).Scan(&chainRows, &invalidLinks, &chains))
	if chainRows != 25 || invalidLinks != 0 || chains != 3 {
		t.Fatalf("audit rows=%d invalid links=%d heads=%d", chainRows, invalidLinks, chains)
	}
	exec("SET ROLE audit_test_dml")
	defer exec("RESET ROLE")
	for _, statement := range []string{
		"UPDATE vela.audit_events SET event = 'changed'", "DELETE FROM vela.audit_events", "TRUNCATE vela.audit_events",
	} {
		for conn, code := range map[*pgx.Conn]string{runtimeConn: "42501", admin: "55000"} {
			_, err := conn.Exec(ctx, statement)
			if !errors.As(err, &pgErr) || pgErr.Code != code {
				t.Errorf("%s: want SQLSTATE %s, got %v", statement, code, err)
			}
		}
	}
}
