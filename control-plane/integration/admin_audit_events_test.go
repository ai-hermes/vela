//go:build integration

package integration

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func TestQuotaAndRevisionActivationAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	server := httptest.NewServer(api.API{
		Store: db, AdminToken: adminToken, Prober: fakeProber{}, AuditEventsEnabled: true,
	}.Router())
	defer server.Close()

	const quotaPath = "/admin/v1/tenants/integration/quota"
	call(t, server.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": 60, "dailyTokens": 1000}, 200, nil)
	call(t, server.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": 60, "dailyTokens": nil}, 200, nil)
	call(t, server.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": 60}, 200, nil)
	call(t, server.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": -1}, 400, nil)

	agentID := register(t, server.URL, "integration", "audit-revisions").Agent.ID
	first := createRevision(t, server.URL, agentID, map[string]any{"revisionId": "audit-first",
		"config": map[string]any{"prompt": "first config"}}, 201)
	second := createRevision(t, server.URL, agentID, map[string]any{"revisionId": "audit-second",
		"config": map[string]any{"prompt": "second config"}}, 201)
	activationPath := revisionPath("integration", agentID)
	call(t, server.URL, http.MethodPost, activationPath+"/"+first.RevisionID+"/activate", adminToken, nil, 200, nil)
	call(t, server.URL, http.MethodPost, activationPath+"/"+first.RevisionID+"/activate", adminToken, nil, 409, nil)
	call(t, server.URL, http.MethodPost, activationPath+"/missing/activate", adminToken, nil, 404, nil)

	// Reject success inserts while allowing failure evidence in a new transaction.
	if _, err := conn.Exec(ctx, `CREATE FUNCTION vela.test_reject_audit_success() RETURNS trigger
		LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'test rejected success audit insert'; END;
		$$;
		CREATE TRIGGER test_reject_audit_success BEFORE INSERT ON vela.audit_outbox
			FOR EACH ROW WHEN (NEW.result = 'success') EXECUTE FUNCTION vela.test_reject_audit_success()`); err != nil {
		t.Fatal(err)
	}
	call(t, server.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": 61}, 503, nil)
	call(t, server.URL, http.MethodPost, activationPath+"/"+second.RevisionID+"/activate", adminToken, nil, 503, nil)
	quota, err := db.TenantQuota(ctx, "integration")
	if err != nil || quota.Overrides.RPM == nil || *quota.Overrides.RPM != 60 {
		t.Fatalf("quota after outbox failure = %+v, err = %v", quota, err)
	}
	active, err := db.GetActiveConfigRevision(ctx, "integration", agentID)
	if err != nil || active.RevisionID != first.RevisionID {
		t.Fatalf("active revision after outbox failure = %q, err = %v", active.RevisionID, err)
	}
	draft, err := db.GetConfigRevision(ctx, "integration", agentID, second.RevisionID)
	if err != nil || draft.Status != domain.ConfigRevisionStatusDraft {
		t.Fatalf("target revision after outbox failure = %q, err = %v", draft.Status, err)
	}

	type item struct {
		Event      string
		Result     string
		Actor      string
		OccurredAt time.Time
		CreatedAt  time.Time
		Attrs      map[string]any
	}
	list := func() []item {
		t.Helper()
		var page struct{ Items []item }
		call(t, server.URL, http.MethodGet, "/v1/audit-events", testAPIToken, nil, 200, &page)
		return page.Items
	}
	if items := list(); len(items) != 0 {
		t.Fatalf("pending events visible before append: %+v", items)
	}

	var total, privateEvidence int
	if err := conn.QueryRow(ctx, `SELECT count(*),
		count(*) FILTER (WHERE attrs->>'admin_principal' LIKE 'admin-token:%')
		FROM vela.audit_outbox WHERE tenant_id = 'integration'`).Scan(&total, &privateEvidence); err != nil {
		t.Fatal(err)
	}
	if total != 7 || privateEvidence != total {
		t.Fatalf("outbox rows = %d, rows with admin principal = %d", total, privateEvidence)
	}
	if appended, err := db.AppendPendingAuditEvents(ctx, 20); err != nil || appended != total {
		t.Fatalf("appended %d out of %d pending events, err = %v", appended, total, err)
	}
	want := []struct {
		event, result string
		attrs         map[string]any
	}{
		{"config_revision.activate", "failure", map[string]any{"agentId": agentID.String(), "revisionId": second.RevisionID}},
		{"tenant_quota.update", "failure", map[string]any{}},
		{"config_revision.activate", "failure", map[string]any{"agentId": agentID.String(), "revisionId": first.RevisionID}},
		{"config_revision.activate", "success", map[string]any{"agentId": agentID.String(), "revisionId": first.RevisionID}},
		{"tenant_quota.update", "success", map[string]any{"changedFields": []any{}}},
		{"tenant_quota.update", "success", map[string]any{"changedFields": []any{"dailyTokens"}}},
		{"tenant_quota.update", "success", map[string]any{"changedFields": []any{"rpm", "dailyTokens"}}},
	}
	items := list()
	if len(items) != len(want) {
		t.Fatalf("listed %d items, want %d", len(items), len(want))
	}
	for i, got := range items {
		expected := want[i]
		if got.Event != expected.event || got.Result != expected.result || got.Actor != "admin" ||
			!reflect.DeepEqual(got.Attrs, expected.attrs) || got.OccurredAt.IsZero() ||
			got.CreatedAt.Before(got.OccurredAt) {
			t.Errorf("audit item %d = %+v, want %s %s with attrs %v and ordered times",
				i, got, expected.event, expected.result, expected.attrs)
		}
	}

	// With persistence disabled the same business writes succeed despite the trigger.
	disabledDB, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer disabledDB.Close()
	disabled := httptest.NewServer(api.API{Store: disabledDB, AdminToken: adminToken}.Router())
	defer disabled.Close()
	call(t, disabled.URL, http.MethodPut, quotaPath, adminToken, map[string]any{"rpm": 61}, 200, nil)
	call(t, disabled.URL, http.MethodPost, activationPath+"/"+second.RevisionID+"/activate", adminToken, nil, 200, nil)
	if n, err := db.AppendPendingAuditEvents(ctx, 20); err != nil || n != 0 {
		t.Fatalf("appended %d events with persistence disabled, err = %v", n, err)
	}
	previous, err := db.GetConfigRevision(ctx, "integration", agentID, first.RevisionID)
	if err != nil || previous.Status != domain.ConfigRevisionStatusArchived {
		t.Fatalf("previous revision after activation = %q, want archived, err = %v", previous.Status, err)
	}
}

func TestQuotaAuditReadsLockedOverride(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	patch := domain.TenantQuotaPatch{RPM: domain.TenantQuotaOverridePatch{Set: true, Value: int64Ptr(60)}}
	if _, err := db.UpdateTenantQuota(ctx, "integration", patch, "admin-first"); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE vela.tenant_quotas SET rpm = 61 WHERE tenant_id = 'integration'`); err != nil {
		t.Fatal(err)
	}
	updated := make(chan error, 1)
	go func() {
		patch.RPM.Value = int64Ptr(61)
		_, err := db.UpdateTenantQuota(ctx, "integration", patch, "admin-second")
		updated <- err
	}()
	waitForBlockedEmergencySQL(t, ctx, "LockTenantQuotaOverrides")
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-updated; err != nil {
		t.Fatal(err)
	}
	var changedFields string
	if err := conn.QueryRow(ctx, `SELECT attrs->>'changedFields' FROM vela.audit_outbox
		WHERE event = 'tenant_quota.update' AND attrs->>'admin_principal' = 'admin-second'`).Scan(&changedFields); err != nil {
		t.Fatal(err)
	}
	if changedFields != "[]" {
		t.Fatalf("changedFields = %s, want [] after the locked update commits", changedFields)
	}
}
