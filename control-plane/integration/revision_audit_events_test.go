//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
)

type auditOutboxRow struct{ Event, Result, Actor, TenantID, Attrs string }

func outboxRows(t *testing.T, conn *pgx.Conn) []auditOutboxRow {
	t.Helper()
	rows, err := conn.Query(context.Background(), `SELECT event, result, actor, tenant_id, attrs::text
		FROM vela.audit_outbox ORDER BY enqueued_at, source_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []auditOutboxRow
	for rows.Next() {
		var row auditOutboxRow
		if err := rows.Scan(&row.Event, &row.Result, &row.Actor, &row.TenantID, &row.Attrs); err != nil {
			t.Fatal(err)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func outboxAttrs(t *testing.T, raw string) map[string]any {
	t.Helper()
	var attrs map[string]any
	if err := json.Unmarshal([]byte(raw), &attrs); err != nil {
		t.Fatal(err)
	}
	return attrs
}

func TestRevisionRejectArchiveAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	server := httptest.NewServer(api.API{
		Store: db, AdminToken: adminToken, Prober: fakeProber{}, AuditEventsEnabled: true,
	}.Router())
	defer server.Close()
	agentID := register(t, server.URL, "integration", "audit-reject-archive").Agent.ID
	path := revisionPath("integration", agentID)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "active-1", "config": map[string]any{"prompt": "a"}}, 201)
	call(t, server.URL, http.MethodPost, path+"/active-1/activate", adminToken, nil, 200, nil)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "reject-1", "config": map[string]any{"prompt": "r"}}, 201)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "archive-1", "config": map[string]any{"prompt": "x"}}, 201)

	reason := "需要撤回\nsecret"
	call(t, server.URL, http.MethodPost, path+"/reject-1/reject", adminToken, map[string]string{"reason": reason}, 200, nil)
	call(t, server.URL, http.MethodPost, path+"/active-1/reject", adminToken, map[string]string{"reason": "blocked"}, 409, nil)
	call(t, server.URL, http.MethodPost, path+"/archive-1/archive", adminToken, nil, 200, nil)
	call(t, server.URL, http.MethodPost, path+"/archive-1/archive", adminToken, nil, 409, nil)

	rows := outboxRows(t, conn)
	byKey := map[string]auditOutboxRow{}
	for _, row := range rows {
		attrs := outboxAttrs(t, row.Attrs)
		if row.Event == "config_revision.reject" || row.Event == "config_revision.archive" {
			if row.Actor != "admin" || row.TenantID != "integration" {
				t.Fatalf("row actor/tenant = %+v", row)
			}
			if attrs["admin_principal"] == nil || attrs["occurredAt"] == nil {
				t.Fatalf("missing admin evidence: %+v", attrs)
			}
			if strings.Contains(row.Attrs, reason) {
				t.Fatalf("rejection reason leaked into audit row: %s", row.Attrs)
			}
			byKey[row.Event+"/"+row.Result+"/"+attrs["revisionId"].(string)] = row
		}
	}
	rejectSuccess := outboxAttrs(t, byKey["config_revision.reject/success/reject-1"].Attrs)
	if !reflect.DeepEqual(rejectSuccess["beforeStatus"], "draft") ||
		!reflect.DeepEqual(rejectSuccess["afterStatus"], "rejected") ||
		!reflect.DeepEqual(rejectSuccess["reason_length"], float64(len(reason))) || rejectSuccess["reason"] != nil {
		t.Fatalf("reject success attrs = %+v", rejectSuccess)
	}
	rejectFailure := outboxAttrs(t, byKey["config_revision.reject/failure/active-1"].Attrs)
	if !reflect.DeepEqual(rejectFailure["beforeStatus"], "active") ||
		!reflect.DeepEqual(rejectFailure["reason_length"], float64(len("blocked"))) || rejectFailure["afterStatus"] != nil {
		t.Fatalf("reject failure attrs = %+v", rejectFailure)
	}
	archiveSuccess := outboxAttrs(t, byKey["config_revision.archive/success/archive-1"].Attrs)
	if !reflect.DeepEqual(archiveSuccess["beforeStatus"], "draft") || !reflect.DeepEqual(archiveSuccess["afterStatus"], "archived") {
		t.Fatalf("archive success attrs = %+v", archiveSuccess)
	}
	archiveFailure := outboxAttrs(t, byKey["config_revision.archive/failure/archive-1"].Attrs)
	if !reflect.DeepEqual(archiveFailure["beforeStatus"], "archived") || archiveFailure["afterStatus"] != nil {
		t.Fatalf("archive failure attrs = %+v", archiveFailure)
	}

	if _, err := db.AppendPendingAuditEvents(ctx, 100); err != nil {
		t.Fatal(err)
	}
	var page struct {
		Items []struct {
			Event, Result string
			Attrs         map[string]any
		}
	}
	call(t, server.URL, http.MethodGet, "/v1/audit-events?limit=200", testAPIToken, nil, 200, &page)
	seen := 0
	for _, item := range page.Items {
		if item.Event != "config_revision.reject" && item.Event != "config_revision.archive" {
			continue
		}
		seen++
		if len(item.Attrs) != 2 || item.Attrs["agentId"] != agentID.String() || item.Attrs["revisionId"] == nil {
			t.Fatalf("unexpected %s projection: %+v", item.Event, item.Attrs)
		}
	}
	if seen != 4 {
		t.Fatalf("projected %d reject/archive events, want 4", seen)
	}
}

func TestRunBudgetAuditAndRollback(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	server := httptest.NewServer(api.API{
		Store: db, AdminToken: adminToken, Prober: fakeProber{}, AuditEventsEnabled: true,
	}.Router())
	defer server.Close()
	agentID := register(t, server.URL, "integration", "audit-budget").Agent.ID
	path := revisionPath("integration", agentID)
	activateSimulated := func(revisionID string) {
		t.Helper()
		if _, err := conn.Exec(ctx, `UPDATE vela.agent_config_revisions SET status='active', activated_at=now()
			WHERE tenant_id='integration' AND agent_id=$1 AND revision_id=$2`, agentID, revisionID); err != nil {
			t.Fatal(err)
		}
	}
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "budget-1",
		"config": map[string]any{"runBudget": map[string]any{"maxTokens": 1000}}}, 201)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "plain-1", "config": map[string]any{"prompt": "p"}}, 201)
	activateSimulated("budget-1")

	if _, err := conn.Exec(ctx, `CREATE FUNCTION vela.test_reject_budget_audit() RETURNS trigger
		LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test rejected budget audit insert'; END; $$;
		CREATE TRIGGER test_reject_budget_audit BEFORE INSERT ON vela.audit_outbox
			FOR EACH ROW WHEN (NEW.event = 'agent.run_budget.update' AND NEW.result = 'success')
			EXECUTE FUNCTION vela.test_reject_budget_audit()`); err != nil {
		t.Fatal(err)
	}
	call(t, server.URL, http.MethodPost, path+"/budget-1/archive", adminToken, nil, 503, nil)
	var status string
	if err := conn.QueryRow(ctx, `SELECT status FROM vela.agent_config_revisions
		WHERE tenant_id='integration' AND agent_id=$1 AND revision_id='budget-1'`, agentID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "active" {
		t.Fatalf("budget revision status after audit failure = %q, want active", status)
	}
	if _, err := conn.Exec(ctx, `DROP TRIGGER test_reject_budget_audit ON vela.audit_outbox;
		DROP FUNCTION vela.test_reject_budget_audit()`); err != nil {
		t.Fatal(err)
	}
	for _, row := range outboxRows(t, conn) {
		attrs := outboxAttrs(t, row.Attrs)
		if row.Event == "config_revision.archive" && row.Result == "success" {
			t.Fatal("archive success audit survived rollback")
		}
		if row.Event == "agent.run_budget.update" && row.Result == "failure" {
			if attrs["afterRunBudget"] != nil || attrs["changeType"] != nil || attrs["changedFields"] != nil {
				t.Fatalf("budget failure has after values: %+v", attrs)
			}
			if !reflect.DeepEqual(attrs["beforeRunBudget"], map[string]any{
				"maxTokens": float64(1000), "minOutputTokens": float64(1), "onExhausted": "fail",
			}) {
				t.Fatalf("budget failure beforeRunBudget = %+v", attrs["beforeRunBudget"])
			}
		}
	}

	call(t, server.URL, http.MethodPost, path+"/budget-1/archive", adminToken, nil, 200, nil)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "budget-2",
		"config": map[string]any{"runBudget": map[string]any{"maxTokens": 500, "maxCostNanoUsd": 100}}}, 201)
	activateSimulated("budget-2")
	call(t, server.URL, http.MethodPost, path+"/plain-1/activate", adminToken, nil, 200, nil)
	createRevision(t, server.URL, agentID, map[string]any{"revisionId": "budget-3",
		"config": map[string]any{"runBudget": map[string]any{"maxTokens": 900}}}, 201)
	call(t, server.URL, http.MethodPost, path+"/budget-3/activate", adminToken, nil, 400, nil)

	successes := map[string]map[string]any{}
	failures := map[string]map[string]any{}
	for _, row := range outboxRows(t, conn) {
		if row.Event != "agent.run_budget.update" {
			continue
		}
		attrs := outboxAttrs(t, row.Attrs)
		if row.Result == "success" {
			successes[attrs["revisionId"].(string)] = attrs
		} else {
			failures[attrs["revisionId"].(string)] = attrs
		}
	}
	if len(successes) != 2 || len(failures) != 2 {
		t.Fatalf("budget audit events: successes=%+v failures=%+v", successes, failures)
	}
	for _, attrs := range successes {
		if attrs["changeType"] != "disabled" || attrs["afterRunBudget"] != nil {
			t.Fatalf("unexpected budget success attrs: %+v", attrs)
		}
	}
	if fields := successes["budget-1"]["changedFields"]; !reflect.DeepEqual(fields, []any{"maxTokens", "minOutputTokens", "onExhausted"}) {
		t.Fatalf("archive budget changedFields = %+v", fields)
	}
	if fields := successes["plain-1"]["changedFields"]; !reflect.DeepEqual(fields, []any{"maxTokens", "maxCostNanoUsd", "minOutputTokens", "onExhausted"}) {
		t.Fatalf("activation budget changedFields = %+v", fields)
	}
	if failures["budget-3"]["beforeRunBudget"] != nil {
		t.Fatalf("budget-3 failure beforeRunBudget = %+v", failures["budget-3"])
	}
	for _, attrs := range failures {
		if attrs["afterRunBudget"] != nil || attrs["changeType"] != nil || attrs["changedFields"] != nil {
			t.Fatalf("budget failure has after values: %+v", attrs)
		}
	}
}
