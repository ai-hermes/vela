//go:build integration

package integration

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
)

func TestTenantAuditEventsAPI(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const path = "/v1/audit-events"
	tenantA, tenantB := "integration", "audit-other"
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(db.CreateTenant(ctx, tenantB))
	keyB, err := db.IssueKey(ctx, tenantB)
	check(err)
	enabled := api.API{Store: db, AdminToken: adminToken, AuditEventsEnabled: true}
	server := httptest.NewServer(enabled.Router())
	defer server.Close()
	enabled.AuditEventsEnabled = false
	disabledServer := httptest.NewServer(enabled.Router())
	defer disabledServer.Close()

	wantError := func(base, suffix, token string, status int, message string) {
		t.Helper()
		var got map[string]string
		call(t, base, http.MethodGet, path+suffix, token, nil, status, &got)
		if !reflect.DeepEqual(got, map[string]string{"error": message}) {
			t.Fatalf("response = %v, want error %q", got, message)
		}
	}
	wantError(server.URL, "", adminToken, 401, "tenant key required")
	wantError(disabledServer.URL, "", adminToken, 401, "tenant key required")
	wantError(disabledServer.URL, "", testAPIToken, 503, "audit events are disabled")

	type page struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"nextCursor"`
	}
	list := func(token, suffix string) page {
		t.Helper()
		var p page
		call(t, server.URL, http.MethodGet, path+suffix, token, nil, 200, &p)
		return p
	}
	if empty := list(testAPIToken, ""); empty.Items == nil || len(empty.Items) != 0 || empty.NextCursor != nil {
		t.Fatalf("empty page = %+v", empty)
	}

	type anchor struct {
		ID        uuid.UUID `json:"id"`
		CreatedAt time.Time `json:"createdAt"`
	}
	appendEvent := func(tenantID *string, event, actor, attrs string) anchor {
		t.Helper()
		tx, err := conn.Begin(ctx)
		check(err)
		defer tx.Rollback(ctx)
		source := uuid.NewString()
		check(store.EnqueueAuditEvent(ctx, tx, source, store.AuditEvent{
			TenantID: tenantID, Event: event, Actor: actor, Result: "success", Attrs: json.RawMessage(attrs),
		}))
		check(tx.Commit(ctx))
		n, err := db.AppendPendingAuditEvents(ctx, 1)
		check(err)
		if n != 1 {
			t.Fatalf("appended %d audit events", n)
		}
		var a anchor
		check(conn.QueryRow(ctx, `SELECT e.id, e.created_at FROM vela.audit_events e
			JOIN vela.audit_outbox o ON o.id = e.id WHERE o.source_id = $1`, source).Scan(&a.ID, &a.CreatedAt))
		return a
	}
	const when = "2026-12-30T11:59:59Z"
	first := appendEvent(&tenantA, "tenant.suspend", "admin", `{"occurredAt":"`+when+`","changed":true,"affectedRequests":3,
		"admin_principal":"private-admin","key_id":"private-key","reason":"private-reason","actor_id":"private-actor"}`)
	normalReset := appendEvent(&tenantA, "aggregate.reset", "admin", `{"forced":false}`)
	forced := appendEvent(&tenantA, "aggregate.reset", "admin", `{"forced":true,"aggregateId":"one"}`)
	unknown := appendEvent(&tenantA, "test.unknown", "admin", `{}`)
	platform := appendEvent(nil, "tenant.suspend", "admin", `{}`)
	other := appendEvent(&tenantB, "tenant.resume", "admin", `{}`)
	last := appendEvent(&tenantA, "tool.settled", "runtime", `{"occurredAt":null,"endedAt":null,"status":"done","name":"read",
		"journalId":"private-journal","toolInput":"private-input"}`)

	p := list(testAPIToken, "?limit=1")
	if len(p.Items) != 1 || p.NextCursor == nil {
		t.Fatalf("first page = %+v", p)
	}
	assertAuditItem(t, p.Items[0], last.ID, last.CreatedAt, "tool.settled", "runtime", nil,
		map[string]any{"endedAt": nil, "status": "done", "name": "read"})
	if result := list(keyB.Key, ""); len(result.Items) != 1 || result.Items[0]["id"] != other.ID.String() {
		t.Fatalf("other tenant page = %+v", result)
	}
	cookie, _ := loginTenant(t, server.URL, keyB.Key)
	sessionResult := authRequest(t, nil, http.MethodGet, server.URL+path, nil,
		map[string]string{"Cookie": authCookieHeader(cookie)})
	var sessionPage page
	check(json.Unmarshal(sessionResult.body, &sessionPage))
	if sessionResult.status != 200 || len(sessionPage.Items) != 1 || sessionPage.Items[0]["id"] != other.ID.String() {
		t.Fatalf("tenant session status = %d, page = %+v", sessionResult.status, sessionPage)
	}
	cursor := func(a anchor) string {
		t.Helper()
		raw, err := json.Marshal(a)
		check(err)
		return base64.RawURLEncoding.EncodeToString(raw)
	}
	missing := anchor{CreatedAt: last.CreatedAt, ID: uuid.New()}
	wrongTime := anchor{CreatedAt: last.CreatedAt.Add(time.Nanosecond), ID: last.ID}
	for _, raw := range []string{"!", cursor(platform), cursor(other), cursor(missing), cursor(wrongTime), cursor(unknown), cursor(normalReset)} {
		wantError(server.URL, "?cursor="+raw, testAPIToken, 400, "invalid cursor")
	}
	wantError(server.URL, "?cursor="+*p.NextCursor, keyB.Key, 400, "invalid cursor")

	// Append after page one has been observed, while the original traversal is open.
	newest := appendEvent(&tenantA, "tenant.resume", "system", `{"occurredAt":"`+when+`"}`)
	rest := list(testAPIToken, "?limit=2&cursor="+*p.NextCursor)
	if len(rest.Items) != 2 || rest.NextCursor != nil {
		t.Fatalf("last page = %+v", rest)
	}
	assertAuditItem(t, rest.Items[0], forced.ID, forced.CreatedAt, "aggregate.reset", "admin", nil,
		map[string]any{"action": "force_reset", "aggregateId": "one"})
	assertAuditItem(t, rest.Items[1], first.ID, first.CreatedAt, "tenant.suspend", "admin", when,
		map[string]any{"affectedRequests": float64(3), "changed": true})
	fresh := list(testAPIToken, "?limit=1")
	if len(fresh.Items) != 1 || fresh.Items[0]["id"] != newest.ID.String() {
		t.Fatalf("fresh first page = %+v", fresh)
	}
}

func assertAuditItem(t *testing.T, got map[string]any, id uuid.UUID, createdAt time.Time, event, actor string, occurredAt any, attrs map[string]any) {
	t.Helper()
	want := map[string]any{
		"id": id.String(), "createdAt": createdAt.UTC().Format(time.RFC3339Nano), "occurredAt": occurredAt,
		"event": event, "actor": actor, "result": "success", "attrs": attrs,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("audit item = %#v, want %#v", got, want)
	}
}
