package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/store"
)

type auditEventsTestStore struct {
	*callbackAPIStore
	readErr   error
	readLimit int
}

func (s *auditEventsTestStore) ListAuditEvents(_ context.Context, _ string, _ *store.AuditEventCursor, limit int) ([]store.AuditEventRow, error) {
	s.readLimit = limit
	return nil, s.readErr
}

func TestAuditEventsRequest(t *testing.T) {
	for _, tc := range []struct {
		name, query, token, body string
		enabled                  bool
		status, readLimit        int
		readErr                  error
	}{
		{name: "admin before feature check", token: "admin", status: 401, body: `{"error":"tenant key required"}`},
		{name: "missing bearer", enabled: true, status: 401, body: `{"error":"unauthorized"}`},
		{name: "disabled before parsing", query: "?limit=0", token: "tenant-key-a", status: 503, body: `{"error":"audit events are disabled"}`},
		{name: "default limit", token: "tenant-key-a", enabled: true, status: 200, readLimit: 51, body: `{"items":[],"nextCursor":null}`},
		{name: "maximum limit", query: "?limit=200", token: "tenant-key-a", enabled: true, status: 200, readLimit: 201, body: `{"items":[],"nextCursor":null}`},
		{name: "limit too small", query: "?limit=0", token: "tenant-key-a", enabled: true, status: 400, body: `{"error":"invalid limit"}`},
		{name: "limit too large", query: "?limit=201", token: "tenant-key-a", enabled: true, status: 400, body: `{"error":"invalid limit"}`},
		{name: "empty cursor", query: "?cursor=", token: "tenant-key-a", enabled: true, status: 400, body: `{"error":"invalid cursor"}`},
		{name: "malformed cursor", query: "?cursor=invalid", token: "tenant-key-a", enabled: true, status: 400, body: `{"error":"invalid cursor"}`},
		{name: "store error", token: "tenant-key-a", enabled: true, status: 503, readLimit: 51, readErr: errors.New("internal detail"), body: `{"error":"audit events are unavailable"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &auditEventsTestStore{callbackAPIStore: newCallbackAPIStore(), readErr: tc.readErr}
			handler := API{Store: db, AdminToken: "admin", AuditEventsEnabled: tc.enabled}.Router()
			req := httptest.NewRequest(http.MethodGet, "/v1/audit-events"+tc.query, nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.status || res.Body.String() != tc.body || db.readLimit != tc.readLimit {
				t.Fatalf("status = %d, body = %s, read limit = %d", res.Code, res.Body, db.readLimit)
			}
		})
	}
}

func TestAuditEventAttrProjection(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	for _, tc := range []struct{ event, fields, want string }{
		{"tenant.suspend", `"affectedRequests":0,"changed":false`, `{"affectedRequests":0,"changed":false}`},
		{"tenant.resume", `"changed":{"principal":"private"}`, `{}`},
		{"aggregate.emergency_stop", `"agentId":"` + id + `","action":"retry","aggregateId":"example"`, `{"action":"retry","agentId":"` + id + `","aggregateId":"example"}`},
		{"aggregate.reset", `"forced":true,"action":"internal","affectedRequests":2`, `{"action":"force_reset","affectedRequests":2}`},
		{"tenant_quota.update", `"changedFields":["rpm","internal","dailyTokens"]`, `{"changedFields":["rpm","dailyTokens"]}`},
		{"config_revision.activate", `"agentId":"` + id + `","revisionId":"rev_example"`, `{"agentId":"` + id + `","revisionId":"rev_example"}`},
		{"config_revision.reject", `"agentId":"` + id + `","revisionId":"rev_example","beforeStatus":"draft","reason_length":4`, `{"agentId":"` + id + `","revisionId":"rev_example"}`},
		{"config_revision.archive", `"agentId":"` + id + `","revisionId":"rev_example","afterStatus":"archived"`, `{"agentId":"` + id + `","revisionId":"rev_example"}`},
		{"agent.run_budget.update", `"agentId":"` + id + `","revisionId":"rev_example","changeType":"changed","changedFields":["maxTokens","internal","onExhausted"],"beforeRunBudget":{"maxTokens":1}`, `{"agentId":"` + id + `","changeType":"changed","changedFields":["maxTokens","onExhausted"],"revisionId":"rev_example"}`},
		{"request.policy", `"decision":"pending","policyDecisionId":"decision"`, `{"decision":"pending","policyDecisionId":"decision"}`},
		{"policy.decision.resolve", `"decision":"deny","requestId":"` + id + `"`, `{"decision":"deny","requestId":"` + id + `"}`},
		{"tool.settled", `"endedAt":null,"callId":"call","name":"read","status":"done"`, `{"callId":"call","endedAt":null,"name":"read","status":"done"}`},
		{"tool.audit_gap", `"reasonCode":"journal_gap","requestId":"` + id + `"`, `{"reasonCode":"journal_gap","requestId":"` + id + `"}`},
	} {
		t.Run(tc.event, func(t *testing.T) {
			raw := `{"admin_principal":"private","key_id":"private","reason":"private","journalId":"private",` + tc.fields + `}`
			item := presentAuditEvent(store.AuditEventRow{Event: tc.event, Attrs: json.RawMessage(raw)})
			got, err := json.Marshal(item.Attrs)
			if err != nil || string(got) != tc.want {
				t.Fatalf("attrs = %s, want %s, err = %v", got, tc.want, err)
			}
		})
	}
}
