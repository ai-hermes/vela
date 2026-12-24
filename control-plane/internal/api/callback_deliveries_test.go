package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type callbackDeliveryAPIStore struct {
	*callbackAPIStore
	deliveries map[uuid.UUID]callbackDeliveryAPIRecord
}

type callbackDeliveryAPIRecord struct {
	tenantID string
	summary  domain.CallbackDeliverySummary
}

func (s *callbackDeliveryAPIStore) ListCallbackDeliveries(_ context.Context, tenantID string,
	filter domain.CallbackDeliveryFilter, limit int) ([]domain.CallbackDeliverySummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make([]domain.CallbackDeliverySummary, 0)
	for _, record := range s.deliveries {
		if record.tenantID != tenantID {
			continue
		}
		summary := cloneCallbackDeliverySummary(record.summary)
		if filter.Status != nil && summary.Status != *filter.Status {
			continue
		}
		if filter.Event != nil && summary.Event != *filter.Event {
			continue
		}
		if filter.RequestID != nil && summary.RequestID != *filter.RequestID {
			continue
		}
		if filter.EndpointID != nil && (summary.EndpointID == nil || *summary.EndpointID != *filter.EndpointID) {
			continue
		}
		if filter.CursorTime != nil && filter.CursorID != nil {
			if summary.CreatedAt.After(*filter.CursorTime) ||
				(summary.CreatedAt.Equal(*filter.CursorTime) && summary.ID.String() >= filter.CursorID.String()) {
				continue
			}
		}
		items = append(items, summary)
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].CreatedAt.After(items[j].CreatedAt)
		}
		return items[i].ID.String() > items[j].ID.String()
	})
	if len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (s *callbackDeliveryAPIStore) RedriveCallbackDelivery(_ context.Context, tenantID string,
	id uuid.UUID) (domain.CallbackDeliverySummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.deliveries[id]
	if !ok || record.tenantID != tenantID {
		return domain.CallbackDeliverySummary{}, pgx.ErrNoRows
	}
	summary := cloneCallbackDeliverySummary(record.summary)
	if summary.Status != "dead" {
		return summary, store.ErrCallbackDeliveryNotDead
	}
	if summary.EndpointID == nil {
		return summary, store.ErrCallbackEndpointDeleted
	}
	endpoint, exists := s.endpoints[*summary.EndpointID]
	if !exists || endpoint.TenantID != tenantID {
		return summary, store.ErrCallbackEndpointDeleted
	}
	if !endpoint.Enabled {
		return summary, store.ErrCallbackEndpointDisabled
	}
	summary.Status = "pending"
	summary.Attempts = 0
	summary.LastError = nil
	summary.LastStatusCode = nil
	summary.DeliveredAt = nil
	summary.DeadAt = nil
	record.summary = summary
	s.deliveries[id] = record
	return cloneCallbackDeliverySummary(summary), nil
}

func cloneCallbackDeliverySummary(summary domain.CallbackDeliverySummary) domain.CallbackDeliverySummary {
	out := summary
	if summary.EndpointID != nil {
		value := *summary.EndpointID
		out.EndpointID = &value
	}
	if summary.LastError != nil {
		value := *summary.LastError
		out.LastError = &value
	}
	if summary.LastStatusCode != nil {
		value := *summary.LastStatusCode
		out.LastStatusCode = &value
	}
	if summary.DeliveredAt != nil {
		value := *summary.DeliveredAt
		out.DeliveredAt = &value
	}
	if summary.DeadAt != nil {
		value := *summary.DeadAt
		out.DeadAt = &value
	}
	return out
}

func newCallbackDeliveryAPITestEnv(t *testing.T) (*httptest.Server, *callbackDeliveryAPIStore, *bytes.Buffer) {
	t.Helper()
	base := newCallbackAPIStore()
	deliveries := &callbackDeliveryAPIStore{
		callbackAPIStore: base,
		deliveries:       map[uuid.UUID]callbackDeliveryAPIRecord{},
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	apiServer := API{
		Store: deliveries, AdminToken: strings.Repeat("z", 32), Logger: logger,
		Metrics: metrics.New(),
	}
	server := httptest.NewServer(apiRouter(apiServer))
	t.Cleanup(server.Close)
	return server, deliveries, &logs
}

func apiRouter(apiServer API) http.Handler { return apiServer.Router() }

func (s *callbackDeliveryAPIStore) addDelivery(tenantID, status, event string,
	requestID uuid.UUID, endpointID *uuid.UUID, createdAt time.Time) domain.CallbackDeliverySummary {
	id := uuid.New()
	summary := domain.CallbackDeliverySummary{
		ID: id, EndpointID: endpointID, RequestID: requestID, Event: event,
		Status: status, Attempts: 2, CreatedAt: createdAt,
	}
	if status == "dead" {
		lastError := "http_status"
		statusCode := 500
		deadAt := createdAt.Add(time.Second)
		summary.LastError = &lastError
		summary.LastStatusCode = &statusCode
		summary.DeadAt = &deadAt
	}
	if status == "delivered" {
		statusCode := 200
		deliveredAt := createdAt.Add(time.Second)
		summary.LastStatusCode = &statusCode
		summary.DeliveredAt = &deliveredAt
	}
	s.mu.Lock()
	s.deliveries[id] = callbackDeliveryAPIRecord{tenantID: tenantID, summary: summary}
	s.mu.Unlock()
	return summary
}

func assertCallbackDeliveryKeys(t *testing.T, raw map[string]any) {
	t.Helper()
	want := []string{
		"id", "endpointId", "requestId", "event", "status", "attempts",
		"lastError", "lastStatusCode", "createdAt", "deliveredAt", "deadAt",
	}
	if len(raw) != len(want) {
		t.Fatalf("delivery keys = %v, want exactly %v", raw, want)
	}
	for _, key := range want {
		if _, ok := raw[key]; !ok {
			t.Fatalf("delivery missing %q: %v", key, raw)
		}
	}
	for _, forbidden := range []string{"payload", "tenantId", "url", "secret", "dedupeKey", "nextAttemptAt", "leaseUntil"} {
		if _, ok := raw[forbidden]; ok {
			t.Fatalf("delivery exposed forbidden field %q: %v", forbidden, raw)
		}
	}
}

func TestCallbackDeliveriesListFiltersPaginationIsolationAndAdmin(t *testing.T) {
	server, st, _ := newCallbackDeliveryAPITestEnv(t)
	adminToken := strings.Repeat("z", 32)
	endpointID := uuid.New()
	otherEndpoint := uuid.New()
	st.mu.Lock()
	st.endpoints[endpointID] = domain.CallbackEndpoint{ID: endpointID, TenantID: "tenant-a", Enabled: true, URL: "https://hooks.example.com/SECRET_URL"}
	st.mu.Unlock()
	requestA := uuid.New()
	requestB := uuid.New()
	base := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	d1 := st.addDelivery("tenant-a", "dead", "request.failed", requestA, &endpointID, base.Add(1*time.Second))
	d2 := st.addDelivery("tenant-a", "delivered", "request.completed", requestA, &endpointID, base.Add(2*time.Second))
	d3 := st.addDelivery("tenant-a", "pending", "request.waiting", requestB, &otherEndpoint, base.Add(3*time.Second))
	st.addDelivery("tenant-b", "dead", "request.failed", requestB, nil, base.Add(4*time.Second))

	fetch := func(path, token string) (int, []byte) {
		t.Helper()
		return callbackHTTP(t, http.MethodGet, server.URL+path, token, nil)
	}
	status, raw := fetch("/v1/callback-deliveries?limit=2", "tenant-key-a")
	if status != http.StatusOK {
		t.Fatalf("list status=%d raw=%s", status, raw)
	}
	if strings.Contains(string(raw), "SECRET_URL") || strings.Contains(string(raw), "payload") {
		t.Fatalf("list leaked forbidden data: %s", raw)
	}
	var page struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"nextCursor"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("first page = %s", raw)
	}
	if page.Items[0]["id"] != d3.ID.String() || page.Items[1]["id"] != d2.ID.String() {
		t.Fatalf("first page ids = %s", raw)
	}
	for _, item := range page.Items {
		assertCallbackDeliveryKeys(t, item)
	}

	status, raw = fetch("/v1/callback-deliveries?limit=2&cursor="+*page.NextCursor, "tenant-key-a")
	if status != http.StatusOK {
		t.Fatalf("second page status=%d raw=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.NextCursor != nil || page.Items[0]["id"] != d1.ID.String() {
		t.Fatalf("second page = %s", raw)
	}
	assertCallbackDeliveryKeys(t, page.Items[0])
	if page.Items[0]["endpointId"] != endpointID.String() || page.Items[0]["lastError"] != "http_status" ||
		page.Items[0]["lastStatusCode"] != float64(500) || page.Items[0]["deadAt"] == nil ||
		page.Items[0]["deliveredAt"] != nil {
		t.Fatalf("dead item fields = %v", page.Items[0])
	}

	filterPath := "/v1/callback-deliveries?status=dead&event=request.failed&requestId=" + requestA.String() + "&endpointId=" + endpointID.String()
	status, raw = fetch(filterPath, "tenant-key-a")
	if status != http.StatusOK {
		t.Fatalf("filtered status=%d raw=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0]["id"] != d1.ID.String() {
		t.Fatalf("filtered page = %s", raw)
	}
	for _, query := range []string{
		"?status=bad", "?event=callback.test", "?requestId=bad", "?endpointId=bad",
		"?limit=0", "?limit=101", "?cursor=bad",
	} {
		if status, raw := fetch("/v1/callback-deliveries"+query, "tenant-key-a"); status != http.StatusBadRequest {
			t.Fatalf("invalid query %s status=%d raw=%s", query, status, raw)
		}
	}

	// Tenant isolation: tenant-b sees only its own delivery.
	status, raw = fetch("/v1/callback-deliveries", "tenant-key-b")
	if status != http.StatusOK || strings.Contains(string(raw), d1.ID.String()) || strings.Contains(string(raw), d2.ID.String()) {
		t.Fatalf("tenant-b list status=%d raw=%s", status, raw)
	}

	// Auth separation and admin list.
	if status, _ := fetch("/v1/callback-deliveries", adminToken); status != http.StatusUnauthorized {
		t.Fatalf("admin token on tenant list status=%d", status)
	}
	if status, _ := fetch("/admin/v1/tenants/tenant-a/callback-deliveries", "tenant-key-a"); status != http.StatusUnauthorized {
		t.Fatalf("tenant token on admin list status=%d", status)
	}
	status, raw = fetch("/admin/v1/tenants/tenant-a/callback-deliveries?status=dead", adminToken)
	if status != http.StatusOK {
		t.Fatalf("admin list status=%d raw=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0]["id"] != d1.ID.String() {
		t.Fatalf("admin filtered page = %s", raw)
	}
	if status, _ := fetch("/admin/v1/tenants/missing/callback-deliveries", adminToken); status != http.StatusNotFound {
		t.Fatalf("admin unknown tenant list status=%d", status)
	}
	if status, _ := fetch("/admin/v1/tenants/missing/callback-deliveries?status=bad", adminToken); status != http.StatusNotFound {
		t.Fatalf("admin unknown tenant invalid query status=%d", status)
	}
}

func TestCallbackDeliveryRedriveStatesAuditAndAdmin(t *testing.T) {
	server, st, logs := newCallbackDeliveryAPITestEnv(t)
	adminToken := strings.Repeat("z", 32)
	endpointID := uuid.New()
	st.mu.Lock()
	st.endpoints[endpointID] = domain.CallbackEndpoint{ID: endpointID, TenantID: "tenant-a", Enabled: true, URL: "https://hooks.example.com/CALLBACK_URL_SECRET"}
	st.mu.Unlock()
	requestID := uuid.New()
	deadAt := time.Date(2026, 12, 23, 8, 0, 1, 0, time.UTC)
	createdAt := deadAt.Add(-time.Second)
	dead := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &endpointID, createdAt)
	deadID := dead.ID

	status, raw := callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+deadID.String()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusOK {
		t.Fatalf("tenant redrive status=%d raw=%s", status, raw)
	}
	if strings.Contains(string(raw), "CALLBACK_URL_SECRET") || strings.Contains(string(raw), "payload") {
		t.Fatalf("redrive leaked forbidden data: %s", raw)
	}
	var response struct {
		Delivery map[string]any `json:"delivery"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	assertCallbackDeliveryKeys(t, response.Delivery)
	if response.Delivery["id"] != deadID.String() || response.Delivery["status"] != "pending" ||
		response.Delivery["attempts"] != float64(0) || response.Delivery["requestId"] != requestID.String() ||
		response.Delivery["lastError"] != nil || response.Delivery["lastStatusCode"] != nil ||
		response.Delivery["deliveredAt"] != nil || response.Delivery["deadAt"] != nil {
		t.Fatalf("redriven delivery = %v", response.Delivery)
	}

	// Second redrive is a 409 because the row is pending, not dead.
	status, raw = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+deadID.String()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "not dead") {
		t.Fatalf("repeat redrive status=%d raw=%s", status, raw)
	}

	// Cross-tenant and unknown are 404.
	status, _ = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+deadID.String()+"/redrive", "tenant-key-b", nil)
	if status != http.StatusNotFound {
		t.Fatalf("cross-tenant redrive status=%d", status)
	}
	status, _ = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+uuid.NewString()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusNotFound {
		t.Fatalf("unknown redrive status=%d", status)
	}

	// Delivered rows cannot be redriven.
	delivered := st.addDelivery("tenant-a", "delivered", "request.completed", requestID, &endpointID, createdAt.Add(2*time.Second))
	status, raw = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+delivered.ID.String()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "not dead") {
		t.Fatalf("delivered redrive status=%d raw=%s", status, raw)
	}

	// Disabled endpoint rejects dead redrive with 409.
	disabledEndpoint := uuid.New()
	st.mu.Lock()
	st.endpoints[disabledEndpoint] = domain.CallbackEndpoint{ID: disabledEndpoint, TenantID: "tenant-a", Enabled: false}
	st.mu.Unlock()
	disabled := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &disabledEndpoint, createdAt.Add(3*time.Second))
	status, raw = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+disabled.ID.String()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback endpoint is disabled") {
		t.Fatalf("disabled endpoint redrive status=%d raw=%s", status, raw)
	}

	// Deleted endpoint (endpointId null) rejects dead redrive with 409.
	deleted := st.addDelivery("tenant-a", "dead", "request.failed", requestID, nil, createdAt.Add(4*time.Second))
	status, raw = callbackHTTP(t, http.MethodPost, server.URL+"/v1/callback-deliveries/"+deleted.ID.String()+"/redrive", "tenant-key-a", nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback endpoint is deleted") {
		t.Fatalf("deleted endpoint redrive status=%d raw=%s", status, raw)
	}

	// Admin redrive works for a dead delivery; unknown tenant/cross-tenant are 404.
	adminDead := st.addDelivery("tenant-a", "dead", "request.completed", requestID, &endpointID, createdAt.Add(5*time.Second))
	status, raw = callbackHTTP(t, http.MethodPost, server.URL+"/admin/v1/tenants/tenant-a/callback-deliveries/"+adminDead.ID.String()+"/redrive", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"status":"pending"`) {
		t.Fatalf("admin redrive status=%d raw=%s", status, raw)
	}
	if status, _ := callbackHTTP(t, http.MethodPost, server.URL+"/admin/v1/tenants/missing/callback-deliveries/"+adminDead.ID.String()+"/redrive", adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("admin unknown tenant redrive status=%d", status)
	}
	otherDead := st.addDelivery("tenant-b", "dead", "request.failed", requestID, nil, createdAt.Add(6*time.Second))
	if status, _ := callbackHTTP(t, http.MethodPost, server.URL+"/admin/v1/tenants/tenant-a/callback-deliveries/"+otherDead.ID.String()+"/redrive", adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("admin cross-tenant redrive status=%d", status)
	}
	if status, _ := callbackHTTP(t, http.MethodPost, server.URL+"/admin/v1/tenants/tenant-a/callback-deliveries/"+deadID.String()+"/redrive", "tenant-key-a", nil); status != http.StatusUnauthorized {
		t.Fatalf("tenant token on admin redrive status=%d", status)
	}

	// Audit includes tenant/actor/delivery/request and never payload/URL/secret.
	text := logs.String()
	for _, line := range strings.Split(text, "\n") {
		if !strings.Contains(line, `"audit_event":"callback.redrive"`) {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["audit_result"] == "success" {
			for _, key := range []string{"tenant_id", "actor", "delivery_id", "request_id"} {
				if value, _ := entry[key].(string); value == "" {
					t.Fatalf("success audit missing %s: %s", key, line)
				}
			}
		}
	}
	for _, forbidden := range []string{"CALLBACK_URL_SECRET", "payload", "secret"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("audit log leaked %q: %s", forbidden, text)
		}
	}
	if !strings.Contains(text, `"audit_event":"callback.redrive"`) || !strings.Contains(text, `"actor":"tenant:tenant-a"`) {
		t.Fatalf("missing callback.redrive audit: %s", text)
	}
}

type callbackDeliverySessionStore struct {
	tenantToken string
	tenant      domain.ConsoleSession
	adminToken  string
	admin       domain.ConsoleSession
}

func (callbackDeliverySessionStore) AuthenticateCredential(context.Context, string) (domain.TenantCredential, error) {
	return domain.TenantCredential{}, pgx.ErrNoRows
}

func (callbackDeliverySessionStore) CreateConsoleSession(context.Context, domain.ConsoleSessionInput) (domain.NewConsoleSession, error) {
	return domain.NewConsoleSession{}, nil
}

func (s callbackDeliverySessionStore) GetTenantSession(_ context.Context, token string) (domain.ConsoleSession, error) {
	if token != "" && token == s.tenantToken {
		return s.tenant, nil
	}
	return domain.ConsoleSession{}, pgx.ErrNoRows
}

func (s callbackDeliverySessionStore) GetAdminSession(_ context.Context, token, credentialHash string) (domain.ConsoleSession, error) {
	if token != "" && token == s.adminToken && credentialHash == s.admin.CredentialHash {
		return s.admin, nil
	}
	return domain.ConsoleSession{}, pgx.ErrNoRows
}

func (callbackDeliverySessionStore) RevokeConsoleSession(context.Context, uuid.UUID) error {
	return nil
}
func (callbackDeliverySessionStore) CleanupConsoleSessions(context.Context) error { return nil }

func callbackDeliveryRequest(t *testing.T, method, url string, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res.StatusCode, raw
}

func TestCallbackDeliveryRedriveAuditIdentities(t *testing.T) {
	base := newCallbackAPIStore()
	st := &callbackDeliveryAPIStore{
		callbackAPIStore: base,
		deliveries:       map[uuid.UUID]callbackDeliveryAPIRecord{},
	}
	endpointID := uuid.New()
	st.mu.Lock()
	st.endpoints[endpointID] = domain.CallbackEndpoint{ID: endpointID, TenantID: "tenant-a", Enabled: true}
	st.mu.Unlock()
	adminToken := strings.Repeat("z", 32)
	adminSessionID := uuid.New()
	tenantSessionID := uuid.New()
	sessions := callbackDeliverySessionStore{
		tenantToken: "tenant-cookie",
		tenant: domain.ConsoleSession{
			ID: tenantSessionID, CSRFToken: "tenant-csrf", Kind: "tenant", TenantID: "tenant-a",
		},
		adminToken: "admin-cookie",
		admin: domain.ConsoleSession{
			ID: adminSessionID, CSRFToken: "admin-csrf", Kind: "admin",
			CredentialHash: hashCredential(adminToken),
		},
	}
	var logs bytes.Buffer
	server := httptest.NewServer(API{
		Store: st, Sessions: sessions, AdminToken: adminToken,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Metrics: metrics.New(),
	}.Router())
	t.Cleanup(server.Close)

	requestID := uuid.New()
	baseTime := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	tenantKeyDead := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &endpointID, baseTime)
	tenantCookieDead := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &endpointID, baseTime.Add(time.Second))
	adminBearerDead := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &endpointID, baseTime.Add(2*time.Second))
	adminCookieDead := st.addDelivery("tenant-a", "dead", "request.failed", requestID, &endpointID, baseTime.Add(3*time.Second))

	cases := []struct {
		name      string
		path      string
		summary   domain.CallbackDeliverySummary
		headers   map[string]string
		wantActor string
		wantKind  string
	}{
		{
			name:      "tenant_key",
			path:      "/v1/callback-deliveries/" + tenantKeyDead.ID.String() + "/redrive",
			summary:   tenantKeyDead,
			headers:   map[string]string{"Authorization": "Bearer tenant-key-a"},
			wantActor: "tenant:tenant-a",
			wantKind:  "tenant",
		},
		{
			name:    "tenant_cookie",
			path:    "/v1/callback-deliveries/" + tenantCookieDead.ID.String() + "/redrive",
			summary: tenantCookieDead,
			headers: map[string]string{
				"Cookie": tenantSessionCookie + "=tenant-cookie", "X-CSRF-Token": "tenant-csrf",
			},
			wantActor: "session:" + tenantSessionID.String(),
			wantKind:  "tenant",
		},
		{
			name:      "admin_bearer",
			path:      "/admin/v1/tenants/tenant-a/callback-deliveries/" + adminBearerDead.ID.String() + "/redrive",
			summary:   adminBearerDead,
			headers:   map[string]string{"Authorization": "Bearer " + adminToken},
			wantActor: adminTokenPrincipal(adminToken),
			wantKind:  "admin",
		},
		{
			name:    "admin_cookie",
			path:    "/admin/v1/tenants/tenant-a/callback-deliveries/" + adminCookieDead.ID.String() + "/redrive",
			summary: adminCookieDead,
			headers: map[string]string{
				"Cookie": adminSessionCookie + "=admin-cookie", "X-CSRF-Token": "admin-csrf",
			},
			wantActor: adminTokenPrincipal(adminToken),
			wantKind:  "admin",
		},
	}
	expected := make(map[string][2]string, len(cases))
	for _, tc := range cases {
		status, raw := callbackDeliveryRequest(t, http.MethodPost, server.URL+tc.path, tc.headers)
		if status != http.StatusOK {
			t.Fatalf("%s redrive status=%d raw=%s", tc.name, status, raw)
		}
		expected[tc.summary.ID.String()] = [2]string{tc.wantActor, tc.wantKind}
	}

	seen := map[string]bool{}
	for _, line := range strings.Split(logs.String(), "\n") {
		if !strings.Contains(line, `"audit_event":"callback.redrive"`) {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["audit_result"] != "success" {
			continue
		}
		deliveryID, _ := entry["delivery_id"].(string)
		want, ok := expected[deliveryID]
		if !ok {
			t.Fatalf("unexpected success audit delivery_id %q: %s", deliveryID, line)
		}
		if entry["actor"] != want[0] || entry["actor_kind"] != want[1] {
			t.Fatalf("audit for %s = actor %v kind %v, want %q/%q: %s",
				deliveryID, entry["actor"], entry["actor_kind"], want[0], want[1], line)
		}
		seen[deliveryID] = true
	}
	for id := range expected {
		if !seen[id] {
			t.Fatalf("missing success audit for delivery %s", id)
		}
	}
}
