//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const callbackTestPayloadSentinel = "CALLBACK_PAYLOAD_SENTINEL_SECRET"

func insertCallbackDeliveryTestRow(t *testing.T, ctx context.Context, conn *pgx.Conn,
	tenantID string, endpointID uuid.UUID, requestID uuid.UUID, event, status string, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	payload := []byte(`{"id":"` + id.String() + `","event":"` + event + `","sentinel":"` + callbackTestPayloadSentinel + `"}`)
	var deadAt, deliveredAt any
	attempts := 0
	var lastError any
	var lastStatusCode any
	switch status {
	case "dead":
		attempts = 7
		lastError = "http_status"
		lastStatusCode = 500
		deadAt = createdAt.Add(time.Second)
	case "delivered":
		attempts = 1
		lastStatusCode = 200
		deliveredAt = createdAt.Add(time.Second)
	}
	dedupe := "test-" + id.String()
	if _, err := conn.Exec(ctx, `INSERT INTO vela.callback_deliveries
		(id, tenant_id, endpoint_id, request_id, event, dedupe_key, payload, status,
		 attempts, next_attempt_at, last_error, last_status_code, created_at, delivered_at, dead_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11,$12,$13,$14,$15)`,
		id, tenantID, endpointID, requestID, event, dedupe, string(payload), status,
		attempts, createdAt, lastError, lastStatusCode, createdAt, deliveredAt, deadAt); err != nil {
		t.Fatal(err)
	}
	return id
}

func redriveCallbackDeliveryHTTP(t *testing.T, baseURL, path, token string, headers map[string]string) (int, []byte) {
	t.Helper()
	return policyJSONRequest(t, http.MethodPost, baseURL+path, token, nil, headers)
}

func TestCallbackDeliveriesListIsolationRedriveRaceAndAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	ring := testPolicyKeyRing(t, 1, 0, 1)
	receiver := newCallbackReceiver(t)
	host := callbackReceiverHost(t, receiver.server.URL)
	const secret = "CALLBACK_DELIVERY_UI_SECRET"
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, secret, 2000, nil)
	server := newCallbackIntegrationServer(t, db, logger,
		callbackReceiverClientNoError(receiver, []string{host}), ring, []string{host})

	call(t, server.URL, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other-deliveries"}, 201, nil)
	var otherKey domain.APIKey
	call(t, server.URL, "POST", "/admin/v1/tenants/other-deliveries/api-keys", adminToken, nil, 201, &otherKey)

	request1 := createCallbackTestRequest(t, ctx, db, "cb-delivery-list-1", "PROMPT_SENTINEL_1", receiver.server.URL)
	request2 := createCallbackTestRequest(t, ctx, db, "cb-delivery-list-2", "PROMPT_SENTINEL_2", receiver.server.URL)
	base := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	dDead1 := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request1.ID,
		callback.EventFailed, "dead", base.Add(1*time.Second))
	dDelivered := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request1.ID,
		callback.EventCompleted, "delivered", base.Add(2*time.Second))
	dPending := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request2.ID,
		callback.EventWaiting, "pending", base.Add(3*time.Second))
	dDeadDisabled := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request2.ID,
		callback.EventFailed, "dead", base.Add(4*time.Second))
	dDeadDeleted := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request1.ID,
		callback.EventWaiting, "dead", base.Add(5*time.Second))

	fetchList := func(path, token string) (int, []byte) {
		t.Helper()
		return rawGet(t, server.URL, path, token)
	}
	type listPage struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"nextCursor"`
	}
	decodeList := func(raw []byte) listPage {
		t.Helper()
		var page listPage
		decodeBody(t, raw, &page)
		return page
	}
	assertSafe := func(raw []byte) {
		t.Helper()
		for _, forbidden := range []string{callbackTestPayloadSentinel, secret, "payload", receiver.server.URL, "PROMPT_SENTINEL"} {
			if strings.Contains(string(raw), forbidden) {
				t.Fatalf("delivery list leaked %q: %s", forbidden, raw)
			}
		}
	}

	// Cursor pagination, exact safe fields, and no payload/url/secret.
	status, raw := fetchList("/v1/callback-deliveries?limit=2", testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("list status=%d raw=%s", status, raw)
	}
	assertSafe(raw)
	page := decodeList(raw)
	if len(page.Items) != 2 || page.NextCursor == nil {
		t.Fatalf("page1 = %s", raw)
	}
	wantKeys := map[string]bool{
		"id": true, "endpointId": true, "requestId": true, "event": true,
		"status": true, "attempts": true, "lastError": true, "lastStatusCode": true,
		"createdAt": true, "deliveredAt": true, "deadAt": true,
	}
	for _, item := range page.Items {
		if len(item) != len(wantKeys) {
			t.Fatalf("item keys = %v", item)
		}
		for key := range wantKeys {
			if _, ok := item[key]; !ok {
				t.Fatalf("item missing %q: %v", key, item)
			}
		}
		for _, forbidden := range []string{"payload", "tenantId", "url", "secret", "dedupeKey"} {
			if _, ok := item[forbidden]; ok {
				t.Fatalf("item exposed %q: %v", forbidden, item)
			}
		}
	}
	if page.Items[0]["id"] != dDeadDeleted.String() || page.Items[1]["id"] != dDeadDisabled.String() {
		t.Fatalf("page1 order = %s", raw)
	}
	status, raw = fetchList("/v1/callback-deliveries?limit=2&cursor="+url.QueryEscape(*page.NextCursor), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("page2 status=%d raw=%s", status, raw)
	}
	page = decodeList(raw)
	if len(page.Items) != 2 || page.NextCursor == nil ||
		page.Items[0]["id"] != dPending.String() || page.Items[1]["id"] != dDelivered.String() {
		t.Fatalf("page2 = %s", raw)
	}
	if page.Items[1]["deliveredAt"] == nil || page.Items[1]["deadAt"] != nil {
		t.Fatalf("delivered item = %v", page.Items[1])
	}
	status, raw = fetchList("/v1/callback-deliveries?limit=2&cursor="+url.QueryEscape(*page.NextCursor), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("page3 status=%d raw=%s", status, raw)
	}
	page = decodeList(raw)
	if len(page.Items) != 1 || page.NextCursor != nil || page.Items[0]["id"] != dDead1.String() {
		t.Fatalf("page3 = %s", raw)
	}
	if page.Items[0]["lastError"] != "http_status" || page.Items[0]["lastStatusCode"] != float64(500) ||
		page.Items[0]["deadAt"] == nil || page.Items[0]["deliveredAt"] != nil {
		t.Fatalf("dead item = %v", page.Items[0])
	}

	// Filters.
	status, raw = fetchList("/v1/callback-deliveries?status=dead&event=request.failed&requestId="+
		request2.ID.String()+"&endpointId="+endpoint.ID.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("filtered status=%d raw=%s", status, raw)
	}
	page = decodeList(raw)
	if len(page.Items) != 1 || page.Items[0]["id"] != dDeadDisabled.String() {
		t.Fatalf("filtered = %s", raw)
	}
	status, raw = fetchList("/v1/callback-deliveries?requestId="+request1.ID.String(), testAPIToken)
	if status != http.StatusOK || len(decodeList(raw).Items) != 3 {
		t.Fatalf("request filter status=%d raw=%s", status, raw)
	}
	for _, query := range []string{
		"?status=unknown", "?event=callback.test", "?requestId=nope", "?endpointId=nope",
		"?limit=0", "?limit=101", "?cursor=bad",
	} {
		if status, raw := fetchList("/v1/callback-deliveries"+query, testAPIToken); status != http.StatusBadRequest ||
			!strings.Contains(string(raw), "invalid query") {
			t.Fatalf("invalid query %s status=%d raw=%s", query, status, raw)
		}
	}

	// Tenant isolation and auth separation.
	status, raw = fetchList("/v1/callback-deliveries", otherKey.Key)
	if status != http.StatusOK || strings.Contains(string(raw), dDead1.String()) || !strings.Contains(string(raw), `"items":[]`) {
		t.Fatalf("other tenant list status=%d raw=%s", status, raw)
	}
	if status, _ := fetchList("/v1/callback-deliveries", adminToken); status != http.StatusUnauthorized {
		t.Fatalf("admin token on tenant list status=%d", status)
	}
	if status, _ := fetchList("/admin/v1/tenants/integration/callback-deliveries", testAPIToken); status != http.StatusUnauthorized {
		t.Fatalf("tenant token on admin list status=%d", status)
	}
	status, raw = fetchList("/admin/v1/tenants/integration/callback-deliveries?status=dead&event=request.failed", adminToken)
	if status != http.StatusOK || len(decodeList(raw).Items) != 2 {
		t.Fatalf("admin list status=%d raw=%s", status, raw)
	}
	if status, _ := fetchList("/admin/v1/tenants/missing/callback-deliveries", adminToken); status != http.StatusNotFound {
		t.Fatalf("admin unknown tenant list status=%d", status)
	}

	// Redrive: disabled endpoint 409, cross-tenant 404, non-dead 409, successful
	// redrive keeps the delivery id/payload and is picked up by the worker.
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_endpoints SET enabled=false WHERE id=$1`, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDeadDisabled.String()+"/redrive", testAPIToken, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback endpoint is disabled") {
		t.Fatalf("disabled redrive status=%d raw=%s", status, raw)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_endpoints SET enabled=true WHERE id=$1`, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDead1.String()+"/redrive", otherKey.Key, nil)
	if status != http.StatusNotFound {
		t.Fatalf("cross-tenant redrive status=%d raw=%s", status, raw)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+uuid.NewString()+"/redrive", testAPIToken, nil)
	if status != http.StatusNotFound {
		t.Fatalf("unknown redrive status=%d raw=%s", status, raw)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDelivered.String()+"/redrive", testAPIToken, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback delivery is not dead") {
		t.Fatalf("delivered redrive status=%d raw=%s", status, raw)
	}

	// Tenant cookie session writes require CSRF; successful redrive is audited.
	tenantCookie, tenantLogin := loginTenant(t, server.URL, testAPIToken)
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDead1.String()+"/redrive", "",
		map[string]string{"Cookie": authCookieHeader(tenantCookie)})
	if status != http.StatusForbidden || !strings.Contains(string(raw), "invalid csrf token") {
		t.Fatalf("cookie redrive without CSRF status=%d raw=%s", status, raw)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDead1.String()+"/redrive", "",
		map[string]string{"Cookie": authCookieHeader(tenantCookie), "X-CSRF-Token": tenantLogin.CSRFToken})
	if status != http.StatusOK {
		t.Fatalf("cookie redrive status=%d raw=%s", status, raw)
	}
	for _, forbidden := range []string{callbackTestPayloadSentinel, secret, receiver.server.URL} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("redrive response leaked %q: %s", forbidden, raw)
		}
	}
	var redriveResponse struct {
		Delivery map[string]any `json:"delivery"`
	}
	if err := json.Unmarshal(raw, &redriveResponse); err != nil {
		t.Fatal(err)
	}
	if redriveResponse.Delivery["id"] != dDead1.String() || redriveResponse.Delivery["status"] != "pending" ||
		redriveResponse.Delivery["attempts"] != float64(0) || redriveResponse.Delivery["lastError"] != nil ||
		redriveResponse.Delivery["lastStatusCode"] != nil || redriveResponse.Delivery["deadAt"] != nil ||
		redriveResponse.Delivery["deliveredAt"] != nil {
		t.Fatalf("redriven delivery = %v", redriveResponse.Delivery)
	}
	row := loadCallbackDeliveryRow(t, ctx, conn, dDead1)
	if row.Status != "pending" || row.Attempts != 0 || row.DeadAt.Valid || row.DeliveredAt.Valid ||
		row.LeaseUntil.Valid || row.LastError.Valid || row.LastStatusCode.Valid || !row.NextAttemptAt.Valid {
		t.Fatalf("redriven row = %+v", row)
	}
	if !strings.Contains(string(row.Payload), callbackTestPayloadSentinel) {
		t.Fatalf("payload was not preserved on redrive: %s", row.Payload)
	}
	// Only one of two concurrent redrives can win (already-tested deterministic
	// state here; the race test below exercises concurrent requests).
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDead1.String()+"/redrive", testAPIToken, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback delivery is not dead") {
		t.Fatalf("repeat redrive status=%d raw=%s", status, raw)
	}

	// Worker picks up the pending row with the same delivery id. Keep the
	// unrelated pending fixture row out of this claim batch.
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
		SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id=$1`, dPending); err != nil {
		t.Fatal(err)
	}
	deliverer := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if receiver.callCount() != 1 {
		t.Fatalf("receiver calls = %d, want 1", receiver.callCount())
	}
	callRecord := receiver.recorded()[0]
	if callRecord.Header.Get(callback.DeliveryHeader) != dDead1.String() {
		t.Fatalf("redrive delivery id header = %q", callRecord.Header.Get(callback.DeliveryHeader))
	}
	row = loadCallbackDeliveryRow(t, ctx, conn, dDead1)
	if row.Status != "delivered" || row.Attempts != 1 || !row.DeliveredAt.Valid {
		t.Fatalf("delivered redrive row = %+v", row)
	}

	// Deleting the endpoint clears endpoint_id; dead redrive returns 409 deleted.
	if status, raw := policyJSONRequest(t, http.MethodDelete,
		server.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpoint.ID.String(), adminToken, nil, nil); status != http.StatusNoContent {
		t.Fatalf("delete endpoint status=%d raw=%s", status, raw)
	}
	row = loadCallbackDeliveryRow(t, ctx, conn, dDeadDeleted)
	if row.EndpointID.Valid {
		t.Fatalf("deleted endpoint did not clear delivery endpoint_id: %+v", row.EndpointID)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL, "/v1/callback-deliveries/"+dDeadDeleted.String()+"/redrive", testAPIToken, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "callback endpoint is deleted") {
		t.Fatalf("deleted endpoint redrive status=%d raw=%s", status, raw)
	}
	// No endpoint filter must still list dead rows whose endpoint was deleted
	// (endpoint_id NULL) with endpointId null, for both tenant and admin lists.
	for _, path := range []string{
		"/v1/callback-deliveries",
		"/admin/v1/tenants/integration/callback-deliveries",
	} {
		token := testAPIToken
		if strings.HasPrefix(path, "/admin/") {
			token = adminToken
		}
		status, raw = fetchList(path, token)
		if status != http.StatusOK {
			t.Fatalf("deleted endpoint list %s status=%d raw=%s", path, status, raw)
		}
		found := false
		for _, item := range decodeList(raw).Items {
			if item["id"] != dDeadDeleted.String() {
				continue
			}
			found = true
			if item["endpointId"] != nil || item["status"] != "dead" || item["lastError"] != "http_status" {
				t.Fatalf("deleted endpoint item from %s = %v", path, item)
			}
		}
		if !found {
			t.Fatalf("deleted endpoint dead delivery missing from %s: %s", path, raw)
		}
	}

	// Admin redrive + admin cookie CSRF.
	secondEndpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, secret, 2000, nil)
	dAdmin := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", secondEndpoint.ID, request1.ID,
		callback.EventCompleted, "dead", base.Add(6*time.Second))
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL,
		"/admin/v1/tenants/integration/callback-deliveries/"+dAdmin.String()+"/redrive", adminToken, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"status":"pending"`) {
		t.Fatalf("admin redrive status=%d raw=%s", status, raw)
	}
	dAdminCookie := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", secondEndpoint.ID, request1.ID,
		callback.EventWaiting, "dead", base.Add(7*time.Second))
	adminCookie, adminLogin := loginAdmin(t, server.URL, adminToken)
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL,
		"/admin/v1/tenants/integration/callback-deliveries/"+dAdminCookie.String()+"/redrive", "",
		map[string]string{"Cookie": authCookieHeader(adminCookie)})
	if status != http.StatusForbidden || !strings.Contains(string(raw), "invalid csrf token") {
		t.Fatalf("admin cookie redrive without CSRF status=%d raw=%s", status, raw)
	}
	status, raw = redriveCallbackDeliveryHTTP(t, server.URL,
		"/admin/v1/tenants/integration/callback-deliveries/"+dAdminCookie.String()+"/redrive", "",
		map[string]string{"Cookie": authCookieHeader(adminCookie), "X-CSRF-Token": adminLogin.CSRFToken})
	if status != http.StatusOK {
		t.Fatalf("admin cookie redrive status=%d raw=%s", status, raw)
	}
	if status, _ := redriveCallbackDeliveryHTTP(t, server.URL,
		"/admin/v1/tenants/missing/callback-deliveries/"+dAdmin.String()+"/redrive", adminToken, nil); status != http.StatusNotFound {
		t.Fatalf("admin unknown tenant redrive status=%d", status)
	}

	// Audit: callback.redrive carries tenant/actor/delivery/request and never
	// payload/secret/URL.
	logs := logBuffer.String()
	sawSuccess := false
	for _, line := range strings.Split(logs, "\n") {
		if !strings.Contains(line, `"audit_event":"callback.redrive"`) {
			continue
		}
		for _, forbidden := range []string{callbackTestPayloadSentinel, secret, receiver.server.URL} {
			if strings.Contains(line, forbidden) {
				t.Fatalf("callback.redrive audit leaked %q: %s", forbidden, line)
			}
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		if entry["audit_result"] != "success" {
			continue
		}
		sawSuccess = true
		for _, key := range []string{"tenant_id", "actor", "delivery_id", "request_id"} {
			if value, _ := entry[key].(string); value == "" {
				t.Fatalf("callback.redrive success audit missing %s: %s", key, line)
			}
		}
		if entry["tenant_id"] != "integration" {
			t.Fatalf("callback.redrive audit tenant = %v", entry["tenant_id"])
		}
	}
	if !sawSuccess {
		t.Fatalf("missing successful callback.redrive audit: %s", logs)
	}
	type auditIdentity struct {
		actor string
		kind  string
	}
	successAudits := map[string]auditIdentity{}
	for _, line := range strings.Split(logs, "\n") {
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
		actor, _ := entry["actor"].(string)
		kind, _ := entry["actor_kind"].(string)
		successAudits[deliveryID] = auditIdentity{actor: actor, kind: kind}
	}
	adminBearer := successAudits[dAdmin.String()]
	adminCookieAudit := successAudits[dAdminCookie.String()]
	if adminBearer.kind != "admin" || adminCookieAudit.kind != "admin" ||
		adminBearer.actor == "" || adminBearer.actor != adminCookieAudit.actor {
		t.Fatalf("admin audit identities differ: bearer=%+v cookie=%+v", adminBearer, adminCookieAudit)
	}
	if tenantCookieAudit := successAudits[dDead1.String()]; tenantCookieAudit.kind != "tenant" ||
		!strings.HasPrefix(tenantCookieAudit.actor, "session:") {
		t.Fatalf("tenant cookie audit identity = %+v", tenantCookieAudit)
	}
	if strings.Contains(logs, callbackTestPayloadSentinel) {
		t.Fatalf("logs leaked callback payload sentinel: %s", logs)
	}
}

func TestCallbackRedriveConcurrentRace(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	ring := testPolicyKeyRing(t, 1, 0, 1)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, "https://hooks.example.com/race", "RACE_SECRET", 2000, nil)
	server := newCallbackIntegrationServer(t, db, logger, nil, ring, nil)
	request := createCallbackTestRequest(t, ctx, db, "cb-race", "race prompt", endpoint.URL)
	base := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	id := insertCallbackDeliveryTestRow(t, ctx, conn, "integration", endpoint.ID, request.ID,
		callback.EventCompleted, "dead", base)

	const workers = 8
	statuses := make(chan int, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req, err := http.NewRequest(http.MethodPost,
				server.URL+"/v1/callback-deliveries/"+id.String()+"/redrive", nil)
			if err != nil {
				statuses <- 0
				return
			}
			req.Header.Set("Authorization", "Bearer "+testAPIToken)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				statuses <- 0
				return
			}
			_, _ = io.Copy(io.Discard, res.Body)
			_ = res.Body.Close()
			statuses <- res.StatusCode
		}()
	}
	close(start)
	wg.Wait()
	close(statuses)
	okCount, conflictCount := 0, 0
	for status := range statuses {
		switch status {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflictCount++
		default:
			t.Fatalf("unexpected concurrent redrive status=%d", status)
		}
	}
	if okCount != 1 || conflictCount != workers-1 {
		t.Fatalf("concurrent redrive ok=%d conflict=%d, want 1/%d", okCount, conflictCount, workers-1)
	}
	row := loadCallbackDeliveryRow(t, ctx, conn, id)
	if row.Status != "pending" || row.Attempts != 0 || row.DeadAt.Valid || row.DeliveredAt.Valid || row.LeaseUntil.Valid {
		t.Fatalf("race redriven row = %+v", row)
	}
}
