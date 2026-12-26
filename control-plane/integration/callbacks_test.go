//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func newCallbackIntegrationServer(t *testing.T, db *store.Store, logger *slog.Logger,
	client *http.Client, ring *policy.KeyRing, allowlist []string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Prober: fakeProber{}, Logger: logger,
		PolicyKeyRing: ring, CallbackHTTPClient: client, CallbackAllowlist: allowlist,
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func createCallbackEndpointHTTP(t *testing.T, baseURL, tenantID string, body map[string]any) (int, []byte) {
	t.Helper()
	return policyJSONRequest(t, http.MethodPost,
		baseURL+"/admin/v1/tenants/"+tenantID+"/callback-endpoints", adminToken, body, nil)
}

func callbackRaceRequest(ctx context.Context, method, url, token string, body []byte) (int, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return 0, err
	}
	return res.StatusCode, nil
}

func callbackEndpointID(t *testing.T, raw []byte) uuid.UUID {
	t.Helper()
	var response struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	decodeBody(t, raw, &response)
	if response.Endpoint.ID == uuid.Nil {
		t.Fatalf("missing endpoint id in %s", raw)
	}
	return response.Endpoint.ID
}

func TestCallbackEndpointsRegistrationRequestLinkageAndMigration(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if migrations.Version != 30 {
		t.Fatalf("migrations.Version = %d, want 30", migrations.Version)
	}
	if version != migrations.Version {
		t.Fatalf("schema version = %d, want %d", version, migrations.Version)
	}
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	ring := testPolicyKeyRing(t, 1, 0, 1)
	stub := newPolicyHookStub(t)
	server := newCallbackIntegrationServer(t, db, logger, stub.server.Client(), ring, nil)
	base := server.URL
	agent := register(t, base, "integration", "callback-agent")
	otherAgent := register(t, base, "integration", "callback-other")
	call(t, base, "POST", "/admin/v1/tenants", adminToken, map[string]string{"id": "other-callback"}, 201, nil)
	var otherKey domain.APIKey
	call(t, base, "POST", "/admin/v1/tenants/other-callback/api-keys", adminToken, nil, 201, &otherKey)
	otherTenantAgent := register(t, base, "other-callback", "other-callback-agent")

	// Missing encryption key: create returns 503 secret encryption unavailable.
	noKeyServer := newCallbackIntegrationServer(t, db, logger, nil, nil, nil)
	if status, raw := createCallbackEndpointHTTP(t, noKeyServer.URL, "integration", map[string]any{
		"url": "https://hooks.example.com/no-key", "secret": "s",
	}); status != http.StatusServiceUnavailable || !strings.Contains(string(raw), "secret encryption unavailable") {
		t.Fatalf("missing key create status=%d raw=%s", status, raw)
	}

	const secret = "CALLBACK_INTEGRATION_SECRET"
	status, raw := createCallbackEndpointHTTP(t, base, "integration", map[string]any{
		"url": "https://hooks.example.com/cb", "secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create global endpoint status=%d raw=%s", status, raw)
	}
	if strings.Contains(string(raw), secret) || strings.Contains(string(raw), `"secret"`) ||
		strings.Contains(string(raw), "secretCiphertext") || strings.Contains(string(raw), "secretKeyVersion") {
		t.Fatalf("create leaked secret: %s", raw)
	}
	globalID := callbackEndpointID(t, raw)
	var created struct {
		Endpoint domain.CallbackEndpoint `json:"endpoint"`
	}
	decodeBody(t, raw, &created)
	if created.Endpoint.TenantID != "integration" || created.Endpoint.AgentID != nil ||
		!created.Endpoint.Enabled || !created.Endpoint.HasSecret || created.Endpoint.TimeoutMS != 10000 ||
		len(created.Endpoint.Events) != 3 {
		t.Fatalf("created endpoint = %+v", created.Endpoint)
	}
	var ciphertext []byte
	var keyVersion int
	if err := conn.QueryRow(ctx, `SELECT secret_ciphertext, secret_key_version FROM vela.callback_endpoints WHERE id=$1`, globalID).
		Scan(&ciphertext, &keyVersion); err != nil {
		t.Fatal(err)
	}
	if len(ciphertext) == 0 || strings.Contains(string(ciphertext), secret) || keyVersion != 1 {
		t.Fatalf("stored secret insecure len=%d version=%d", len(ciphertext), keyVersion)
	}
	if plain, err := ring.Decrypt(ciphertext, keyVersion); err != nil || string(plain) != secret {
		t.Fatalf("decrypt endpoint secret = %q err=%v", plain, err)
	}

	status, raw = createCallbackEndpointHTTP(t, base, "integration", map[string]any{
		"url": "https://hooks.example.com/agent", "secret": "agent-secret", "agentId": agent.Agent.ID.String(),
	})
	if status != http.StatusCreated {
		t.Fatalf("create agent endpoint status=%d raw=%s", status, raw)
	}
	agentEndpointID := callbackEndpointID(t, raw)

	// Validation, duplicates, unknown tenant/agent.
	for name, test := range map[string]struct {
		tenant string
		body   map[string]any
		want   int
	}{
		"http_url":        {"integration", map[string]any{"url": "http://hooks.example.com/x", "secret": "s"}, 400},
		"fragment":        {"integration", map[string]any{"url": "https://hooks.example.com/x#f", "secret": "s"}, 400},
		"missing_secret":  {"integration", map[string]any{"url": "https://hooks.example.com/x"}, 400},
		"invalid_event":   {"integration", map[string]any{"url": "https://hooks.example.com/x", "secret": "s", "events": []string{"callback.test"}}, 400},
		"invalid_timeout": {"integration", map[string]any{"url": "https://hooks.example.com/x", "secret": "s", "timeoutMs": 999}, 400},
		"unknown_field":   {"integration", map[string]any{"url": "https://hooks.example.com/x", "secret": "s", "x": true}, 400},
		"duplicate":       {"integration", map[string]any{"url": "https://hooks.example.com/cb", "secret": "s"}, 409},
		"unknown_agent":   {"integration", map[string]any{"url": "https://hooks.example.com/x", "secret": "s", "agentId": uuid.NewString()}, 404},
		"unknown_tenant":  {"missing", map[string]any{"url": "https://hooks.example.com/x", "secret": "s"}, 404},
	} {
		if status, raw := createCallbackEndpointHTTP(t, base, test.tenant, test.body); status != test.want {
			t.Fatalf("%s status=%d want=%d raw=%s", name, status, test.want, raw)
		}
	}
	// Auth and redaction on list/get/tenant GET.
	if status, _ := policyJSONRequest(t, http.MethodGet, base+"/admin/v1/tenants/integration/callback-endpoints", testAPIToken, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("tenant token admin list status=%d", status)
	}
	if status, _ := policyJSONRequest(t, http.MethodGet, base+"/v1/callback-endpoints", adminToken, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("admin token tenant list status=%d", status)
	}
	for _, path := range []string{
		"/admin/v1/tenants/integration/callback-endpoints",
		"/admin/v1/tenants/integration/callback-endpoints/" + globalID.String(),
	} {
		status, raw := rawGet(t, base, path, adminToken)
		if status != http.StatusOK || strings.Contains(string(raw), secret) || strings.Contains(string(raw), `"secret"`) {
			t.Fatalf("GET %s status=%d raw=%s", path, status, raw)
		}
	}
	status, raw = rawGet(t, base, "/v1/callback-endpoints", testAPIToken)
	if status != http.StatusOK || strings.Contains(string(raw), secret) || !strings.Contains(string(raw), "hooks.example.com/cb") {
		t.Fatalf("tenant list status=%d raw=%s", status, raw)
	}
	status, raw = rawGet(t, base, "/v1/callback-endpoints", otherKey.Key)
	if status != http.StatusOK || strings.Contains(string(raw), "hooks.example.com") {
		t.Fatalf("other tenant list leaked endpoints status=%d raw=%s", status, raw)
	}
	if status, _ := rawGet(t, base, "/admin/v1/tenants/other-callback/callback-endpoints/"+globalID.String(), adminToken); status != http.StatusNotFound {
		t.Fatalf("cross-tenant get status=%d", status)
	}

	// Disabled endpoint cannot be referenced.
	status, raw = createCallbackEndpointHTTP(t, base, "integration", map[string]any{
		"url": "https://hooks.example.com/disabled", "secret": "s",
	})
	if status != http.StatusCreated {
		t.Fatalf("create disabled endpoint status=%d raw=%s", status, raw)
	}
	disabledID := callbackEndpointID(t, raw)
	if status, raw := policyJSONRequest(t, http.MethodPatch,
		base+"/admin/v1/tenants/integration/callback-endpoints/"+disabledID.String(), adminToken,
		map[string]any{"enabled": false}, nil); status != http.StatusOK {
		t.Fatalf("disable endpoint status=%d raw=%s", status, raw)
	}

	// Submit with callbackUrl: exact enabled global/agent-scoped match only.
	agentSubmitPath := "/v1/agents/" + agent.Agent.ID.String() + "/requests"
	submit := func(token, path string, body map[string]any) (int, map[string]any) {
		t.Helper()
		status, raw := policyJSONRequest(t, http.MethodPost, base+path, token, body, nil)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		return status, decoded
	}
	status, decoded := submit(testAPIToken, agentSubmitPath, map[string]any{
		"requestId": "cb-1", "prompt": "hello", "callbackUrl": "https://hooks.example.com/cb",
	})
	if status != http.StatusAccepted || decoded["created"] != true {
		t.Fatalf("submit callbackUrl status=%d body=%v", status, decoded)
	}
	requestObject := decoded["request"].(map[string]any)
	if requestObject["callbackUrl"] != "https://hooks.example.com/cb" {
		t.Fatalf("submit echo = %v", requestObject)
	}
	requestID, err := uuid.Parse(requestObject["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	var storedEndpoint uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&storedEndpoint); err != nil {
		t.Fatal(err)
	}
	if storedEndpoint != globalID {
		t.Fatalf("stored callback endpoint = %s, want %s", storedEndpoint, globalID)
	}
	for name, test := range map[string]struct {
		agent uuid.UUID
		url   string
	}{
		"unregistered": {uuid.Nil, "https://hooks.example.com/missing"},
		"emptystring":  {uuid.Nil, ""},
		"disabled":     {uuid.Nil, "https://hooks.example.com/disabled"},
		"wrong_agent":  {otherAgent.Agent.ID, "https://hooks.example.com/agent"},
	} {
		if test.agent == uuid.Nil {
			test.agent = agent.Agent.ID
		}
		status, decoded := submit(testAPIToken, "/v1/agents/"+test.agent.String()+"/requests", map[string]any{
			"requestId": "bad-" + name, "prompt": "hello", "callbackUrl": test.url,
		})
		if status != http.StatusBadRequest || decoded["error"] != "callback endpoint not registered" {
			t.Fatalf("%s status=%d body=%v", name, status, decoded)
		}
	}
	// Tenant-global endpoint is usable by another agent in the same tenant.
	status, decoded = submit(testAPIToken, "/v1/agents/"+otherAgent.Agent.ID.String()+"/requests", map[string]any{
		"requestId": "global-other-agent", "prompt": "hello", "callbackUrl": "https://hooks.example.com/cb",
	})
	if status != http.StatusAccepted || decoded["request"].(map[string]any)["callbackUrl"] != "https://hooks.example.com/cb" {
		t.Fatalf("global endpoint other agent status=%d body=%v", status, decoded)
	}
	if status, decoded := submit(otherKey.Key, "/v1/agents/"+otherTenantAgent.Agent.ID.String()+"/requests", map[string]any{
		"requestId": "cross-tenant", "prompt": "hello", "callbackUrl": "https://hooks.example.com/cb",
	}); status != http.StatusBadRequest || decoded["error"] != "callback endpoint not registered" {
		t.Fatalf("cross-tenant submit status=%d body=%v", status, decoded)
	}
	status, decoded = submit(testAPIToken, "/v1/agents/"+agent.Agent.ID.String()+"/requests", map[string]any{
		"requestId": "agent-scoped", "prompt": "hello", "callbackUrl": "https://hooks.example.com/agent",
	})
	if status != http.StatusAccepted || decoded["request"].(map[string]any)["callbackUrl"] != "https://hooks.example.com/agent" {
		t.Fatalf("agent-scoped submit status=%d body=%v", status, decoded)
	}

	// Idempotent replay ignores later callbackUrl; echo stays first admission.
	status, decoded = submit(testAPIToken, agentSubmitPath, map[string]any{
		"requestId": "cb-1", "prompt": "hello", "callbackUrl": "https://hooks.example.com/missing",
	})
	if status != http.StatusAccepted || decoded["created"] != false ||
		decoded["request"].(map[string]any)["callbackUrl"] != "https://hooks.example.com/cb" {
		t.Fatalf("replay status=%d body=%v", status, decoded)
	}
	if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&storedEndpoint); err != nil || storedEndpoint != globalID {
		t.Fatalf("replay changed callback endpoint = %s err=%v", storedEndpoint, err)
	}

	// Detail, list, and SSE request frames echo callbackUrl.
	status, raw = rawGet(t, base, "/v1/requests/"+requestID.String(), testAPIToken)
	if status != http.StatusOK || !strings.Contains(string(raw), `"callbackUrl":"https://hooks.example.com/cb"`) {
		t.Fatalf("detail echo status=%d raw=%s", status, raw)
	}
	status, raw = rawGet(t, base, "/v1/agents/"+agent.Agent.ID.String()+"/requests?limit=100", testAPIToken)
	if status != http.StatusOK || !strings.Contains(string(raw), `"callbackUrl":"https://hooks.example.com/cb"`) {
		t.Fatalf("list echo status=%d raw=%s", status, raw)
	}
	sseCtx, cancelSSE := context.WithTimeout(ctx, 5*time.Second)
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, base+"/v1/requests/"+requestID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseReq.Header.Set("Authorization", "Bearer "+testAPIToken)
	sseRes, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(sseRes.Body)
	sseFound := false
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), `"callbackUrl":"https://hooks.example.com/cb"`) {
			sseFound = true
			break
		}
	}
	cancelSSE()
	_ = sseRes.Body.Close()
	if !sseFound {
		t.Fatal("SSE request frame missing callbackUrl")
	}

	// Outbox table: unique dedupe key and endpoint deletion keeps history.
	var deliveryID uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.callback_deliveries
		(tenant_id, endpoint_id, request_id, event, dedupe_key, payload)
		VALUES ('integration', $1, $2, 'request.completed', 'dedupe-1', '{"ok":true}')
		RETURNING id`, globalID, requestID).Scan(&deliveryID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.callback_deliveries
		(tenant_id, endpoint_id, request_id, event, dedupe_key, payload)
		VALUES ('integration', $1, $2, 'request.completed', 'dedupe-1', '{"ok":true}')`,
		globalID, requestID); err == nil {
		t.Fatal("duplicate callback_deliveries dedupe_key accepted")
	}

	// Delete endpoint clears request reference and delivery endpoint_id.
	if status, _ := policyJSONRequest(t, http.MethodDelete,
		base+"/admin/v1/tenants/integration/callback-endpoints/"+globalID.String(), adminToken, nil, nil); status != http.StatusNoContent {
		t.Fatalf("delete endpoint status=%d", status)
	}
	var endpointRef pgtypeUUID
	if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&endpointRef); err != nil {
		t.Fatal(err)
	}
	if endpointRef.Valid {
		t.Fatalf("request callback_endpoint_id not cleared: %s", endpointRef.UUID)
	}
	var deliveryEndpoint pgtypeUUID
	if err := conn.QueryRow(ctx, `SELECT endpoint_id FROM vela.callback_deliveries WHERE id=$1`, deliveryID).Scan(&deliveryEndpoint); err != nil {
		t.Fatal(err)
	}
	if deliveryEndpoint.Valid {
		t.Fatalf("delivery endpoint_id not cleared: %s", deliveryEndpoint.UUID)
	}
	status, raw = rawGet(t, base, "/v1/requests/"+requestID.String(), testAPIToken)
	if status != http.StatusOK || strings.Contains(string(raw), `"callbackUrl"`) {
		t.Fatalf("detail after endpoint delete status=%d raw=%s", status, raw)
	}

	// Child/subagent requests never inherit callbackUrl.
	status, decoded = submit(testAPIToken, agentSubmitPath, map[string]any{
		"requestId": "cb-parent", "prompt": "parent", "callbackUrl": "https://hooks.example.com/agent",
	})
	if status != http.StatusAccepted {
		t.Fatalf("parent submit status=%d body=%v", status, decoded)
	}
	parentID, _ := uuid.Parse(decoded["request"].(map[string]any)["id"].(string))
	parent, err := db.GetRequest(ctx, "integration", parentID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET status='admitted', actor_submission_id=77 WHERE id=$1`, parentID); err != nil {
		t.Fatal(err)
	}
	parent, err = db.GetRequest(ctx, "integration", parentID)
	if err != nil {
		t.Fatal(err)
	}
	parentWait := insertSubmissionWait(t, ctx, conn, parent, "sub-1", "subagent_call",
		`{"id":"sub-1","kind":"subagent_call","name":"call_agent"}`, time.Now().Add(time.Hour))
	childID := insertSubagentChild(t, ctx, conn, parent, "cb-child", parentWait, "queued", 0, false)
	status, raw = rawGet(t, base, "/v1/requests/"+childID.String(), testAPIToken)
	if status != http.StatusOK || strings.Contains(string(raw), `"callbackUrl"`) {
		t.Fatalf("child inherited callbackUrl status=%d raw=%s", status, raw)
	}
	var childEndpoint pgtypeUUID
	if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests WHERE id=$1`, childID).Scan(&childEndpoint); err != nil {
		t.Fatal(err)
	}
	if childEndpoint.Valid {
		t.Fatalf("child callback_endpoint_id = %s, want null", childEndpoint.UUID)
	}
	if strings.Contains(logBuffer.String(), secret) || strings.Contains(logBuffer.String(), "agent-secret") {
		t.Fatalf("audit log leaked secret: %s", logBuffer.String())
	}
	_ = agentEndpointID
	_ = otherKey
}

type pgtypeUUID struct {
	UUID  uuid.UUID
	Valid bool
}

func (p *pgtypeUUID) Scan(src any) error {
	switch value := src.(type) {
	case nil:
		p.Valid = false
		return nil
	case string:
		parsed, err := uuid.Parse(value)
		if err != nil {
			return err
		}
		p.UUID, p.Valid = parsed, true
		return nil
	case []byte:
		parsed, err := uuid.Parse(string(value))
		if err != nil {
			return err
		}
		p.UUID, p.Valid = parsed, true
		return nil
	case uuid.UUID:
		p.UUID, p.Valid = value, true
		return nil
	default:
		return pgx.ErrNoRows
	}
}

func TestCallbackEndpointDeleteDuringSubmitDoesNotSurface503(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	stub := newPolicyHookStub(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	server := newCallbackIntegrationServer(t, db, logger, stub.server.Client(), ring, nil)
	base := server.URL
	agent := register(t, base, "integration", "callback-race-agent")
	const endpointURL = "https://hooks.example.com/race"
	status, raw := createCallbackEndpointHTTP(t, base, "integration", map[string]any{
		"url": endpointURL, "secret": "race-secret",
	})
	if status != http.StatusCreated {
		t.Fatalf("create race endpoint status=%d raw=%s", status, raw)
	}
	endpointID := callbackEndpointID(t, raw)

	// Hold the binding row so the submit transaction blocks inside InsertRequest
	// after it has resolved (and, under the fix, key-share locked) the endpoint.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var bindingID uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT id FROM vela.actor_bindings
		WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id IS NULL FOR UPDATE`,
		"integration", agent.Agent.ID).Scan(&bindingID); err != nil {
		t.Fatal(err)
	}
	var testPID int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&testPID); err != nil {
		t.Fatal(err)
	}
	submitBody, err := json.Marshal(map[string]any{
		"requestId": "race-submit", "prompt": "hello", "callbackUrl": endpointURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	type raceResult struct {
		status int
		err    error
	}
	submitCh := make(chan raceResult, 1)
	go func() {
		status, err := callbackRaceRequest(ctx, http.MethodPost,
			base+"/v1/agents/"+agent.Agent.ID.String()+"/requests", testAPIToken, submitBody)
		submitCh <- raceResult{status: status, err: err}
	}()

	// Wait until submit is blocked on request insert by this transaction's
	// binding lock; by then it has already resolved the callback endpoint.
	waitingForSubmit := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case res := <-submitCh:
			t.Fatalf("submit finished early status=%d err=%v", res.status, res.err)
		default:
		}
		var waiting int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE application_name = 'vela-control-plane'
			  AND wait_event_type = 'Lock'
			  AND $1 = ANY(pg_blocking_pids(pid))`, testPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			waitingForSubmit = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !waitingForSubmit {
		t.Fatal("submit did not block on request insert")
	}

	deleteCh := make(chan raceResult, 1)
	go func() {
		status, err := callbackRaceRequest(ctx, http.MethodDelete,
			base+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String(),
			adminToken, nil)
		deleteCh <- raceResult{status: status, err: err}
	}()

	// Give the delete a chance to run while submit is still blocked. With the
	// FOR KEY SHARE lock it waits; without it the delete commits first and the
	// request insert races the FK.
	var deleteResult raceResult
	deleteDone := false
	deleteTimer := time.NewTimer(200 * time.Millisecond)
	select {
	case deleteResult = <-deleteCh:
		deleteDone = true
	case <-deleteTimer.C:
	}
	deleteTimer.Stop()

	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	submitResult := <-submitCh
	if !deleteDone {
		deleteResult = <-deleteCh
	}
	if submitResult.err != nil {
		t.Fatalf("submit request error: %v", submitResult.err)
	}
	if deleteResult.err != nil {
		t.Fatalf("delete request error: %v", deleteResult.err)
	}
	if submitResult.status != http.StatusAccepted && submitResult.status != http.StatusBadRequest {
		t.Fatalf("concurrent submit status=%d, want 202 or 400", submitResult.status)
	}
	if deleteResult.status != http.StatusNoContent {
		t.Fatalf("concurrent delete status=%d, want 204", deleteResult.status)
	}
	if submitResult.status == http.StatusAccepted {
		var endpointRef pgtypeUUID
		if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests
			WHERE tenant_id = $1 AND request_id = $2`, "integration", "race-submit").Scan(&endpointRef); err != nil {
			t.Fatal(err)
		}
		if endpointRef.Valid {
			t.Fatalf("request callback_endpoint_id = %s after endpoint delete, want null", endpointRef.UUID)
		}
	}
}

func TestCallbackEndpointTestSigningAndEgress(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	server := newCallbackIntegrationServer(t, db, logger, stub.server.Client(), ring, nil)
	const secret = "CALLBACK_TEST_SIGNING_SECRET"
	status, raw := createCallbackEndpointHTTP(t, server.URL, "integration", map[string]any{
		"url": stub.server.URL, "secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create endpoint status=%d raw=%s", status, raw)
	}
	endpointID := callbackEndpointID(t, raw)
	status, raw = policyJSONRequest(t, http.MethodPost,
		server.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) ||
		!strings.Contains(string(raw), `"statusCode":200`) {
		t.Fatalf("test endpoint status=%d raw=%s", status, raw)
	}
	if stub.callCount() != 1 {
		t.Fatalf("callback test calls=%d", stub.callCount())
	}
	headers, bodies := stub.recorded()
	if len(headers) != 1 {
		t.Fatalf("recorded headers=%v", headers)
	}
	h := headers[0]
	if h.Get(callback.EventHeader) != callback.EventTest ||
		h.Get(callback.DeliveryHeader) == "" ||
		h.Get(callback.EndpointIDHeader) != endpointID.String() ||
		h.Get(callback.TimestampHeader) == "" ||
		!callback.VerifySignature([]byte(secret), h.Get(callback.TimestampHeader), bodies[0], h.Get(callback.SignatureHeader)) {
		t.Fatalf("signed callback headers=%v body=%s", h, bodies[0])
	}
	var payload map[string]any
	if err := json.Unmarshal(bodies[0], &payload); err != nil || payload["event"] != callback.EventTest ||
		payload["id"] != h.Get(callback.DeliveryHeader) || payload["attempt"] != float64(1) {
		t.Fatalf("callback test payload=%s err=%v", bodies[0], err)
	}
	// callback.test is not persisted in the outbox.
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("callback.test persisted deliveries=%d err=%v", count, err)
	}
	if strings.Contains(string(raw), secret) || strings.Contains(logBuffer.String(), secret) {
		t.Fatalf("test leaked secret raw=%s logs=%s", raw, logBuffer.String())
	}

	// Unavailable key ring on existing endpoint -> safe secret_unavailable.
	noKey := newCallbackIntegrationServer(t, db, logger, stub.server.Client(), nil, nil)
	status, raw = policyJSONRequest(t, http.MethodPost,
		noKey.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"error":"secret_unavailable"`) {
		t.Fatalf("no-key test status=%d raw=%s", status, raw)
	}

	// Default guarded client blocks loopback without allowlist (SSRF guard).
	guarded := newCallbackIntegrationServer(t, db, logger, nil, ring, nil)
	status, raw = policyJSONRequest(t, http.MethodPost,
		guarded.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"error":"blocked"`) {
		t.Fatalf("guarded test status=%d raw=%s", status, raw)
	}

	// Updating secret rotates ciphertext and signs with the new secret.
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String(),
		adminToken, map[string]any{"secret": "ROTATED_CALLBACK_SECRET"}, nil)
	if status != http.StatusOK || strings.Contains(string(raw), "ROTATED_CALLBACK_SECRET") {
		t.Fatalf("rotate callback secret status=%d raw=%s", status, raw)
	}
	status, raw = policyJSONRequest(t, http.MethodPost,
		server.URL+"/admin/v1/tenants/integration/callback-endpoints/"+endpointID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("rotated callback test status=%d raw=%s", status, raw)
	}
	headers, bodies = stub.recorded()
	last := len(headers) - 1
	if last < 1 || !callback.VerifySignature([]byte("ROTATED_CALLBACK_SECRET"),
		headers[last].Get(callback.TimestampHeader), bodies[last], headers[last].Get(callback.SignatureHeader)) {
		t.Fatalf("rotated signature invalid headers=%v body=%s", headers[last], bodies[last])
	}
	var storedVersion int
	if err := conn.QueryRow(ctx, `SELECT secret_key_version FROM vela.callback_endpoints WHERE id=$1`, endpointID).Scan(&storedVersion); err != nil || storedVersion != 1 {
		t.Fatalf("stored key version=%d err=%v", storedVersion, err)
	}
}
