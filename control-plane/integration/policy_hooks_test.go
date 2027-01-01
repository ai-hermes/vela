//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type policyHookStub struct {
	mu       sync.Mutex
	server   *httptest.Server
	calls    int
	status   int
	rawBody  string
	decision string
	reason   string
	sleep    time.Duration
	headers  []http.Header
	bodies   [][]byte
}

func newPolicyHookStub(t *testing.T) *policyHookStub {
	t.Helper()
	stub := &policyHookStub{status: http.StatusOK, decision: "allow"}
	stub.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		stub.mu.Lock()
		stub.calls++
		stub.headers = append(stub.headers, r.Header.Clone())
		stub.bodies = append(stub.bodies, append([]byte(nil), body...))
		status, rawBody := stub.status, stub.rawBody
		decision, reason, sleep := stub.decision, stub.reason, stub.sleep
		stub.mu.Unlock()
		if sleep > 0 {
			time.Sleep(sleep)
		}
		w.Header().Set("Content-Type", "application/json")
		if rawBody != "" {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(rawBody))
			return
		}
		payload := map[string]any{"decision": decision}
		if reason != "" {
			payload["reason"] = reason
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(payload)
	}))
	t.Cleanup(stub.server.Close)
	return stub
}

func (s *policyHookStub) configure(status int, decision, reason, rawBody string, sleep time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.decision, s.reason, s.rawBody = status, decision, reason, rawBody
	s.sleep = sleep
}

func (s *policyHookStub) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *policyHookStub) recorded() ([]http.Header, [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]http.Header(nil), s.headers...), append([][]byte(nil), s.bodies...)
}

func testPolicyKeyRing(t *testing.T, currentFill, previousFill byte, version int) *policy.KeyRing {
	t.Helper()
	encode := func(fill byte) string {
		raw := make([]byte, 32)
		for i := range raw {
			raw[i] = fill
		}
		return base64.StdEncoding.EncodeToString(raw)
	}
	previous := ""
	if previousFill != 0 {
		previous = encode(previousFill)
	}
	ring, err := policy.ParseKeyRing(encode(currentFill), previous, version)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

func newPolicyInputTestServer(t *testing.T, db *store.Store, runtime actor.Runtime, logger *slog.Logger,
	client *http.Client, ring *policy.KeyRing, allowlist []string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Resolver: fixedResolver{runtime},
		Logger: logger, EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		SessionTTL: time.Hour, PolicyKeyRing: ring, PolicyHTTPClient: client, PolicyAllowlist: allowlist,
		AuditEventsEnabled: true,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func policyJSONRequest(t *testing.T, method, url, token string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	switch value := body.(type) {
	case nil:
	case string:
		reader = strings.NewReader(value)
	case []byte:
		reader = bytes.NewReader(value)
	default:
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, raw
}

func callbackSignatureHeaders(secret, actionID string, body []byte, timestamp time.Time) map[string]string {
	ts := strconv.FormatInt(timestamp.UTC().Unix(), 10)
	return map[string]string{
		policy.CallbackTimestampHeader: ts,
		policy.CallbackSignatureHeader: policy.SignCallback([]byte(secret), ts, actionID, body),
	}
}

func signedCallbackHTTP(t *testing.T, baseURL, actionID, secret string, body any) (int, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return policyJSONRequest(t, http.MethodPost, baseURL+"/v1/policy-decisions/"+actionID,
		"", raw, callbackSignatureHeaders(secret, actionID, raw, time.Now()))
}

func createPolicyHookHTTP(t *testing.T, baseURL string, body map[string]any) (int, []byte) {
	t.Helper()
	return policyJSONRequest(t, http.MethodPost, baseURL+"/admin/v1/tenants/integration/policy-hooks", adminToken, body, nil)
}

func newPolicyDeliverer(db *store.Store, runtime actor.Runtime, logger *slog.Logger) *worker.WaitDeliverer {
	return &worker.WaitDeliverer{
		Store: db, Handlers: worker.NewResolutionHandlers(db, fixedResolver{runtime}, nil, logger),
		Logger: logger, MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
}

func policyDecisionWait(t *testing.T, ctx context.Context, conn *pgx.Conn, actionID string) waitRow {
	t.Helper()
	var row waitRow
	if err := conn.QueryRow(ctx, `SELECT id, state, resolution_kind, resolution_source, resolution, display,
		cleared_at, deadline_at, resolution_key, resolution_hash, resolved_by
		FROM vela.request_waits WHERE subject_type='policy_decision' AND subject_ref=$1`, actionID).Scan(
		&row.ID, &row.State, &row.ResolutionKind, &row.ResolutionSource, &row.Resolution,
		&row.Display, &row.ClearedAt, &row.DeadlineAt, &row.ResolutionKey, &row.ResolutionHash, &row.ResolvedBy); err != nil {
		t.Fatalf("load policy decision wait %s: %v", actionID, err)
	}
	return row
}

func policyWaitCount(t *testing.T, ctx context.Context, conn *pgx.Conn, actionID string) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits
		WHERE subject_type='policy_decision' AND subject_ref=$1`, actionID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func receiptCountForRequestKey(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID, key string) int {
	t.Helper()
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key=$2`, requestID, key).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func receiptRejection(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID, key string) (pgtype.Text, pgtype.Int4) {
	t.Helper()
	var lastError pgtype.Text
	var status pgtype.Int4
	if err := conn.QueryRow(ctx, `SELECT last_error, rejection_status FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key=$2`, requestID, key).Scan(&lastError, &status); err != nil {
		t.Fatal(err)
	}
	return lastError, status
}

func requestCancelState(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID) (string, pgtype.Timestamptz) {
	t.Helper()
	var status string
	var cancelled pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT status, cancel_requested_at FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&status, &cancelled); err != nil {
		t.Fatal(err)
	}
	return status, cancelled
}

func TestPolicyHookAdminCRUDValidationSecretRedactionRotationAndEgress(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, &inputTestRuntime{}, logger, stub.server.Client(), ring, nil)

	const secret = "POLICY_HOOK_SUPER_SECRET"
	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "events": []string{"request.input"}, "timeoutMs": 1500,
		"secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create hook status=%d raw=%s", status, raw)
	}
	if strings.Contains(string(raw), secret) || strings.Contains(string(raw), `"secret"`) {
		t.Fatalf("create response leaked secret: %s", raw)
	}
	var created struct {
		Hook struct {
			ID        uuid.UUID  `json:"id"`
			TenantID  string     `json:"tenantId"`
			AgentID   *uuid.UUID `json:"agentId"`
			URL       string     `json:"url"`
			Enabled   bool       `json:"enabled"`
			Events    []string   `json:"events"`
			TimeoutMS int        `json:"timeoutMs"`
			HasSecret bool       `json:"hasSecret"`
		} `json:"hook"`
	}
	decodeBody(t, raw, &created)
	if created.Hook.ID == uuid.Nil || created.Hook.AgentID != nil || !created.Hook.Enabled ||
		created.Hook.TimeoutMS != 1500 || !created.Hook.HasSecret ||
		len(created.Hook.Events) != 1 || created.Hook.Events[0] != "request.input" {
		t.Fatalf("created hook = %+v", created.Hook)
	}
	var ciphertext []byte
	var keyVersion int
	if err := conn.QueryRow(ctx, `SELECT secret_ciphertext, secret_key_version FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).
		Scan(&ciphertext, &keyVersion); err != nil {
		t.Fatal(err)
	}
	if len(ciphertext) == 0 || strings.Contains(string(ciphertext), secret) || keyVersion != 1 {
		t.Fatalf("secret stored insecurely: len=%d version=%d", len(ciphertext), keyVersion)
	}
	plain, err := ring.Decrypt(ciphertext, keyVersion)
	if err != nil || string(plain) != secret {
		t.Fatalf("decrypt stored secret = %q err=%v", plain, err)
	}
	// GET/list redact secrets and removed fields.
	for _, path := range []string{
		"/admin/v1/tenants/integration/policy-hooks",
		"/admin/v1/tenants/integration/policy-hooks/" + created.Hook.ID.String(),
	} {
		status, raw := rawGet(t, server.URL, path, adminToken)
		if status != http.StatusOK || strings.Contains(string(raw), secret) || strings.Contains(string(raw), `"secret"`) {
			t.Fatalf("GET %s status=%d raw=%s", path, status, raw)
		}
	}
	// Create validation: https/secret required, removed fields rejected.
	for name, body := range map[string]map[string]any{
		"http_url":          {"url": "http://hooks.example.com/p", "secret": "s"},
		"missing_secret":    {"url": stub.server.URL},
		"empty_secret":      {"url": stub.server.URL, "secret": ""},
		"null_secret":       {"url": stub.server.URL, "secret": nil},
		"invalid_events":    {"url": stub.server.URL, "secret": "s", "events": []string{"other"}},
		"invalid_timeout":   {"url": stub.server.URL, "secret": "s", "timeoutMs": 50},
		"unknown_field":     {"url": stub.server.URL, "secret": "s", "unknownField": true},
		"too_long_secret":   {"url": stub.server.URL, "secret": strings.Repeat("s", 513)},
		"duplicate_default": {"url": stub.server.URL, "secret": "s"},
	} {
		want := http.StatusBadRequest
		if name == "duplicate_default" {
			want = http.StatusConflict
		}
		if status, raw := createPolicyHookHTTP(t, server.URL, body); status != want {
			t.Fatalf("%s status=%d want=%d raw=%s", name, status, want, raw)
		}
	}
	if status, _ := createPolicyHookHTTP(t, server.URL, map[string]any{"url": stub.server.URL, "secret": "s", "agentId": uuid.NewString()}); status != http.StatusNotFound {
		t.Fatalf("unknown agent status=%d", status)
	}
	if status, _ := policyJSONRequest(t, http.MethodGet, server.URL+"/admin/v1/tenants/integration/policy-hooks", testAPIToken, nil, nil); status != http.StatusUnauthorized {
		t.Fatalf("tenant token on admin hooks status=%d", status)
	}
	// PATCH: omit secret preserves; null/empty cannot clear; string rotates.
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"timeoutMs": 1200}, nil)
	if status != http.StatusOK || strings.Contains(string(raw), secret) {
		t.Fatalf("patch preserve secret status=%d raw=%s", status, raw)
	}
	var preserved []byte
	if err := conn.QueryRow(ctx, `SELECT secret_ciphertext FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).Scan(&preserved); err != nil || !bytes.Equal(preserved, ciphertext) {
		t.Fatalf("patch without secret changed ciphertext err=%v", err)
	}
	for _, clear := range []map[string]any{{"secret": nil}, {"secret": ""}} {
		if status, raw := policyJSONRequest(t, http.MethodPatch,
			server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
			adminToken, clear, nil); status != http.StatusBadRequest {
			t.Fatalf("clear secret status=%d raw=%s", status, raw)
		}
	}

	// Test endpoint calls the hook with signed policy.test and safe fields.
	status, raw = policyJSONRequest(t, http.MethodPost,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) || !strings.Contains(string(raw), `"decision":"allow"`) {
		t.Fatalf("test hook status=%d raw=%s", status, raw)
	}
	if stub.callCount() != 1 {
		t.Fatalf("test hook calls=%d", stub.callCount())
	}
	headers, bodies := stub.recorded()
	if len(headers) != 1 || headers[0].Get(policy.TimestampHeader) == "" ||
		!policy.VerifySignature([]byte(secret), headers[0].Get(policy.TimestampHeader), bodies[0], headers[0].Get(policy.SignatureHeader)) {
		t.Fatalf("test hook signature headers=%v body=%s", headers, bodies[0])
	}

	// Rotation: server with current v2 + previous v1 decrypts the old secret.
	rotatedRing := testPolicyKeyRing(t, 2, 1, 2)
	rotatedServer := newPolicyInputTestServer(t, db, &inputTestRuntime{}, logger, stub.server.Client(), rotatedRing, nil)
	status, raw = policyJSONRequest(t, http.MethodPost,
		rotatedServer.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) || !strings.Contains(string(raw), `"decision":"allow"`) {
		t.Fatalf("rotated test hook status=%d raw=%s", status, raw)
	}
	// Replacing secret via PATCH writes with the current key version (2).
	status, raw = policyJSONRequest(t, http.MethodPatch,
		rotatedServer.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"secret": "ROTATED_SECRET"}, nil)
	if status != http.StatusOK {
		t.Fatalf("rotate secret patch status=%d raw=%s", status, raw)
	}
	var rotatedCipher []byte
	var rotatedVersion int
	if err := conn.QueryRow(ctx, `SELECT secret_ciphertext, secret_key_version FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).
		Scan(&rotatedCipher, &rotatedVersion); err != nil {
		t.Fatal(err)
	}
	if rotatedVersion != 2 || strings.Contains(string(rotatedCipher), "ROTATED_SECRET") {
		t.Fatalf("rotated secret version=%d", rotatedVersion)
	}
	if plain, err := rotatedRing.Decrypt(rotatedCipher, rotatedVersion); err != nil || string(plain) != "ROTATED_SECRET" {
		t.Fatalf("decrypt rotated secret = %q err=%v", plain, err)
	}
	status, raw = policyJSONRequest(t, http.MethodPost,
		rotatedServer.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("rotated secret test hook status=%d raw=%s", status, raw)
	}
	headers, bodies = stub.recorded()
	last := len(headers) - 1
	if last < 0 || !policy.VerifySignature([]byte("ROTATED_SECRET"), headers[last].Get(policy.TimestampHeader), bodies[last], headers[last].Get(policy.SignatureHeader)) {
		t.Fatalf("rotated test hook signature invalid headers=%v body=%s", headers, bodies[last])
	}

	// Agent-specific hook overrides tenant default; disabled falls back.
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	status, raw = createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "agentId": agentID.String(), "secret": "AGENT_SECRET",
	})
	if status != http.StatusCreated {
		t.Fatalf("create agent hook status=%d raw=%s", status, raw)
	}
	var agentHook struct {
		Hook struct {
			ID      uuid.UUID  `json:"id"`
			AgentID *uuid.UUID `json:"agentId"`
		} `json:"hook"`
	}
	decodeBody(t, raw, &agentHook)
	if agentHook.Hook.AgentID == nil || *agentHook.Hook.AgentID != agentID {
		t.Fatalf("agent hook = %+v", agentHook.Hook)
	}
	resolved, err := db.ResolvePolicyHook(ctx, "integration", agentID, "request.input")
	if err != nil || resolved.ID != agentHook.Hook.ID {
		t.Fatalf("resolved agent hook = %+v err=%v", resolved, err)
	}
	resolved, err = db.ResolvePolicyHook(ctx, "integration", uuid.New(), "request.input")
	if err != nil || resolved.ID != created.Hook.ID {
		t.Fatalf("resolved default hook = %+v err=%v", resolved, err)
	}
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+agentHook.Hook.ID.String(),
		adminToken, map[string]any{"enabled": false}, nil)
	if status != http.StatusOK {
		t.Fatalf("disable agent hook status=%d raw=%s", status, raw)
	}
	resolved, err = db.ResolvePolicyHook(ctx, "integration", agentID, "request.input")
	if err != nil || resolved.ID != created.Hook.ID {
		t.Fatalf("disabled agent hook did not fall back: %+v err=%v", resolved, err)
	}
	// Default guarded client (no custom override) rejects loopback without allowlist.
	guardedServer := newPolicyInputTestServer(t, db, &inputTestRuntime{}, logger, nil, rotatedRing, nil)
	status, raw = policyJSONRequest(t, http.MethodPost,
		guardedServer.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":false`) || !strings.Contains(string(raw), `"error":"blocked"`) ||
		strings.Contains(string(raw), "127.0.0.1") {
		t.Fatalf("blocked test hook status=%d raw=%s", status, raw)
	}
	// A missing/invalid encryption key ring is reported safely, never leaking.
	noKeyServer := newPolicyInputTestServer(t, db, &inputTestRuntime{}, logger, stub.server.Client(), nil, nil)
	status, raw = policyJSONRequest(t, http.MethodPost,
		noKeyServer.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String()+"/test",
		adminToken, nil, nil)
	if status != http.StatusOK || !strings.Contains(string(raw), `"ok":false`) || !strings.Contains(string(raw), `"error":"secret_unavailable"`) {
		t.Fatalf("missing key test hook status=%d raw=%s", status, raw)
	}
	// Creating a hook without an encryption key fails cleanly (503), never 500.
	status, raw = policyJSONRequest(t, http.MethodPost,
		noKeyServer.URL+"/admin/v1/tenants/integration/policy-hooks", adminToken,
		map[string]any{"url": stub.server.URL, "secret": "new-secret"}, nil)
	if status != http.StatusServiceUnavailable || !strings.Contains(string(raw), "secret encryption unavailable") {
		t.Fatalf("missing key create hook status=%d raw=%s", status, raw)
	}
	// Delete agent hook then check 404 and tenant isolation.
	status, _ = policyJSONRequest(t, http.MethodDelete,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+agentHook.Hook.ID.String(), adminToken, nil, nil)
	if status != http.StatusNoContent {
		t.Fatalf("delete agent hook status=%d", status)
	}
	if status, _ := rawGet(t, server.URL, "/admin/v1/tenants/integration/policy-hooks/"+agentHook.Hook.ID.String(), adminToken); status != http.StatusNotFound {
		t.Fatalf("deleted hook GET status=%d", status)
	}
	if strings.Contains(logBuffer.String(), secret) || strings.Contains(logBuffer.String(), "ROTATED_SECRET") {
		t.Fatalf("audit/operator logs leaked hook secret: %s", logBuffer.String())
	}
	if err := db.CreateTenant(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	status, raw = rawGet(t, server.URL, "/admin/v1/tenants/other/policy-hooks", adminToken)
	if status != http.StatusOK || !strings.Contains(string(raw), `"hooks":[]`) {
		t.Fatalf("other tenant hooks status=%d raw=%s", status, raw)
	}
	if _, err := db.ResolvePolicyHook(ctx, "other", agentID, "request.input"); err == nil {
		t.Fatal("other tenant resolved a policy hook")
	}
}

func TestPolicyHookToolCallSubscriptionAndToolFilter(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, &inputTestRuntime{}, logger, stub.server.Client(), ring, nil)

	const secret = "TOOL_CALL_SECRET"
	var created struct {
		Hook struct {
			ID         uuid.UUID `json:"id"`
			Events     []string  `json:"events"`
			Enabled    bool      `json:"enabled"`
			ToolFilter []string  `json:"toolFilter"`
		} `json:"hook"`
	}
	var patched struct {
		Hook struct {
			ToolFilter []string `json:"toolFilter"`
		} `json:"hook"`
	}

	// Create a hook subscribing to tool.call with a selector filter (D12 A).
	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "events": []string{"tool.call", "request.input"},
		"toolFilter": []string{"write", "mcp:memory/*"}, "secret": secret, "enabled": false,
	})
	if status != http.StatusCreated {
		t.Fatalf("create tool.call hook status=%d raw=%s", status, raw)
	}
	decodeBody(t, raw, &created)
	if created.Hook.Enabled || !slices.Contains(created.Hook.Events, "tool.call") ||
		!slices.Equal(created.Hook.ToolFilter, []string{"write", "mcp:memory/*"}) {
		t.Fatalf("created hook = %+v", created.Hook)
	}
	var generation int64
	var storedFilter []string
	if err := conn.QueryRow(ctx, `SELECT generation, tool_filter FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).
		Scan(&generation, &storedFilter); err != nil {
		t.Fatal(err)
	}
	if generation != 1 || !slices.Equal(storedFilter, []string{"write", "mcp:memory/*"}) {
		t.Fatalf("stored generation=%d filter=%v", generation, storedFilter)
	}

	// An explicit empty filter is stored as an empty array and read back as []
	// (reads distinguish null default from [] matches-nothing).
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"toolFilter": []string{}}, nil)
	if status != http.StatusOK {
		t.Fatalf("patch empty filter status=%d raw=%s", status, raw)
	}
	decodeBody(t, raw, &patched)
	if patched.Hook.ToolFilter == nil || len(patched.Hook.ToolFilter) != 0 {
		t.Fatalf("empty filter lost (nil=%v): %+v", patched.Hook.ToolFilter == nil, patched.Hook)
	}
	var cardinality int
	if err := conn.QueryRow(ctx, `SELECT cardinality(tool_filter) FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).
		Scan(&cardinality); err != nil {
		t.Fatal(err)
	}
	if cardinality != 0 {
		t.Fatalf("stored empty filter cardinality=%d", cardinality)
	}

	// Explicit null clears the filter back to the match-all default.
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"toolFilter": nil}, nil)
	if status != http.StatusOK {
		t.Fatalf("patch null filter status=%d raw=%s", status, raw)
	}
	decodeBody(t, raw, &patched)
	if patched.Hook.ToolFilter != nil {
		t.Fatalf("null filter not cleared: %+v", patched.Hook)
	}
	var isNull bool
	if err := conn.QueryRow(ctx, `SELECT tool_filter IS NULL FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).
		Scan(&isNull); err != nil {
		t.Fatal(err)
	}
	if !isNull {
		t.Fatal("null filter not stored as NULL")
	}

	// Dropping the tool.call subscription clears the stored filter (D12 A);
	// generation bumps on every admin update (D13 A).
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"events": []string{"request.input"}}, nil)
	if status != http.StatusOK {
		t.Fatalf("patch drop tool.call status=%d raw=%s", status, raw)
	}
	decodeBody(t, raw, &patched)
	if patched.Hook.ToolFilter != nil {
		t.Fatalf("filter survived dropping tool.call: %+v", patched.Hook)
	}
	if err := conn.QueryRow(ctx, `SELECT generation FROM vela.policy_hooks WHERE id=$1`, created.Hook.ID).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	if generation != 4 {
		t.Fatalf("generation=%d, want 4 after three updates", generation)
	}

	// Invalid filters are rejected on create; a filter requires tool.call.
	tooMany := make([]string, 65)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("tool-%d", i)
	}
	for name, body := range map[string]map[string]any{
		"duplicate":          {"url": stub.server.URL, "secret": "s", "events": []string{"tool.call"}, "enabled": false, "toolFilter": []string{"write", "write"}},
		"blank":              {"url": stub.server.URL, "secret": "s", "events": []string{"tool.call"}, "enabled": false, "toolFilter": []string{""}},
		"malformed_mcp":      {"url": stub.server.URL, "secret": "s", "events": []string{"tool.call"}, "enabled": false, "toolFilter": []string{"mcp:memory/read/extra"}},
		"too_many":           {"url": stub.server.URL, "secret": "s", "events": []string{"tool.call"}, "enabled": false, "toolFilter": tooMany},
		"filter_without_sub": {"url": stub.server.URL, "secret": "s", "events": []string{"request.input"}, "toolFilter": []string{"write"}},
		"non_string_filter":  {"url": stub.server.URL, "secret": "s", "events": []string{"tool.call"}, "enabled": false, "toolFilter": []any{1}},
	} {
		if status, raw := createPolicyHookHTTP(t, server.URL, body); status != http.StatusBadRequest {
			t.Fatalf("%s status=%d want=400 raw=%s", name, status, raw)
		}
	}
	// PATCH cannot add a filter while dropping the tool.call subscription.
	status, raw = policyJSONRequest(t, http.MethodPatch,
		server.URL+"/admin/v1/tenants/integration/policy-hooks/"+created.Hook.ID.String(),
		adminToken, map[string]any{"events": []string{"request.input"}, "toolFilter": []string{"write"}}, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "toolFilter requires the tool.call event") {
		t.Fatalf("patch filter without subscription status=%d raw=%s", status, raw)
	}
}

func TestPolicyHookToolCallStaging(t *testing.T) {
	_, db, _ := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	server := newPolicyInputTestServer(
		t, db, &inputTestRuntime{}, nil, stub.server.Client(), testPolicyKeyRing(t, 1, 0, 1), nil,
	)
	const stagingError = "tool.call hooks must be disabled until policy delivery is available"
	for _, test := range []struct {
		name    string
		enabled any
	}{
		{name: "default enabled"},
		{name: "explicitly enabled", enabled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := map[string]any{
				"url": stub.server.URL, "secret": "staging-test",
				"events": []string{"tool.call", "request.input"}, "toolFilter": []string{},
			}
			if test.enabled != nil {
				body["enabled"] = test.enabled
			}
			status, raw := createPolicyHookHTTP(t, server.URL, body)
			if status != http.StatusBadRequest || !strings.Contains(string(raw), stagingError) {
				t.Fatalf("create enabled tool.call hook: status=%d raw=%s", status, raw)
			}
		})
	}

	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "secret": "staging-test",
	})
	if status != http.StatusCreated {
		t.Fatalf("create request.input hook: status=%d raw=%s", status, raw)
	}
	var created struct {
		Hook struct {
			ID      uuid.UUID `json:"id"`
			Enabled bool      `json:"enabled"`
		} `json:"hook"`
	}
	decodeBody(t, raw, &created)
	if !created.Hook.Enabled {
		t.Fatal("request.input hook is disabled by default")
	}
	hookURL := server.URL + "/admin/v1/tenants/integration/policy-hooks/" + created.Hook.ID.String()
	for _, test := range []struct {
		name string
		body map[string]any
		want int
	}{
		{"add tool.call to enabled hook", map[string]any{"events": []string{"tool.call"}}, http.StatusBadRequest},
		{"add tool.call and disable", map[string]any{"events": []string{"tool.call"}, "enabled": false}, http.StatusOK},
		{"enable staged hook", map[string]any{"enabled": true}, http.StatusBadRequest},
		{"keep staged hook disabled", map[string]any{"timeoutMs": 1000}, http.StatusOK},
		{"remove tool.call and enable", map[string]any{"events": []string{"request.input"}, "enabled": true}, http.StatusOK},
	} {
		status, raw := policyJSONRequest(t, http.MethodPatch, hookURL, adminToken, test.body, nil)
		if status != test.want || (test.want == http.StatusBadRequest && !strings.Contains(string(raw), stagingError)) {
			t.Fatalf("%s: patch status=%d want=%d raw=%s", test.name, status, test.want, raw)
		}
	}
}

func TestPolicyToolCallPinAtAdmission(t *testing.T) {
	ctx, db, _ := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	admit := func(requestID string) uuid.UUID {
		t.Helper()
		request, created, err := db.CreateRequest(ctx, "integration", agentID, requestID, "default", "hello")
		if err != nil || !created {
			t.Fatalf("create request %s: created=%t err=%v", requestID, created, err)
		}
		return request.ID
	}
	readPin := func(requestID uuid.UUID) *domain.ToolCallRequestPin {
		t.Helper()
		pin, err := db.GetRequestToolCallPin(ctx, requestID)
		if err != nil {
			t.Fatalf("read pin: %v", err)
		}
		return pin
	}

	if pin := readPin(admit("pin-no-hook")); pin != nil {
		t.Fatalf("no hook: unexpected pin %+v", pin)
	}
	ciphertext, version, err := testPolicyKeyRing(t, 1, 0, 1).Encrypt([]byte("pin-test"))
	if err != nil {
		t.Fatal(err)
	}
	hook, err := db.CreatePolicyHook(ctx, domain.PolicyHook{
		ID: uuid.New(), TenantID: "integration", URL: "https://policy.example.com",
		Events: []string{policy.ToolCallEvent}, ToolFilter: []string{"write", "mcp:memory/*"},
		TimeoutMS: 3000, SecretCiphertext: ciphertext, SecretKeyVersion: version,
	})
	if err != nil {
		t.Fatal(err)
	}
	if pin := readPin(admit("pin-disabled")); pin != nil {
		t.Fatalf("disabled hook: unexpected pin %+v", pin)
	}

	// Seed an enabled subscription at the store boundary while admin writes
	// require tool.call hooks to remain disabled.
	hook.Enabled = true
	hook, err = db.UpdatePolicyHook(ctx, hook)
	if err != nil {
		t.Fatal(err)
	}
	first := admit("pin-selectors")
	firstGeneration := hook.Generation
	if pin := readPin(first); pin == nil || pin.HookID != hook.ID ||
		pin.Generation != firstGeneration || pin.MatchAll ||
		!slices.Equal(pin.Selectors, []string{"mcp:memory/*", "write"}) {
		t.Fatalf("selector pin = %+v", pin)
	}

	hook.ToolFilter = nil
	hook, err = db.UpdatePolicyHook(ctx, hook)
	if err != nil {
		t.Fatal(err)
	}
	matchAll := admit("pin-match-all")
	if pin := readPin(matchAll); pin == nil || pin.HookID != hook.ID ||
		pin.Generation != firstGeneration+1 || !pin.MatchAll || len(pin.Selectors) != 0 {
		t.Fatalf("match-all pin = %+v", pin)
	}
	if err := db.DeletePolicyHook(ctx, hook.TenantID, hook.ID); err != nil {
		t.Fatalf("delete pinned hook: %v", err)
	}
	if pin := readPin(admit("pin-after-delete")); pin != nil {
		t.Fatalf("deleted hook: unexpected pin %+v", pin)
	}
	if pin := readPin(first); pin == nil || pin.HookID != hook.ID ||
		pin.Generation != firstGeneration || pin.MatchAll ||
		!slices.Equal(pin.Selectors, []string{"mcp:memory/*", "write"}) {
		t.Fatalf("first pin changed after hook update and deletion: %+v", pin)
	}
}

func TestToolRecoveryRejectsApproveArgumentsBeforeDelivery(t *testing.T) {
	for _, tc := range []struct {
		name      string
		withHook  bool
		arguments map[string]any
	}{
		{name: "without hook", arguments: map[string]any{}},
		{name: "with hook", withHook: true, arguments: map[string]any{"path": "override.txt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db, conn := setupNotifyTest(t)
			stub := newPolicyHookStub(t)
			stub.configure(http.StatusOK, "allow", "", "", 0)
			runtime := &inputTestRuntime{}
			runtime.setInputErr(actor.ErrInputUnavailable)
			server := newPolicyInputTestServer(t, db, runtime, nil, stub.server.Client(), testPolicyKeyRing(t, 1, 0, 1), nil)

			if tc.withHook {
				status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
					"url": stub.server.URL, "timeoutMs": 1000, "secret": "recovery-test-hook",
				})
				if status != http.StatusCreated {
					t.Fatalf("create hook status=%d raw=%s", status, raw)
				}
			}
			request, waitID := createWaitRequest(t, ctx, db, conn, "recovery-override", 466,
				"tr_call", "tool_recovery", `{"id":"tr_call","kind":"tool_recovery"}`)
			status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
				"idempotencyKey": "override", "target": "tr_call", "kind": "approve",
				"payload": map[string]any{"arguments": tc.arguments},
			}, nil)
			if status != http.StatusBadRequest || !strings.Contains(string(raw), "tool_recovery approval does not accept arguments") {
				t.Fatalf("recovery approval status=%d raw=%s", status, raw)
			}
			if state, _, _ := waitDBState(t, ctx, conn, waitID); state != "open" {
				t.Fatalf("recovery wait state=%s, want open", state)
			}
			var receipts int
			if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_input_receipts WHERE request_uuid=$1`, request.ID).
				Scan(&receipts); err != nil || receipts != 0 {
				t.Fatalf("input receipts=%d err=%v, want 0", receipts, err)
			}
			if hooks, inputs := stub.callCount(), len(runtime.calls()); hooks != 0 || inputs != 0 {
				t.Fatalf("rejected recovery approval reached hook or runtime: hooks=%d inputs=%d", hooks, inputs)
			}
		})
	}
}

func requirePolicyAudit(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID, want ...string) {
	t.Helper()
	rows, err := conn.Query(ctx, `SELECT event || ':' || result || ':' || (attrs->>'decision') || ':' || COALESCE(attrs->>'reason', '')
		FROM vela.audit_outbox WHERE tenant_id = 'integration' AND attrs->>'requestId' = $1
		AND attrs ? 'policyDecisionId' AND attrs ? 'occurredAt' ORDER BY 1`, requestID.String())
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	slices.Sort(want)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("policy audit = %v, want %v, err = %v", got, want, err)
	}
}

func TestPolicyInputAllowDenyFailurePermissionDeltaAndReplay(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	stub := newPolicyHookStub(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	runtime := &inputTestRuntime{}
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, runtime, logger, stub.server.Client(), ring, nil)

	const secret = "HOOK_SIGNING_SECRET"
	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "timeoutMs": 1000, "secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create hook status=%d raw=%s", status, raw)
	}

	allowBefore := testutil.ToFloat64(metrics.Default().PolicyEvaluations.WithLabelValues("allow"))
	request, waitID := createWaitRequest(t, ctx, db, conn, "policy-allow", 600, "pi_allow", "tool_approval",
		`{"id":"pi_allow","kind":"tool_approval","name":"bash","summary":"run bash","arguments":{"command":"SECRET_ARG"}}`)
	const inputSecret = "TOP_SECRET_INPUT_ARGUMENT"
	stub.configure(http.StatusOK, "allow", "INC-301", "", 0)
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "allow-key", "target": "pi_allow", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": inputSecret}},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("allow input status=%d raw=%s", status, raw)
	}
	response := decodeInputResponse(t, raw)
	if !response.Accepted || response.InputID != waitID || response.PolicyDecisionID != "" {
		t.Fatalf("allow response = %+v", response)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitID)
	if state != "accepted" || len(runtime.calls()) != 1 || runtime.calls()[0].Target != "pi_allow" {
		t.Fatalf("allow wait=%s calls=%+v", state, runtime.calls())
	}
	if stub.callCount() != 1 {
		t.Fatalf("hook calls=%d", stub.callCount())
	}
	headers, bodies := stub.recorded()
	if !policy.VerifySignature([]byte(secret), headers[0].Get(policy.TimestampHeader), bodies[0], headers[0].Get(policy.SignatureHeader)) {
		t.Fatalf("hook signature invalid headers=%v", headers[0])
	}
	if strings.Contains(string(bodies[0]), inputSecret) || strings.Contains(string(bodies[0]), "SECRET_ARG") {
		t.Fatalf("hook request leaked input payload/arguments: %s", bodies[0])
	}
	var sent struct {
		Kind            string                 `json:"kind"`
		Target          string                 `json:"target"`
		PermissionDelta policy.PermissionDelta `json:"permissionDelta"`
	}
	if err := json.Unmarshal(bodies[0], &sent); err != nil {
		t.Fatal(err)
	}
	if sent.PermissionDelta.Kind != "approve" || sent.PermissionDelta.Target != "pi_allow" ||
		sent.PermissionDelta.Pending == nil || sent.PermissionDelta.Pending.Kind != "tool_approval" ||
		sent.PermissionDelta.Pending.Name != "bash" || sent.PermissionDelta.Pending.Summary != "run bash" ||
		!sent.PermissionDelta.Overrides {
		t.Fatalf("request permissionDelta = %+v body=%s", sent.PermissionDelta, bodies[0])
	}
	if got := testutil.ToFloat64(metrics.Default().PolicyEvaluations.WithLabelValues("allow")); got <= allowBefore {
		t.Fatalf("allow metric did not increment: %v -> %v", allowBefore, got)
	}
	// Idempotent replay must not re-run policy hooks or runtime delivery.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "allow-key", "target": "pi_allow", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": inputSecret}},
	}, nil)
	if status != http.StatusAccepted || stub.callCount() != 1 || len(runtime.calls()) != 1 {
		t.Fatalf("replay status=%d hookCalls=%d runtimeCalls=%d raw=%s", status, stub.callCount(), len(runtime.calls()), raw)
	}

	// Synchronous deny: 403 + permanent rejected receipt; replay 403 no hook.
	denyReq, denyWait := createWaitRequest(t, ctx, db, conn, "policy-deny", 601, "pi_deny", "tool_approval",
		`{"id":"pi_deny","kind":"tool_approval","arguments":{"command":"SECRET_ARG"}}`)
	stub.configure(http.StatusOK, "deny", "role_required", "", 0)
	status, raw = doInputHTTP(t, server.URL, denyReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "deny-key", "target": "pi_deny", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusForbidden || !strings.Contains(string(raw), "input denied by policy") || !strings.Contains(string(raw), "role_required") {
		t.Fatalf("deny status=%d raw=%s", status, raw)
	}
	if state, _, _ := waitDBState(t, ctx, conn, denyWait); state != "open" {
		t.Fatalf("deny mutated wait state=%s", state)
	}
	if receiptCountForRequestKey(t, ctx, conn, denyReq.ID, "deny-key") != 1 {
		t.Fatal("deny did not write a rejected receipt")
	}
	if lastErr, rejStatus := receiptRejection(t, ctx, conn, denyReq.ID, "deny-key"); !rejStatus.Valid || rejStatus.Int32 != http.StatusForbidden ||
		!lastErr.Valid || !strings.Contains(lastErr.String, "role_required") {
		t.Fatalf("deny receipt error=%+v status=%+v", lastErr, rejStatus)
	}
	if len(runtime.calls()) != 1 {
		t.Fatalf("deny delivered to runtime: calls=%d", len(runtime.calls()))
	}
	status, raw = doInputHTTP(t, server.URL, denyReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "deny-key", "target": "pi_deny", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusForbidden || !strings.Contains(string(raw), "role_required") || stub.callCount() != 2 {
		t.Fatalf("deny replay status=%d hookCalls=%d raw=%s", status, stub.callCount(), raw)
	}
	requirePolicyAudit(t, ctx, conn, request.ID, "request.policy:success:allow:INC-301")
	requirePolicyAudit(t, ctx, conn, denyReq.ID, "request.policy:denied:deny:[REDACTED]")
	logs := logBuffer.String()
	if strings.Contains(logs, inputSecret) || strings.Contains(logs, "SECRET_ARG") || strings.Contains(logs, secret) {
		t.Fatalf("audit/operator logs leaked payload/arguments/secret: %s", logs)
	}
	if !strings.Contains(logs, `"audit_event":"request.policy"`) || !strings.Contains(logs, `"audit_result":"denied"`) {
		t.Fatalf("missing policy deny audit: %s", logs)
	}

	// Failure modes fail closed 503, write no receipt, and allow retry.
	failures := []struct {
		name   string
		status int
		raw    string
		sleep  time.Duration
	}{
		{"http_500", http.StatusInternalServerError, `{"decision":"allow"}`, 0},
		{"malformed", http.StatusOK, `{`, 0},
		{"unknown_decision", http.StatusOK, `{"decision":"maybe"}`, 0},
		{"response_delta", http.StatusOK, `{"decision":"allow","permissionDelta":{"allowedKinds":["approve"]}}`, 0},
		{"timeout", http.StatusOK, ``, 300 * time.Millisecond},
	}
	for i, failure := range failures {
		failureReq, failureWait := createWaitRequest(t, ctx, db, conn, fmt.Sprintf("policy-fail-%d", i),
			int64(610+i), fmt.Sprintf("pi_fail_%d", i), "tool_approval",
			fmt.Sprintf(`{"id":"pi_fail_%d","kind":"tool_approval"}`, i))
		timeoutMS := 1000
		if failure.name == "timeout" {
			timeoutMS = 100
		}
		status, raw := policyJSONRequest(t, http.MethodPatch,
			server.URL+"/admin/v1/tenants/integration/policy-hooks/"+mustDefaultHookID(t, server.URL),
			adminToken, map[string]any{"timeoutMs": timeoutMS}, nil)
		if status != http.StatusOK {
			t.Fatalf("patch timeout status=%d raw=%s", status, raw)
		}
		stub.configure(failure.status, "allow", "", failure.raw, failure.sleep)
		key := "fail-key-" + failure.name
		status, raw = doInputHTTP(t, server.URL, failureReq.ID, testAPIToken, map[string]any{
			"idempotencyKey": key, "target": fmt.Sprintf("pi_fail_%d", i),
			"kind": "approve", "payload": map[string]any{},
		}, nil)
		if status != http.StatusServiceUnavailable {
			t.Fatalf("%s status=%d raw=%s", failure.name, status, raw)
		}
		if state, _, _ := waitDBState(t, ctx, conn, failureWait); state != "open" {
			t.Fatalf("%s mutated wait state=%s", failure.name, state)
		}
		if receiptCountForRequestKey(t, ctx, conn, failureReq.ID, key) != 0 {
			t.Fatalf("%s wrote a receipt", failure.name)
		}
		if failure.name == "timeout" {
			requirePolicyAudit(t, ctx, conn, failureReq.ID, "request.policy:failure:deny:timeout")
		}
	}
	// Retrying a previously failed key works once the hook recovers.
	retryReq, retryWait := createWaitRequest(t, ctx, db, conn, "policy-retry-after-fail", 619, "pi_retry", "tool_approval",
		`{"id":"pi_retry","kind":"tool_approval"}`)
	stub.configure(http.StatusOK, "allow", "ok", "", 0)
	status, raw = doInputHTTP(t, server.URL, retryReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "retry-key", "target": "pi_retry", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("retry after failure status=%d raw=%s", status, raw)
	}
	if state, _, _ := waitDBState(t, ctx, conn, retryWait); state != "accepted" {
		t.Fatalf("retry wait state=%s", state)
	}

	// Guaranteed 404/409/400 inputs must not call the hook (validate first).
	hookCallsBefore := stub.callCount()
	status, _ = doInputHTTP(t, server.URL, retryReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "missing-target-key", "target": "pi_missing", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusNotFound {
		t.Fatalf("missing target status=%d", status)
	}
	status, _ = doInputHTTP(t, server.URL, retryReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "resolved-target-key", "target": "pi_retry", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusConflict {
		t.Fatalf("resolved target status=%d", status)
	}
	kindReq, _ := createWaitRequest(t, ctx, db, conn, "policy-kind-mismatch", 621, "pi_clarify", "clarification",
		`{"id":"pi_clarify","kind":"clarification"}`)
	status, _ = doInputHTTP(t, server.URL, kindReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "kind-mismatch-key", "target": "pi_clarify", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusBadRequest {
		t.Fatalf("kind mismatch status=%d", status)
	}
	if stub.callCount() != hookCallsBefore {
		t.Fatalf("hook called for guaranteed validation failures: before=%d after=%d", hookCallsBefore, stub.callCount())
	}
}

func mustDefaultHookID(t *testing.T, baseURL string) string {
	t.Helper()
	status, raw := rawGet(t, baseURL, "/admin/v1/tenants/integration/policy-hooks", adminToken)
	if status != http.StatusOK {
		t.Fatalf("list hooks status=%d raw=%s", status, raw)
	}
	var list struct {
		Hooks []struct {
			ID      uuid.UUID  `json:"id"`
			AgentID *uuid.UUID `json:"agentId"`
		} `json:"hooks"`
	}
	decodeBody(t, raw, &list)
	for _, hook := range list.Hooks {
		if hook.AgentID == nil {
			return hook.ID.String()
		}
	}
	t.Fatal("no default policy hook found")
	return ""
}

func requestWaitingAndPending(t *testing.T, baseURL string, requestID uuid.UUID) (bool, []string, bool) {
	t.Helper()
	status, raw := rawGet(t, baseURL, "/v1/requests/"+requestID.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("detail status=%d raw=%s", status, raw)
	}
	var detail struct {
		Request struct {
			AgentID       string `json:"agentId"`
			Waiting       bool   `json:"waiting"`
			PendingInputs []struct {
				ID string `json:"id"`
			} `json:"pendingInputs"`
		} `json:"request"`
	}
	decodeBody(t, raw, &detail)
	ids := make([]string, 0, len(detail.Request.PendingInputs))
	for _, item := range detail.Request.PendingInputs {
		ids = append(ids, item.ID)
	}
	agentID := detail.Request.AgentID
	status, listRaw := rawGet(t, baseURL, "/v1/agents/"+agentID+"/requests?limit=100", testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("list status=%d raw=%s", status, listRaw)
	}
	var list struct {
		Items []struct {
			ID      uuid.UUID `json:"id"`
			Waiting bool      `json:"waiting"`
		} `json:"items"`
	}
	decodeBody(t, listRaw, &list)
	listedWaiting := false
	for _, item := range list.Items {
		if item.ID == requestID {
			listedWaiting = item.Waiting
		}
	}
	return detail.Request.Waiting, ids, listedWaiting
}

func TestPolicyPendingAllowDenyTimeoutCallbackAuthStableInputIDAndWaiting(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t, store.WithBusinessAudit(true))
	stub := newPolicyHookStub(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	runtime := &inputTestRuntime{}
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, runtime, logger, stub.server.Client(), ring, nil)
	deliverer := newPolicyDeliverer(db, runtime, logger)

	const secret = "PENDING_HOOK_SECRET"
	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "timeoutMs": 1000, "secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create hook status=%d raw=%s", status, raw)
	}
	stub.configure(http.StatusOK, "pending", "awaiting_review", "", 0)

	// Pending targeted allow: stable inputId is the original target wait id.
	request, targetWait := createWaitRequest(t, ctx, db, conn, "policy-pending-allow", 700, "pi_pending", "tool_approval",
		`{"id":"pi_pending","kind":"tool_approval","name":"bash","summary":"run","arguments":{"command":"PENDING_SECRET"}}`)
	const pendingSecret = "PENDING_INPUT_SECRET"
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-key", "target": "pi_pending", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": pendingSecret}},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("pending input status=%d raw=%s", status, raw)
	}
	response := decodeInputResponse(t, raw)
	if response.Accepted || response.Delivery != "pending" || response.Status != "pending" ||
		response.PolicyDecisionID == "" || response.DeadlineAt == nil || response.WaitID == nil ||
		response.InputID != targetWait || *response.WaitID == targetWait {
		t.Fatalf("pending response = %+v raw=%s targetWait=%s", response, raw, targetWait)
	}
	if state, _, _ := waitDBState(t, ctx, conn, targetWait); state != "open" {
		t.Fatalf("pending resolved target wait state=%s", state)
	}
	if receiptCountForRequestKey(t, ctx, conn, request.ID, "pending-key") != 0 {
		t.Fatal("pending wrote an input receipt")
	}
	if stub.callCount() != 1 {
		t.Fatalf("pending hook calls=%d", stub.callCount())
	}
	policyWait := policyDecisionWait(t, ctx, conn, response.PolicyDecisionID)
	if policyWait.State != "open" || !strings.Contains(string(policyWait.Resolution), pendingSecret) {
		t.Fatalf("policy wait = %+v resolution=%s", policyWait, policyWait.Resolution)
	}
	if strings.Contains(string(policyWait.Display), pendingSecret) || strings.Contains(string(policyWait.Display), `"arguments"`) {
		t.Fatalf("policy wait display leaked payload/arguments: %s", policyWait.Display)
	}
	// S8: waiting/pendingInputs reflect only submission_input waits; targeted
	// policy pending keeps the original target pending visible.
	if waiting, ids, listWaiting := requestWaitingAndPending(t, server.URL, request.ID); !waiting || !listWaiting ||
		len(ids) != 1 || ids[0] != "pi_pending" {
		t.Fatalf("targeted pending waiting=%v list=%v pending=%v", waiting, listWaiting, ids)
	}
	// Replay while pending does not re-run the hook and keeps inputId/waitId.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-key", "target": "pi_pending", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": pendingSecret}},
	}, nil)
	replay := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || replay.InputID != response.InputID || replay.WaitID == nil ||
		*replay.WaitID != *response.WaitID || replay.PolicyDecisionID != response.PolicyDecisionID ||
		stub.callCount() != 1 {
		t.Fatalf("pending replay status=%d response=%+v hookCalls=%d", status, replay, stub.callCount())
	}

	// Callback auth: unsigned/admin token -> 401; stale/wrong secret -> 401;
	// body containing permissionDelta -> 400; valid signed callback works.
	if status, _ := policyJSONRequest(t, http.MethodPost, server.URL+"/v1/policy-decisions/"+response.PolicyDecisionID,
		adminToken, map[string]any{"decision": "allow"}, nil); status != http.StatusUnauthorized {
		t.Fatalf("unsigned callback status=%d", status)
	}
	bodyRaw := []byte(`{"decision":"allow"}`)
	stale := callbackSignatureHeaders(secret, response.PolicyDecisionID, bodyRaw, time.Now().Add(-10*time.Minute))
	if status, _ := policyJSONRequest(t, http.MethodPost, server.URL+"/v1/policy-decisions/"+response.PolicyDecisionID,
		"", string(bodyRaw), stale); status != http.StatusUnauthorized {
		t.Fatalf("stale callback status=%d", status)
	}
	wrong := callbackSignatureHeaders("WRONG_SECRET", response.PolicyDecisionID, bodyRaw, time.Now())
	if status, _ := policyJSONRequest(t, http.MethodPost, server.URL+"/v1/policy-decisions/"+response.PolicyDecisionID,
		"", string(bodyRaw), wrong); status != http.StatusUnauthorized {
		t.Fatalf("wrong secret callback status=%d", status)
	}
	if status, _ := signedCallbackHTTP(t, server.URL, response.PolicyDecisionID, secret,
		map[string]any{"decision": "allow", "permissionDelta": map[string]any{"allowedKinds": []string{"approve"}}}); status != http.StatusBadRequest {
		t.Fatalf("callback with delta status=%d", status)
	}
	// Cross-decision signature binding: valid signature for another id fails.
	otherHeaders := map[string]string{}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	otherHeaders[policy.CallbackTimestampHeader] = ts
	otherHeaders[policy.CallbackSignatureHeader] = policy.SignCallback([]byte(secret), ts, "other-decision", bodyRaw)
	if status, _ := policyJSONRequest(t, http.MethodPost, server.URL+"/v1/policy-decisions/"+response.PolicyDecisionID,
		"", string(bodyRaw), otherHeaders); status != http.StatusUnauthorized {
		t.Fatalf("cross-id callback status=%d", status)
	}
	if _, err := conn.Exec(ctx, `ALTER TABLE vela.audit_outbox ADD CONSTRAINT test_callback_audit_success
		CHECK (event <> 'policy.decision.resolve' OR result <> 'success') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	if status, raw := signedCallbackHTTP(t, server.URL, response.PolicyDecisionID, secret,
		map[string]any{"decision": "allow"}); status != http.StatusServiceUnavailable {
		t.Fatalf("callback with blocked audit write status=%d raw=%s", status, raw)
	}
	if wait := policyDecisionWait(t, ctx, conn, response.PolicyDecisionID); wait.State != "open" {
		t.Fatalf("callback committed despite outbox failure: %s", wait.State)
	}
	if _, err := conn.Exec(ctx, `ALTER TABLE vela.audit_outbox DROP CONSTRAINT test_callback_audit_success`); err != nil {
		t.Fatal(err)
	}
	status, raw = signedCallbackHTTP(t, server.URL, response.PolicyDecisionID, secret, map[string]any{"decision": "allow", "reason": "ok"})
	if status != http.StatusOK || !strings.Contains(string(raw), `"decision":"allow"`) {
		t.Fatalf("callback allow status=%d raw=%s", status, raw)
	}
	requirePolicyAudit(t, ctx, conn, request.ID, "policy.decision.resolve:failure:allow:",
		"policy.decision.resolve:success:allow:[REDACTED]", "request.policy:success:pending:[REDACTED]",
		"request.policy:success:allow:")
	if state, _, _ := waitDBState(t, ctx, conn, targetWait); state != "resolved" {
		t.Fatalf("allow continuation target wait state=%s", state)
	}
	var receiptState string
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='pending-key'`, request.ID).Scan(&receiptState); err != nil {
		t.Fatal(err)
	}
	if receiptState != "queued" {
		t.Fatalf("allow continuation receipt state=%s", receiptState)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(runtime.calls()) != 1 || runtime.calls()[0].Target != "pi_pending" ||
		!strings.Contains(string(runtime.calls()[0].Payload), pendingSecret) {
		t.Fatalf("runtime calls after allow = %+v", runtime.calls())
	}
	if state, _, _ := waitDBState(t, ctx, conn, targetWait); state != "accepted" {
		t.Fatalf("delivered target wait state=%s", state)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='pending-key'`, request.ID).Scan(&receiptState); err != nil {
		t.Fatal(err)
	}
	if receiptState != "accepted" {
		t.Fatalf("delivered receipt state=%s", receiptState)
	}
	policyWait = policyDecisionWait(t, ctx, conn, response.PolicyDecisionID)
	if policyWait.State != "accepted" || !policyWait.ClearedAt.Valid || len(policyWait.Resolution) != 0 ||
		strings.Contains(string(policyWait.Display), "PENDING") {
		t.Fatalf("cleaned policy wait = %+v", policyWait)
	}
	// Replay of original key now replays accepted receipt with same inputId.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-key", "target": "pi_pending", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": pendingSecret}},
	}, nil)
	postAllow := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || !postAllow.Accepted || postAllow.InputID != response.InputID ||
		stub.callCount() != 1 || len(runtime.calls()) != 1 {
		t.Fatalf("post-allow replay status=%d response=%+v hookCalls=%d runtimeCalls=%d raw=%s",
			status, postAllow, stub.callCount(), len(runtime.calls()), raw)
	}

	// Resolved-but-continuation-not-yet-receipt window: retry returns the same
	// pending response, does not call the hook, and does not create a second wait.
	windowReq, windowTarget := createWaitRequest(t, ctx, db, conn, "policy-pending-window", 705, "pi_window", "tool_approval",
		`{"id":"pi_window","kind":"tool_approval"}`)
	status, raw = doInputHTTP(t, server.URL, windowReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "window-key", "target": "pi_window", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("window pending status=%d raw=%s", status, raw)
	}
	windowResponse := decodeInputResponse(t, raw)
	callsBeforeWindow := stub.callCount()
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET state='resolved', resolution_kind='allow', resolution_source='policy',
		    resolution = resolution || '{"decision":{"decision":"allow","reason":"ok","source":"callback"}}'::jsonb
		WHERE subject_type='policy_decision' AND subject_ref=$1`, windowResponse.PolicyDecisionID); err != nil {
		t.Fatal(err)
	}
	status, raw = doInputHTTP(t, server.URL, windowReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "window-key", "target": "pi_window", "kind": "approve", "payload": map[string]any{},
	}, nil)
	windowReplay := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || windowReplay.InputID != windowResponse.InputID ||
		windowReplay.PolicyDecisionID != windowResponse.PolicyDecisionID || stub.callCount() != callsBeforeWindow ||
		policyWaitCount(t, ctx, conn, windowResponse.PolicyDecisionID) != 1 {
		t.Fatalf("continuation-window replay status=%d response=%+v hookCalls=%d->%d waits=%d",
			status, windowReplay, callsBeforeWindow, stub.callCount(), policyWaitCount(t, ctx, conn, windowResponse.PolicyDecisionID))
	}
	// Clean up simulated resolved allow by running the deliverer so it does not
	// interfere with later tests.
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	_ = windowTarget

	// Pending deny: callback writes 403 receipt; replay 403 no hook.
	denyReq, denyWait := createWaitRequest(t, ctx, db, conn, "policy-pending-deny", 701, "pi_pending_deny", "tool_approval",
		`{"id":"pi_pending_deny","kind":"tool_approval"}`)
	status, raw = doInputHTTP(t, server.URL, denyReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-deny-key", "target": "pi_pending_deny", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("pending deny input status=%d raw=%s", status, raw)
	}
	denyResponse := decodeInputResponse(t, raw)
	callsBeforeDeny := stub.callCount()
	status, raw = signedCallbackHTTP(t, server.URL, denyResponse.PolicyDecisionID, secret, map[string]any{"decision": "deny", "reason": "no"})
	if status != http.StatusOK {
		t.Fatalf("callback deny status=%d raw=%s", status, raw)
	}
	if state, _, _ := waitDBState(t, ctx, conn, denyWait); state != "open" {
		t.Fatalf("pending deny mutated target wait state=%s", state)
	}
	if policyWait := policyDecisionWait(t, ctx, conn, denyResponse.PolicyDecisionID); policyWait.State != "accepted" || !policyWait.ClearedAt.Valid {
		t.Fatalf("denied policy wait = %+v", policyWait)
	}
	if receiptCountForRequestKey(t, ctx, conn, denyReq.ID, "pending-deny-key") != 1 {
		t.Fatal("pending deny did not write rejected receipt")
	}
	status, raw = doInputHTTP(t, server.URL, denyReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-deny-key", "target": "pi_pending_deny", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusForbidden || !strings.Contains(string(raw), "input denied by policy: no") || stub.callCount() != callsBeforeDeny {
		t.Fatalf("pending deny replay status=%d hookCalls=%d want=%d raw=%s", status, stub.callCount(), callsBeforeDeny, raw)
	}

	// Timeout always resolves deny (never allow), writes 403 receipt, and replays 403.
	timeoutReq, timeoutWait := createWaitRequest(t, ctx, db, conn, "policy-pending-timeout", 703, "pi_pending_timeout", "tool_approval",
		`{"id":"pi_pending_timeout","kind":"tool_approval"}`)
	status, raw = doInputHTTP(t, server.URL, timeoutReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-timeout-key", "target": "pi_pending_timeout", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("pending timeout input status=%d raw=%s", status, raw)
	}
	timeoutResponse := decodeInputResponse(t, raw)
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET deadline_at = clock_timestamp() - interval '1 minute'
		WHERE subject_type='policy_decision' AND subject_ref=$1`, timeoutResponse.PolicyDecisionID); err != nil {
		t.Fatal(err)
	}
	timeoutBefore := testutil.ToFloat64(metrics.Default().PolicyDecisions.WithLabelValues("timeout"))
	if _, err := db.ExpireDueWaits(ctx, 20); err != nil {
		t.Fatal(err)
	}
	expired := policyDecisionWait(t, ctx, conn, timeoutResponse.PolicyDecisionID)
	if expired.State != "resolved" || !expired.ResolutionKind.Valid || expired.ResolutionKind.String != "deny" ||
		!expired.ResolutionSource.Valid || expired.ResolutionSource.String != "timeout" {
		t.Fatalf("expired policy wait = %+v", expired)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if state, _, _ := waitDBState(t, ctx, conn, timeoutWait); state != "open" {
		t.Fatalf("timeout deny mutated target wait state=%s", state)
	}
	if got := testutil.ToFloat64(metrics.Default().PolicyDecisions.WithLabelValues("timeout")); got <= timeoutBefore {
		t.Fatalf("timeout metric did not increment: %v -> %v", timeoutBefore, got)
	}
	status, raw = doInputHTTP(t, server.URL, timeoutReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-timeout-key", "target": "pi_pending_timeout", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusForbidden || !strings.Contains(string(raw), "policy_timeout") {
		t.Fatalf("timeout replay status=%d raw=%s", status, raw)
	}
	requirePolicyAudit(t, ctx, conn, timeoutReq.ID, "request.policy:success:pending:[REDACTED]",
		"request.policy:denied:deny:policy_timeout")
	timeoutPolicyWait := policyDecisionWait(t, ctx, conn, timeoutResponse.PolicyDecisionID)
	if timeoutPolicyWait.State != "accepted" || !timeoutPolicyWait.ClearedAt.Valid {
		t.Fatalf("timeout policy wait not cleaned: %+v", timeoutPolicyWait)
	}

	// Pending no-target message: stable inputId = policy action id (becomes
	// receipt id); S8 waiting stays false with no pendingInputs; allow continues.
	messageReq := createAdmittedRequest(t, ctx, db, conn, "policy-pending-message", 704)
	status, raw = doInputHTTP(t, server.URL, messageReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-msg-key", "kind": "message",
		"payload": map[string]any{"text": "MESSAGE_PENDING_SECRET"},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("pending message input status=%d raw=%s", status, raw)
	}
	messageResponse := decodeInputResponse(t, raw)
	if messageResponse.Status != "pending" || messageResponse.PolicyDecisionID == "" ||
		messageResponse.InputID.String() != messageResponse.PolicyDecisionID {
		t.Fatalf("pending message response = %+v", messageResponse)
	}
	if waiting, ids, listWaiting := requestWaitingAndPending(t, server.URL, messageReq.ID); waiting || listWaiting || len(ids) != 0 {
		t.Fatalf("message policy pending waiting=%v list=%v pending=%v", waiting, listWaiting, ids)
	}
	status, raw = signedCallbackHTTP(t, server.URL, messageResponse.PolicyDecisionID, secret, map[string]any{"decision": "allow"})
	if status != http.StatusOK {
		t.Fatalf("callback message allow status=%d raw=%s", status, raw)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := runtime.calls()
	foundMessage := false
	for _, call := range calls {
		if call.Kind == "message" && strings.Contains(string(call.Payload), "MESSAGE_PENDING_SECRET") {
			foundMessage = true
		}
	}
	if !foundMessage {
		t.Fatalf("pending message was not delivered: calls=%+v", calls)
	}
	status, raw = doInputHTTP(t, server.URL, messageReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "pending-msg-key", "kind": "message",
		"payload": map[string]any{"text": "MESSAGE_PENDING_SECRET"},
	}, nil)
	messageReplay := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || !messageReplay.Accepted || messageReplay.InputID != messageResponse.InputID {
		t.Fatalf("message replay status=%d response=%+v want inputId=%s", status, messageReplay, messageResponse.InputID)
	}
	if strings.Contains(logBuffer.String(), pendingSecret) || strings.Contains(logBuffer.String(), "MESSAGE_PENDING_SECRET") {
		t.Fatalf("audit/operator logs leaked pending payload: %s", logBuffer.String())
	}

	// Concurrent signed callbacks are first-writer-wins: one 200, one 409.
	for i := 0; i < 3; i++ {
		concurrentReq, _ := createWaitRequest(t, ctx, db, conn, fmt.Sprintf("policy-concurrent-%d", i),
			int64(710+i), fmt.Sprintf("pi_concurrent_%d", i), "tool_approval",
			fmt.Sprintf(`{"id":"pi_concurrent_%d","kind":"tool_approval"}`, i))
		status, raw := doInputHTTP(t, server.URL, concurrentReq.ID, testAPIToken, map[string]any{
			"idempotencyKey": fmt.Sprintf("concurrent-key-%d", i), "target": fmt.Sprintf("pi_concurrent_%d", i),
			"kind": "approve", "payload": map[string]any{},
		}, nil)
		if status != http.StatusAccepted {
			t.Fatalf("concurrent input %d status=%d raw=%s", i, status, raw)
		}
		concurrentResponse := decodeInputResponse(t, raw)
		start := make(chan struct{})
		results := make(chan int, 2)
		var wg sync.WaitGroup
		for _, decision := range []string{"allow", "deny"} {
			bodyRaw, _ := json.Marshal(map[string]any{"decision": decision})
			headers := callbackSignatureHeaders(secret, concurrentResponse.PolicyDecisionID, bodyRaw, time.Now())
			wg.Add(1)
			go func(body []byte, headers map[string]string) {
				defer wg.Done()
				<-start
				status, _ := policyJSONRequest(t, http.MethodPost,
					server.URL+"/v1/policy-decisions/"+concurrentResponse.PolicyDecisionID,
					"", string(body), headers)
				results <- status
			}(bodyRaw, headers)
		}
		close(start)
		wg.Wait()
		close(results)
		okCount, conflictCount := 0, 0
		for status := range results {
			switch status {
			case http.StatusOK:
				okCount++
			case http.StatusConflict:
				conflictCount++
			default:
				t.Fatalf("concurrent callback %d unexpected status=%d", i, status)
			}
		}
		if okCount != 1 || conflictCount != 1 {
			t.Fatalf("concurrent callback %d ok=%d conflict=%d", i, okCount, conflictCount)
		}
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPolicyDecisionCallbackConflictsAfterPayloadCleared(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	stub.configure(http.StatusOK, "pending", "awaiting_review", "", 0)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runtime := &inputTestRuntime{}
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, runtime, logger, stub.server.Client(), ring, nil)
	deliverer := newPolicyDeliverer(db, runtime, logger)

	const secret = "REPEAT_CALLBACK_HOOK_SECRET"
	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "timeoutMs": 1000, "secret": secret,
	})
	if status != http.StatusCreated {
		t.Fatalf("create hook status=%d raw=%s", status, raw)
	}

	request, _ := createWaitRequest(t, ctx, db, conn, "policy-repeat-callback", 720, "pi_repeat", "tool_approval",
		`{"id":"pi_repeat","kind":"tool_approval"}`)
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "repeat-callback-key", "target": "pi_repeat", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("pending input status=%d raw=%s", status, raw)
	}
	decisionID := decodeInputResponse(t, raw).PolicyDecisionID
	if decisionID == "" {
		t.Fatalf("pending input did not return a policy decision id: %s", raw)
	}

	status, raw = signedCallbackHTTP(t, server.URL, decisionID, secret, map[string]any{"decision": "allow"})
	if status != http.StatusOK {
		t.Fatalf("allow callback status=%d raw=%s", status, raw)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatalf("deliver allowed input: %v", err)
	}
	wait := policyDecisionWait(t, ctx, conn, decisionID)
	if wait.State != "accepted" || !wait.ClearedAt.Valid || len(wait.Resolution) != 0 {
		t.Fatalf("policy wait after delivery: state=%s cleared=%v resolutionLen=%d", wait.State, wait.ClearedAt.Valid, len(wait.Resolution))
	}

	status, raw = signedCallbackHTTP(t, server.URL, decisionID, secret, map[string]any{"decision": "deny"})
	const wantBody = `{"error":"policy decision already resolved"}`
	if status != http.StatusConflict || string(bytes.TrimSpace(raw)) != wantBody {
		t.Fatalf("deny callback after payload clear: got %d %s, want %d %s", status, raw, http.StatusConflict, wantBody)
	}
}

func TestPolicyContinuationFailureRejectsInputWithoutCancellingRequest(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	stub := newPolicyHookStub(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	runtime := &inputTestRuntime{}
	ring := testPolicyKeyRing(t, 1, 0, 1)
	server := newPolicyInputTestServer(t, db, runtime, logger, stub.server.Client(), ring, nil)

	status, raw := createPolicyHookHTTP(t, server.URL, map[string]any{
		"url": stub.server.URL, "timeoutMs": 1000, "secret": "FAIL_SECRET",
	})
	if status != http.StatusCreated {
		t.Fatalf("create hook status=%d raw=%s", status, raw)
	}
	// Permanent policy continuation failure: invalid action id makes the
	// handler return a permanent error. Store the pending decision directly and
	// expire it so the worker resolves it as deny; instead build an allow wait
	// by resolving it via callback authority using a direct DB update.
	request, targetWait := createWaitRequest(t, ctx, db, conn, "policy-cont-fail", 800, "pi_fail", "tool_approval",
		`{"id":"pi_fail","kind":"tool_approval"}`)
	actionID := "bad-action-id"
	resolution := fmt.Sprintf(`{"action":{"id":%q,"event":"request.input","hookId":%q,"kind":"approve","target":"pi_fail","hasTarget":true,"payload":{},"idempotencyKey":"cont-fail-key","requestHash":"%s"},"policy":{"event":"request.input"},"decision":{"decision":"allow","source":"callback"}}`,
		actionID, uuid.NewString(), "hash")
	var waitID uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, subject_ref, kind, name,
		 display, route, state, deadline_at, resolution, resolution_kind, resolution_source, next_attempt_at)
		VALUES ($1,$2,'policy_decision',$3,$4,$5,'policy','policy','{}'::jsonb,'{}'::jsonb,'resolved',
		        clock_timestamp()+interval '1 hour',$6::jsonb,'allow','policy',clock_timestamp())
		RETURNING id`,
		request.TenantID, request.AgentID, request.ID, 800, actionID, resolution).Scan(&waitID); err != nil {
		t.Fatal(err)
	}
	deliverer := newPolicyDeliverer(db, runtime, logger)
	deliverer.MaxAttempts = 5
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	statusAfter, cancelled := requestCancelState(t, ctx, conn, request.ID)
	if statusAfter != "admitted" || cancelled.Valid {
		t.Fatalf("policy continuation failure cancelled request: status=%s cancel=%+v", statusAfter, cancelled)
	}
	if state, _, _ := waitDBState(t, ctx, conn, targetWait); state != "open" {
		t.Fatalf("policy continuation failure changed target wait state=%s", state)
	}
	policyWait := policyDecisionWait(t, ctx, conn, actionID)
	if policyWait.State != "void" || !policyWait.ClearedAt.Valid || len(policyWait.Resolution) != 0 {
		t.Fatalf("policy continuation failure wait = %+v", policyWait)
	}
	if lastErr, rejStatus := receiptRejection(t, ctx, conn, request.ID, "cont-fail-key"); !rejStatus.Valid ||
		rejStatus.Int32 != http.StatusServiceUnavailable || !lastErr.Valid {
		t.Fatalf("policy continuation failure receipt status=%+v err=%+v", rejStatus, lastErr)
	}
	if len(runtime.calls()) != 0 {
		t.Fatalf("continuation failure delivered to runtime: %+v", runtime.calls())
	}
	_ = waitID
	// Lease-reclaim cap path uses the same policy-specific rejection path.
	leaseReq, leaseTarget := createWaitRequest(t, ctx, db, conn, "policy-lease-fail", 801, "pi_lease", "tool_approval",
		`{"id":"pi_lease","kind":"tool_approval"}`)
	leaseActionID := uuid.NewString()
	leaseResolution := fmt.Sprintf(`{"action":{"id":%q,"event":"request.input","hookId":%q,"kind":"approve","target":"pi_lease","hasTarget":true,"payload":{},"idempotencyKey":"lease-fail-key","requestHash":"%s"},"policy":{"event":"request.input"},"decision":{"decision":"allow","source":"callback"}}`,
		leaseActionID, uuid.NewString(), "lease-hash")
	if _, err := conn.Exec(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, subject_ref, kind, name,
		 display, route, state, deadline_at, resolution, resolution_kind, resolution_source,
		 claim_gen, lease_owner, lease_expires_at, delivery_attempts)
		VALUES ($1,$2,'policy_decision',$3,$4,$5,'policy','policy','{}'::jsonb,'{}'::jsonb,'delivering',
		        clock_timestamp()+interval '1 hour',$6::jsonb,'allow','policy',1,'dead',clock_timestamp()-interval '1 minute',5)`,
		leaseReq.TenantID, leaseReq.AgentID, leaseReq.ID, 801, leaseActionID, leaseResolution); err != nil {
		t.Fatal(err)
	}
	leaseDeliverer := newPolicyDeliverer(db, runtime, logger)
	leaseDeliverer.MaxAttempts = 5
	if err := leaseDeliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	leaseStatus, leaseCancelled := requestCancelState(t, ctx, conn, leaseReq.ID)
	if leaseStatus != "admitted" || leaseCancelled.Valid {
		t.Fatalf("lease-cap policy failure cancelled request: status=%s cancel=%+v", leaseStatus, leaseCancelled)
	}
	if state, _, _ := waitDBState(t, ctx, conn, leaseTarget); state != "open" {
		t.Fatalf("lease-cap policy failure changed target wait state=%s", state)
	}
	if lastErr, rejStatus := receiptRejection(t, ctx, conn, leaseReq.ID, "lease-fail-key"); !rejStatus.Valid ||
		rejStatus.Int32 != http.StatusServiceUnavailable || !lastErr.Valid {
		t.Fatalf("lease-cap receipt status=%+v err=%+v", rejStatus, lastErr)
	}
}
