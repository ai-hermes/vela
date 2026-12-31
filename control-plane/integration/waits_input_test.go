//go:build integration

package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type inputTestRuntime struct {
	mu          sync.Mutex
	inputCalls  []actor.InputRequest
	inputIDs    []int64
	inputErr    error
	result      actor.InputResult
	queryRaw    string
	queryStatus string
	queryErr    error
}

func (r *inputTestRuntime) Ready(context.Context) error { return nil }
func (r *inputTestRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *inputTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.queryErr != nil {
		return nil, "", r.queryErr
	}
	if r.queryRaw == "" {
		return nil, "", errors.New("query not configured")
	}
	status := r.queryStatus
	if status == "" {
		status = "running"
	}
	return json.RawMessage(r.queryRaw), status, nil
}
func (r *inputTestRuntime) Input(_ context.Context, submissionID int64, input actor.InputRequest) (actor.InputResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.inputCalls = append(r.inputCalls, input)
	r.inputIDs = append(r.inputIDs, submissionID)
	if r.inputErr != nil {
		return actor.InputResult{}, r.inputErr
	}
	result := r.result
	if result.InputID == "" {
		result.InputID = "rt-input"
	}
	if result.SubmissionID == 0 {
		result.SubmissionID = submissionID
	}
	result.Accepted = true
	return result, nil
}
func (r *inputTestRuntime) setInputErr(err error) {
	r.mu.Lock()
	r.inputErr = err
	r.mu.Unlock()
}
func (r *inputTestRuntime) setResult(result actor.InputResult) {
	r.mu.Lock()
	r.result = result
	r.mu.Unlock()
}
func (r *inputTestRuntime) setQuery(raw, status string, err error) {
	r.mu.Lock()
	r.queryRaw, r.queryStatus, r.queryErr = raw, status, err
	r.mu.Unlock()
}
func (r *inputTestRuntime) calls() []actor.InputRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]actor.InputRequest(nil), r.inputCalls...)
}

func newInputTestServer(t *testing.T, db *store.Store, runtime actor.Runtime, logger *slog.Logger) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Resolver: fixedResolver{runtime},
		Logger: logger, EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		SessionTTL: time.Hour,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

func createWaitRequest(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	requestID string, submissionID int64, pendingID, kind, display string) (domain.Request, uuid.UUID) {
	t.Helper()
	request := createAdmittedRequest(t, ctx, db, conn, requestID, submissionID)
	waitID := insertSubmissionWait(t, ctx, conn, request, pendingID, kind, display, time.Now().Add(time.Hour))
	return request, waitID
}

func doInputHTTP(t *testing.T, baseURL string, requestID uuid.UUID, token string, body any, headers map[string]string) (int, []byte) {
	t.Helper()
	var reader io.Reader
	switch value := body.(type) {
	case string:
		reader = strings.NewReader(value)
	default:
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/requests/"+requestID.String()+"/input", reader)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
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

type inputResponseBody struct {
	RequestID           uuid.UUID  `json:"requestId"`
	InputID             uuid.UUID  `json:"inputId"`
	WaitID              *uuid.UUID `json:"waitId"`
	Accepted            bool       `json:"accepted"`
	Delivery            string     `json:"delivery"`
	CreatedSubmissionID *int64     `json:"createdSubmissionId"`
	Status              string     `json:"status"`
	PolicyDecisionID    string     `json:"policyDecisionId"`
	DeadlineAt          *time.Time `json:"deadlineAt"`
}

func decodeInputResponse(t *testing.T, body []byte) inputResponseBody {
	t.Helper()
	var response inputResponseBody
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode input response %s: %v", body, err)
	}
	return response
}

func waitDBState(t *testing.T, ctx context.Context, conn *pgx.Conn, waitID uuid.UUID) (state string, lastRejection pgtype.Text, rejectionStatus pgtype.Int4) {
	t.Helper()
	if err := conn.QueryRow(ctx, `SELECT state, last_rejection, last_rejection_status
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(&state, &lastRejection, &rejectionStatus); err != nil {
		t.Fatal(err)
	}
	return state, lastRejection, rejectionStatus
}

func TestRequestWaitFieldsListDetailAndParentRequestId(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request, waitApproval := createWaitRequest(t, ctx, db, conn, "wait-view", 410, "pi_approval", "tool_approval",
		`{"id":"pi_approval","kind":"tool_approval","callId":"call_1","name":"bash","arguments":{"command":"ls"},"summary":"approve bash"}`)
	subWait := insertSubmissionWait(t, ctx, conn, request, "sub_call", "subagent_call",
		`{"id":"sub_call","kind":"subagent_call","name":"call_agent"}`, time.Now().Add(time.Hour))
	child := insertSubagentChild(t, ctx, conn, request, "wait-child", subWait, "admitted", 411, false)
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET child_request_id=$2 WHERE id=$1`, subWait, child); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET last_rejection='override not supported', last_rejection_status=400 WHERE id=$1`, waitApproval); err != nil {
		t.Fatal(err)
	}
	server := newInputTestServer(t, db, &inputTestRuntime{}, nil)

	status, body := rawGet(t, server.URL, "/v1/requests/"+request.ID.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("detail status=%d body=%s", status, body)
	}
	var detail struct {
		Request struct {
			ID              uuid.UUID `json:"id"`
			Waiting         bool      `json:"waiting"`
			ParentRequestID *string   `json:"parentRequestId"`
			PendingInputs   []struct {
				ID             string          `json:"id"`
				Kind           string          `json:"kind"`
				CallID         string          `json:"callId"`
				Name           string          `json:"name"`
				Arguments      json.RawMessage `json:"arguments"`
				Summary        string          `json:"summary"`
				DeadlineAt     time.Time       `json:"deadlineAt"`
				ChildRequestID *uuid.UUID      `json:"childRequestId"`
				LastRejection  *string         `json:"lastRejection"`
			} `json:"pendingInputs"`
		} `json:"request"`
	}
	decodeBody(t, body, &detail)
	if !detail.Request.Waiting || len(detail.Request.PendingInputs) != 2 || detail.Request.ParentRequestID != nil {
		t.Fatalf("parent detail = %s", body)
	}
	byID := map[string]int{}
	for i, item := range detail.Request.PendingInputs {
		byID[item.ID] = i
	}
	approval := detail.Request.PendingInputs[byID["pi_approval"]]
	if approval.Kind != "tool_approval" || approval.CallID != "call_1" || approval.Name != "bash" ||
		approval.Summary != "approve bash" || !strings.Contains(string(approval.Arguments), `"command":"ls"`) ||
		approval.DeadlineAt.IsZero() || approval.LastRejection == nil || *approval.LastRejection != "override not supported" {
		t.Fatalf("approval pendingInput = %+v", approval)
	}
	sub := detail.Request.PendingInputs[byID["sub_call"]]
	if sub.ChildRequestID == nil || *sub.ChildRequestID != child {
		t.Fatalf("subagent pendingInput = %+v", sub)
	}

	status, childBody := rawGet(t, server.URL, "/v1/requests/"+child.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("child detail status=%d body=%s", status, childBody)
	}
	var childDetail struct {
		Request struct {
			ParentRequestID *string `json:"parentRequestId"`
			Waiting         bool    `json:"waiting"`
		} `json:"request"`
	}
	decodeBody(t, childBody, &childDetail)
	if childDetail.Request.ParentRequestID == nil || *childDetail.Request.ParentRequestID != request.ID.String() {
		t.Fatalf("child parentRequestId missing: %s", childBody)
	}

	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	status, listBody := rawGet(t, server.URL, "/v1/agents/"+agentID.String()+"/requests?limit=100", testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("list status=%d body=%s", status, listBody)
	}
	var list struct {
		Items []map[string]any `json:"items"`
	}
	decodeBody(t, listBody, &list)
	foundParent, foundChild := false, false
	for _, item := range list.Items {
		id, _ := item["id"].(string)
		if id == request.ID.String() {
			foundParent = true
			if item["waiting"] != true {
				t.Fatalf("list parent waiting=%v item=%v", item["waiting"], item)
			}
			if _, ok := item["pendingInputs"]; ok {
				t.Fatalf("list item leaked pendingInputs: %v", item)
			}
		}
		if id == child.String() {
			foundChild = true
			if item["parentRequestId"] != request.ID.String() {
				t.Fatalf("list child parentRequestId=%v", item["parentRequestId"])
			}
		}
	}
	if !foundParent || !foundChild {
		t.Fatalf("list missing parent/child: %s", listBody)
	}

	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitApproval, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.VoidWait(ctx, subWait, "runtime"); err != nil {
		t.Fatal(err)
	}
	status, body = rawGet(t, server.URL, "/v1/requests/"+request.ID.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("detail after waits status=%d body=%s", status, body)
	}
	detail.Request.PendingInputs = nil
	decodeBody(t, body, &detail)
	if detail.Request.Waiting || len(detail.Request.PendingInputs) != 0 {
		t.Fatalf("resolved waits still visible: %s", body)
	}
}

func openEventsWithLastID(t *testing.T, ctx context.Context, baseURL string, id uuid.UUID, lastEventID string) (*http.Response, <-chan string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/requests/"+id.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+testAPIToken)
	if lastEventID != "" {
		request.Header.Set("Last-Event-ID", lastEventID)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		t.Fatalf("SSE status = %d", response.StatusCode)
	}
	lines := make(chan string, 256)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(response.Body)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	return response, lines
}

func readRequestFrame(t *testing.T, lines <-chan string, timeout time.Duration) (string, map[string]any) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	id := ""
	data := ""
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatal("SSE closed before request frame completed")
			}
			if strings.HasPrefix(line, "id: ") {
				id = strings.TrimPrefix(line, "id: ")
			} else if strings.HasPrefix(line, "data: ") {
				data = strings.TrimPrefix(line, "data: ")
			} else if line == "" && data != "" {
				var payload map[string]any
				if err := json.Unmarshal([]byte(data), &payload); err != nil {
					t.Fatalf("decode SSE request frame %q: %v", data, err)
				}
				return id, payload
			}
		case <-timer.C:
			t.Fatal("timed out waiting for request frame")
		}
	}
}

func TestSSEReconnectOnlyWhenWaitChanged(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "sse-wait-reconnect", 420)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)

	streamCtx, cancel := context.WithCancel(ctx)
	response, lines := openEventsWithLastID(t, streamCtx, server.URL, request.ID, "")
	initialID, initial := readRequestFrame(t, lines, 3*time.Second)
	if initial["waiting"] != false {
		t.Fatalf("initial request frame = %v", initial)
	}
	cancel()
	_ = response.Body.Close()
	eventually(t, 2*time.Second, func() bool { return db.ActiveRequestSubscriptions() == 0 })

	// Reconnect with Last-Event-ID equal to the current version: nothing is
	// re-emitted while the wait state is unchanged.
	streamCtx, cancel = context.WithCancel(ctx)
	defer cancel()
	response, lines = openEventsWithLastID(t, streamCtx, server.URL, request.ID, initialID)
	defer response.Body.Close()
	quiet := time.NewTimer(150 * time.Millisecond)
	defer quiet.Stop()
	for {
		select {
		case line, ok := <-lines:
			if !ok {
				t.Fatal("SSE closed during quiet period")
			}
			if strings.HasPrefix(line, "id: ") || strings.Contains(line, `"waiting"`) {
				t.Fatalf("unexpected request frame while wait unchanged: %q", line)
			}
		case <-quiet.C:
			goto changed
		}
	}
changed:
	if _, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: 420, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{
			ID: "pi_sse", Kind: "tool_approval", Name: "bash",
			Arguments: json.RawMessage(`{"command":"ls"}`),
		}},
	}); err != nil {
		t.Fatal(err)
	}
	changedID, changed := readRequestFrame(t, lines, 3*time.Second)
	if changedID == initialID || changed["waiting"] != true {
		t.Fatalf("wait open frame id=%s payload=%v", changedID, changed)
	}
	inputs, _ := changed["pendingInputs"].([]any)
	if len(inputs) != 1 {
		t.Fatalf("SSE pendingInputs = %v", changed["pendingInputs"])
	}
	// Resolve the wait (no status change): updatedAt still bumps and a new
	// frame is emitted without pendingInputs.
	var requestUUID uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT id FROM vela.request_waits WHERE request_uuid=$1 AND pending_id='pi_sse'`, request.ID).Scan(&requestUUID); err != nil {
		t.Fatal(err)
	}
	if resolved, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: requestUUID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil || !resolved {
		t.Fatalf("resolve wait resolved=%v err=%v", resolved, err)
	}
	resolvedID, resolvedFrame := readRequestFrame(t, lines, 3*time.Second)
	if resolvedID == changedID || resolvedFrame["waiting"] != false {
		t.Fatalf("wait resolved frame id=%s payload=%v", resolvedID, resolvedFrame)
	}
	if _, ok := resolvedFrame["pendingInputs"]; ok {
		t.Fatalf("resolved frame still has pendingInputs: %v", resolvedFrame)
	}
}

func TestInputAuthValidationCSRFAndAudit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, logger)

	request, waitID := createWaitRequest(t, ctx, db, conn, "input-auth", 430, "pi_auth", "tool_approval",
		`{"id":"pi_auth","kind":"tool_approval","name":"bash","arguments":{"command":"ls"}}`)
	clarifyRequest, _ := createWaitRequest(t, ctx, db, conn, "input-clarify", 431, "q_1", "clarification",
		`{"id":"q_1","kind":"clarification","name":"question"}`)

	if status, _ := doInputHTTP(t, server.URL, request.ID, "", map[string]any{"idempotencyKey": "k", "target": "pi_auth", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status=%d", status)
	}
	if status, _ := doInputHTTP(t, server.URL, request.ID, adminToken, map[string]any{"idempotencyKey": "k", "target": "pi_auth", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusUnauthorized {
		t.Fatalf("admin token status=%d", status)
	}
	if err := db.CreateTenant(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	otherKey, err := db.IssueKey(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := doInputHTTP(t, server.URL, request.ID, otherKey.Key, map[string]any{"idempotencyKey": "k", "target": "pi_auth", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusNotFound {
		t.Fatalf("cross-tenant status=%d", status)
	}
	if status, _ := doInputHTTP(t, server.URL, uuid.New(), testAPIToken, map[string]any{"idempotencyKey": "k", "target": "pi_auth", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusNotFound {
		t.Fatalf("unknown request status=%d", status)
	}
	if status, _ := doInputHTTP(t, server.URL, request.ID, testAPIToken, `{"idempotencyKey":"k","target":"pi_auth","kind":"result","payload":{"output":1}}`, nil); status != http.StatusForbidden {
		t.Fatalf("result kind status=%d", status)
	}
	if status, _ := doInputHTTP(t, server.URL, request.ID, testAPIToken, `{"idempotencyKey":"k","target":"pi_auth","kind":"error","payload":{"code":"x","message":"y"}}`, nil); status != http.StatusForbidden {
		t.Fatalf("error kind status=%d", status)
	}
	badBodies := []string{
		`{`,
		`{"idempotencyKey":"k","target":"pi_auth","kind":"approve","payload":{},"extra":1}`,
		`{"idempotencyKey":"k","kind":"approve","payload":{}}`,
		`{"idempotencyKey":"k","target":"pi_auth","kind":"approve","payload":{"arguments":[]}}`,
		`{"idempotencyKey":"k","target":"pi_auth","kind":"approve","payload":{"arguments":{},"extra":1}}`,
	}
	for _, body := range badBodies {
		if status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil); status != http.StatusBadRequest {
			t.Fatalf("body %s status=%d raw=%s", body, status, raw)
		}
	}
	if status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken,
		map[string]any{"idempotencyKey": "k", "target": "missing", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusNotFound {
		t.Fatalf("unknown target status=%d raw=%s", status, raw)
	}
	if status, raw := doInputHTTP(t, server.URL, clarifyRequest.ID, testAPIToken,
		map[string]any{"idempotencyKey": "k", "target": "q_1", "kind": "approve", "payload": map[string]any{}}, nil); status != http.StatusBadRequest {
		t.Fatalf("kind mismatch status=%d raw=%s", status, raw)
	}
	huge := `{"idempotencyKey":"huge","target":"pi_auth","kind":"approve","payload":{"arguments":{"command":"` + strings.Repeat("a", 256<<10) + `"}}}`
	if status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, huge, nil); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize payload status=%d raw=%s", status, raw)
	}

	// Valid approve with a secret payload: audited safely and resolved_by set.
	logBuffer.Reset()
	secret := "TOP_SECRET_INPUT_PAYLOAD"
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "idem-auth", "target": "pi_auth", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": secret}},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("valid approve status=%d raw=%s", status, raw)
	}
	logs := logBuffer.String()
	if strings.Contains(logs, secret) || strings.Contains(logs, "hello") {
		t.Fatalf("audit/operator log leaked payload or prompt: %s", logs)
	}
	foundAudit := false
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["audit_event"] != "request.input" || entry["audit_result"] != "success" {
			continue
		}
		foundAudit = true
		for _, key := range []string{"tenant_id", "agent_id", "request_id", "actor", "submission_id", "kind", "target", "source"} {
			if _, ok := entry[key]; !ok {
				t.Fatalf("request.input audit missing %s: %v", key, entry)
			}
		}
		if entry["target"] != "pi_auth" || entry["source"] != "user" || entry["kind"] != "approve" {
			t.Fatalf("request.input audit fields = %v", entry)
		}
	}
	if !foundAudit {
		t.Fatalf("missing request.input success audit: %s", logs)
	}
	var keyID uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT id FROM vela.tenant_api_keys WHERE tenant_id='integration' AND revoked_at IS NULL LIMIT 1`).Scan(&keyID); err != nil {
		t.Fatal(err)
	}
	var resolvedBy pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT resolved_by FROM vela.request_waits WHERE id=$1`, waitID).Scan(&resolvedBy); err != nil {
		t.Fatal(err)
	}
	if !resolvedBy.Valid || resolvedBy.String != keyID.String() {
		t.Fatalf("resolved_by=%+v want api key %s", resolvedBy, keyID)
	}

	// Cookie writes require X-CSRF-Token; resolved_by records the session id.
	cookieRequest, cookieWait := createWaitRequest(t, ctx, db, conn, "input-csrf", 432, "pi_csrf", "tool_approval",
		`{"id":"pi_csrf","kind":"tool_approval"}`)
	cookie, login := loginTenant(t, server.URL, testAPIToken)
	body := map[string]any{"idempotencyKey": "csrf-key", "target": "pi_csrf", "kind": "approve", "payload": map[string]any{}}
	if status, raw := doInputHTTP(t, server.URL, cookieRequest.ID, "", body, map[string]string{"Cookie": authCookieHeader(cookie)}); status != http.StatusForbidden {
		t.Fatalf("cookie write without csrf status=%d raw=%s", status, raw)
	}
	state, _, _ := waitDBState(t, ctx, conn, cookieWait)
	if state != "open" {
		t.Fatalf("CSRF-rejected write changed wait state=%s", state)
	}
	if status, raw := doInputHTTP(t, server.URL, cookieRequest.ID, "", body, map[string]string{
		"Cookie": authCookieHeader(cookie), "X-CSRF-Token": login.CSRFToken,
	}); status != http.StatusAccepted {
		t.Fatalf("cookie write with csrf status=%d raw=%s", status, raw)
	}
	var sessionID uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT id FROM vela.console_sessions WHERE kind='tenant' AND tenant_id='integration' AND revoked_at IS NULL ORDER BY created_at DESC LIMIT 1`).Scan(&sessionID); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT resolved_by FROM vela.request_waits WHERE id=$1`, cookieWait).Scan(&resolvedBy); err != nil {
		t.Fatal(err)
	}
	if !resolvedBy.Valid || resolvedBy.String != sessionID.String() {
		t.Fatalf("cookie resolved_by=%+v want session %s", resolvedBy, sessionID)
	}
}

func TestInputImmediateAcceptedReplayConflictAndClearedReceipt(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	runtime.setResult(actor.InputResult{InputID: "rt-1"})
	server := newInputTestServer(t, db, runtime, nil)
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-accepted", 440, "pi_accept", "tool_approval",
		`{"id":"pi_accept","kind":"tool_approval","arguments":{"command":"SECRET_ACCEPT"}}`)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET runtime_state='interrupted', runtime_observed_at=clock_timestamp() - interval '1 minute',
		    updated_at=clock_timestamp() - interval '1 minute'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var beforeUpdated time.Time
	var beforeObserved time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at, runtime_observed_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&beforeUpdated, &beforeObserved); err != nil {
		t.Fatal(err)
	}
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "accept-key", "target": "pi_accept", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("approve status=%d raw=%s", status, raw)
	}
	response := decodeInputResponse(t, raw)
	if response.RequestID != request.ID || response.InputID != waitID || response.WaitID == nil ||
		*response.WaitID != waitID || !response.Accepted || response.Delivery != "" {
		t.Fatalf("accepted response = %+v", response)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitID)
	if state != "accepted" {
		t.Fatalf("wait state=%s", state)
	}
	var runtimeState pgtype.Text
	var afterObserved, afterUpdated time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at, updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&runtimeState, &afterObserved, &afterUpdated); err != nil {
		t.Fatal(err)
	}
	if runtimeState.Valid || !afterObserved.After(beforeObserved) || !afterUpdated.After(beforeUpdated) {
		t.Fatalf("accept did not clear/advance request observation: state=%+v observed=%v updated=%v", runtimeState, afterObserved, afterUpdated)
	}
	if len(runtime.calls()) != 1 || runtime.calls()[0].Target != "pi_accept" ||
		runtime.calls()[0].IdempotencyKey != "cpw:"+waitID.String() {
		t.Fatalf("runtime calls = %+v", runtime.calls())
	}

	// Same key+digest replays the same response without calling the runtime.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "accept-key", "target": "pi_accept", "kind": "approve", "payload": map[string]any{},
	}, nil)
	replay := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || replay.InputID != waitID || replay.WaitID == nil || *replay.WaitID != waitID ||
		!replay.Accepted || len(runtime.calls()) != 1 {
		t.Fatalf("replay status=%d response=%+v calls=%d", status, replay, len(runtime.calls()))
	}
	// Same key with a different payload is an idempotency conflict.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "accept-key", "target": "pi_accept", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": "different"}},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
		t.Fatalf("conflict status=%d raw=%s", status, raw)
	}

	// Receipt survives terminal settlement and wait clearing.
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`),
	}); err != nil {
		t.Fatal(err)
	}
	var clearedAt pgtype.Timestamptz
	var resolution []byte
	var resKey, resHash pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT state, cleared_at, resolution, resolution_key, resolution_hash
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(&state, &clearedAt, &resolution, &resKey, &resHash); err != nil {
		t.Fatal(err)
	}
	if state != "accepted" || !clearedAt.Valid || len(resolution) != 0 || !resKey.Valid || !resHash.Valid {
		t.Fatalf("cleared wait state=%s cleared=%+v res=%s key=%+v hash=%+v", state, clearedAt, resolution, resKey, resHash)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "accept-key", "target": "pi_accept", "kind": "approve", "payload": map[string]any{},
	}, nil)
	replay = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || replay.InputID != waitID || !replay.Accepted {
		t.Fatalf("cleared replay status=%d response=%+v raw=%s", status, replay, raw)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "accept-key", "target": "pi_accept", "kind": "reject",
		"payload": map[string]any{"reason": "different"},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
		t.Fatalf("cleared conflict status=%d raw=%s", status, raw)
	}
}

func TestInputRuntimeRejectionsReopenAndQueue(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)

	// Runtime 400 (override unsupported) reopens the wait with lastRejection.
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-reject-400", 450, "pi_400", "tool_approval",
		`{"id":"pi_400","kind":"tool_approval","arguments":{"command":"ls"}}`)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=clock_timestamp() - interval '1 minute' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var beforeUpdated time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&beforeUpdated); err != nil {
		t.Fatal(err)
	}
	runtime.setInputErr(fmt.Errorf("%w: override not supported", actor.ErrInputInvalid))
	body := map[string]any{"idempotencyKey": "reject-400", "target": "pi_400", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": "ls"}}}
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "override not supported") {
		t.Fatalf("runtime 400 status=%d raw=%s", status, raw)
	}
	state, lastRejection, rejectionStatus := waitDBState(t, ctx, conn, waitID)
	if state != "open" || !lastRejection.Valid || !strings.Contains(lastRejection.String, "override not supported") ||
		!rejectionStatus.Valid || rejectionStatus.Int32 != 400 {
		t.Fatalf("reopened wait state=%s rejection=%+v status=%+v", state, lastRejection, rejectionStatus)
	}
	var resKey, resHash, resolvedBy pgtype.Text
	var resolution []byte
	var resolutionKind, resolutionSource pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT resolution, resolution_kind, resolution_source, resolution_key, resolution_hash, resolved_by
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(&resolution, &resolutionKind, &resolutionSource, &resKey, &resHash, &resolvedBy); err != nil {
		t.Fatal(err)
	}
	if len(resolution) != 0 || resolutionKind.Valid || resolutionSource.Valid ||
		!resKey.Valid || resKey.String != "reject-400" || !resHash.Valid {
		t.Fatalf("reopened receipt fields res=%s kind=%+v source=%+v key=%+v hash=%+v", resolution, resolutionKind, resolutionSource, resKey, resHash)
	}
	var afterUpdated time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&afterUpdated); err != nil {
		t.Fatal(err)
	}
	if !afterUpdated.After(beforeUpdated) {
		t.Fatalf("reopen did not touch request updated_at: %v -> %v", beforeUpdated, afterUpdated)
	}
	status, raw = rawGet(t, server.URL, "/v1/requests/"+request.ID.String(), testAPIToken)
	if status != http.StatusOK {
		t.Fatalf("detail status=%d raw=%s", status, raw)
	}
	var detail struct {
		Request struct {
			Waiting       bool `json:"waiting"`
			PendingInputs []struct {
				ID            string  `json:"id"`
				LastRejection *string `json:"lastRejection"`
			} `json:"pendingInputs"`
		} `json:"request"`
	}
	decodeBody(t, raw, &detail)
	if !detail.Request.Waiting || len(detail.Request.PendingInputs) != 1 ||
		detail.Request.PendingInputs[0].LastRejection == nil ||
		!strings.Contains(*detail.Request.PendingInputs[0].LastRejection, "override not supported") {
		t.Fatalf("detail after reopen = %s", raw)
	}
	// Same key+digest replays the stored failure without a new runtime call.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "override not supported") || len(runtime.calls()) != 1 {
		t.Fatalf("replay rejection status=%d raw=%s calls=%d", status, raw, len(runtime.calls()))
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "reject-400", "target": "pi_400", "kind": "reject", "payload": map[string]any{"reason": "no"},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
		t.Fatalf("different digest status=%d raw=%s", status, raw)
	}

	// Runtime 413 also reopens the wait with lastRejection status 413.
	request413, wait413 := createWaitRequest(t, ctx, db, conn, "input-reject-413", 451, "pi_413", "tool_approval",
		`{"id":"pi_413","kind":"tool_approval"}`)
	runtime.setInputErr(fmt.Errorf("%w: payload too large", actor.ErrInputTooLarge))
	status, raw = doInputHTTP(t, server.URL, request413.ID, testAPIToken, map[string]any{
		"idempotencyKey": "reject-413", "target": "pi_413", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusRequestEntityTooLarge {
		t.Fatalf("runtime 413 status=%d raw=%s", status, raw)
	}
	state, lastRejection, rejectionStatus = waitDBState(t, ctx, conn, wait413)
	if state != "open" || !lastRejection.Valid || !rejectionStatus.Valid || rejectionStatus.Int32 != 413 {
		t.Fatalf("413 reopened wait state=%s rejection=%+v status=%+v", state, lastRejection, rejectionStatus)
	}

	// Runtime 409 with the target gone clears the wait without cancel intent.
	requestGone, waitGone := createWaitRequest(t, ctx, db, conn, "input-conflict-gone", 452, "pi_gone", "tool_approval",
		`{"id":"pi_gone","kind":"tool_approval"}`)
	runtime.setInputErr(actor.ErrInputConflict)
	runtime.setQuery(`{"status":"running","pendingInputs":[]}`, "running", nil)
	status, raw = doInputHTTP(t, server.URL, requestGone.ID, testAPIToken, map[string]any{
		"idempotencyKey": "conflict-gone", "target": "pi_gone", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "input already resolved") {
		t.Fatalf("conflict gone status=%d raw=%s", status, raw)
	}
	state, _, _ = waitDBState(t, ctx, conn, waitGone)
	if state != "void" {
		t.Fatalf("disappeared wait state=%s", state)
	}
	var cancelRequested pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, requestGone.ID).Scan(&cancelRequested); err != nil || cancelRequested.Valid {
		t.Fatalf("target disappearance recorded cancel intent: %+v err=%v", cancelRequested, err)
	}

	// Unproven 409 (target still present) queues the decision for retry.
	requestPresent, waitPresent := createWaitRequest(t, ctx, db, conn, "input-conflict-present", 453, "pi_present", "tool_approval",
		`{"id":"pi_present","kind":"tool_approval"}`)
	runtime.setInputErr(actor.ErrInputConflict)
	runtime.setQuery(`{"status":"running","pendingInputs":[{"id":"pi_present"}]}`, "running", nil)
	status, raw = doInputHTTP(t, server.URL, requestPresent.ID, testAPIToken, map[string]any{
		"idempotencyKey": "conflict-present", "target": "pi_present", "kind": "approve", "payload": map[string]any{},
	}, nil)
	response := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || response.Accepted || response.Delivery != "queued" || response.InputID != waitPresent {
		t.Fatalf("conflict present status=%d response=%+v raw=%s", status, response, raw)
	}
	state, _, _ = waitDBState(t, ctx, conn, waitPresent)
	if state != "resolved" {
		t.Fatalf("conflict present wait state=%s", state)
	}

	// Transient/waking failure returns 202 queued; the deliverer later
	// rejects the user input and reopens the wait with lastRejection + SSE.
	requestQueued, waitQueued := createWaitRequest(t, ctx, db, conn, "input-queued-reject", 454, "pi_queued", "tool_approval",
		`{"id":"pi_queued","kind":"tool_approval","arguments":{"command":"ls"}}`)
	runtime.setInputErr(actor.ErrInputUnavailable)
	status, raw = doInputHTTP(t, server.URL, requestQueued.ID, testAPIToken, map[string]any{
		"idempotencyKey": "queued-reject", "target": "pi_queued", "kind": "approve", "payload": map[string]any{},
	}, nil)
	response = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || response.Accepted || response.Delivery != "queued" || response.InputID != waitQueued {
		t.Fatalf("transient status=%d response=%+v raw=%s", status, response, raw)
	}
	state, _, _ = waitDBState(t, ctx, conn, waitQueued)
	if state != "resolved" {
		t.Fatalf("transient wait state=%s", state)
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sseResponse, lines := openEventsWithLastID(t, streamCtx, server.URL, requestQueued.ID, "")
	defer sseResponse.Body.Close()
	_, initialFrame := readRequestFrame(t, lines, 3*time.Second)
	if initialFrame["waiting"] != false {
		t.Fatalf("queued request initial frame = %v", initialFrame)
	}
	runtime.setInputErr(fmt.Errorf("%w: override not supported async", actor.ErrInputInvalid))
	deliverer := &worker.WaitDeliverer{
		Store: db,
		Handlers: worker.ResolutionHandlers{
			"submission_input": worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}},
		},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	state, lastRejection, rejectionStatus = waitDBState(t, ctx, conn, waitQueued)
	if state != "open" || !lastRejection.Valid || !strings.Contains(lastRejection.String, "override not supported async") ||
		!rejectionStatus.Valid || rejectionStatus.Int32 != 400 {
		t.Fatalf("async rejection wait state=%s rejection=%+v status=%+v", state, lastRejection, rejectionStatus)
	}
	_, frame := readRequestFrame(t, lines, 3*time.Second)
	if frame["waiting"] != true {
		t.Fatalf("SSE frame after async rejection = %v", frame)
	}
	inputs, _ := frame["pendingInputs"].([]any)
	if len(inputs) != 1 || !strings.Contains(inputs[0].(map[string]any)["lastRejection"].(string), "override not supported async") {
		t.Fatalf("SSE pendingInputs after async rejection = %v", frame["pendingInputs"])
	}
	// Failed receipt replays the stored rejection; a different digest conflicts.
	status, raw = doInputHTTP(t, server.URL, requestQueued.ID, testAPIToken, map[string]any{
		"idempotencyKey": "queued-reject", "target": "pi_queued", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "override not supported async") {
		t.Fatalf("queued rejection replay status=%d raw=%s", status, raw)
	}
	status, raw = doInputHTTP(t, server.URL, requestQueued.ID, testAPIToken, map[string]any{
		"idempotencyKey": "queued-reject", "target": "pi_queued", "kind": "reject", "payload": map[string]any{"reason": "no"},
	}, nil)
	if status != http.StatusConflict {
		t.Fatalf("queued rejection conflict status=%d raw=%s", status, raw)
	}
}

func TestInputMessageWithoutTargetReceiptsQueueAndRejections(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	runtime.setResult(actor.InputResult{InputID: "msg-rt", CreatedSubmissionID: int64Ptr(555)})
	server := newInputTestServer(t, db, runtime, nil)
	request := createAdmittedRequest(t, ctx, db, conn, "input-message", 470)

	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m1", "kind": "message", "payload": map[string]any{"text": "hello"},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("message status=%d raw=%s", status, raw)
	}
	response := decodeInputResponse(t, raw)
	if response.RequestID != request.ID || response.InputID == uuid.Nil || response.WaitID != nil ||
		!response.Accepted || response.CreatedSubmissionID == nil || *response.CreatedSubmissionID != 555 {
		t.Fatalf("message response = %+v", response)
	}
	if len(runtime.calls()) != 1 {
		t.Fatalf("runtime calls = %+v", runtime.calls())
	}
	call := runtime.calls()[0]
	if call.Kind != "message" || call.Target != "" || !strings.Contains(string(call.Payload), `"mode":"followUp"`) ||
		call.IdempotencyKey != "cpi:"+response.InputID.String() {
		t.Fatalf("runtime message call = %+v payload=%s", call, call.Payload)
	}
	var waitCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_waits WHERE request_uuid=$1`, request.ID).Scan(&waitCount); err != nil || waitCount != 0 {
		t.Fatalf("no-target message created waits: count=%d err=%v", waitCount, err)
	}
	var receiptState string
	var receiptInputID pgtype.Text
	var created pgtype.Int8
	if err := conn.QueryRow(ctx, `SELECT state, input_id, created_submission_id FROM vela.request_input_receipts WHERE id=$1`, response.InputID).
		Scan(&receiptState, &receiptInputID, &created); err != nil {
		t.Fatal(err)
	}
	if receiptState != "accepted" || !receiptInputID.Valid || receiptInputID.String != "msg-rt" || !created.Valid || created.Int64 != 555 {
		t.Fatalf("message receipt state=%s input=%+v created=%+v", receiptState, receiptInputID, created)
	}

	// Same digest (explicit followUp equals omitted mode) replays the same receipt.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m1", "kind": "message",
		"payload": map[string]any{"text": "hello", "mode": "followUp"},
	}, nil)
	replay := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || replay.InputID != response.InputID || !replay.Accepted ||
		replay.CreatedSubmissionID == nil || *replay.CreatedSubmissionID != 555 || len(runtime.calls()) != 1 {
		t.Fatalf("message replay status=%d response=%+v calls=%d", status, replay, len(runtime.calls()))
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m1", "kind": "message", "payload": map[string]any{"text": "different"},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
		t.Fatalf("message conflict status=%d raw=%s", status, raw)
	}

	// Immediate runtime 400 rejects the receipt and replays the stored failure.
	runtime.setInputErr(fmt.Errorf("%w: message input is not supported", actor.ErrInputInvalid))
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m2", "kind": "message", "payload": map[string]any{"text": "nope"},
	}, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "message input is not supported") {
		t.Fatalf("message runtime 400 status=%d raw=%s", status, raw)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m2", "kind": "message", "payload": map[string]any{"text": "nope"},
	}, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "message input is not supported") {
		t.Fatalf("message rejection replay status=%d raw=%s", status, raw)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m2", "kind": "message", "payload": map[string]any{"text": "other"},
	}, nil)
	if status != http.StatusConflict {
		t.Fatalf("message rejected conflict status=%d raw=%s", status, raw)
	}

	// Transient failure queues the message; the deliverer retries with the
	// same runtime idempotency key and records acceptance.
	runtime.setInputErr(actor.ErrInputUnavailable)
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m3", "kind": "message", "payload": map[string]any{"text": "later"},
	}, nil)
	queued := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || queued.Accepted || queued.Delivery != "queued" || queued.InputID == uuid.Nil {
		t.Fatalf("message queued status=%d response=%+v raw=%s", status, queued, raw)
	}
	runtime.setInputErr(nil)
	deliverer := &worker.WaitDeliverer{
		Store: db,
		Handlers: worker.ResolutionHandlers{
			"submission_input": worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}},
		},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state, input_id, created_submission_id FROM vela.request_input_receipts WHERE id=$1`, queued.InputID).
		Scan(&receiptState, &receiptInputID, &created); err != nil {
		t.Fatal(err)
	}
	if receiptState != "accepted" || !receiptInputID.Valid || !created.Valid || created.Int64 != 555 {
		t.Fatalf("queued message after deliver state=%s input=%+v created=%+v", receiptState, receiptInputID, created)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m3", "kind": "message", "payload": map[string]any{"text": "later"},
	}, nil)
	replay = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || replay.InputID != queued.InputID || !replay.Accepted {
		t.Fatalf("queued message replay status=%d response=%+v raw=%s", status, replay, raw)
	}
	var laterKeys []string
	for _, item := range runtime.calls() {
		if item.Kind == "message" && strings.Contains(string(item.Payload), `"later"`) {
			laterKeys = append(laterKeys, item.IdempotencyKey)
		}
	}
	if len(laterKeys) != 2 || laterKeys[0] != "cpi:"+queued.InputID.String() || laterKeys[1] != laterKeys[0] {
		t.Fatalf("queued message retry keys = %v", laterKeys)
	}

	// Terminal requests reject new no-target messages with 409.
	terminal := createAdmittedRequest(t, ctx, db, conn, "input-message-terminal", 471)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: terminal.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}); err != nil {
		t.Fatal(err)
	}
	status, raw = doInputHTTP(t, server.URL, terminal.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m4", "kind": "message", "payload": map[string]any{"text": "late"},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "terminal submission") {
		t.Fatalf("terminal message status=%d raw=%s", status, raw)
	}

	// message with target resolves a clarification wait.
	runtime.setInputErr(nil)
	clarify, waitID := createWaitRequest(t, ctx, db, conn, "input-message-target", 472, "q_msg", "clarification",
		`{"id":"q_msg","kind":"clarification","name":"question"}`)
	status, raw = doInputHTTP(t, server.URL, clarify.ID, testAPIToken, map[string]any{
		"idempotencyKey": "m5", "target": "q_msg", "kind": "message", "payload": map[string]any{"text": "answer"},
	}, nil)
	response = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || response.InputID != waitID || response.WaitID == nil ||
		*response.WaitID != waitID || !response.Accepted {
		t.Fatalf("targeted message status=%d response=%+v raw=%s", status, response, raw)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitID)
	if state != "accepted" {
		t.Fatalf("clarification wait state=%s", state)
	}
	lastCall := runtime.calls()[len(runtime.calls())-1]
	var lastPayload map[string]any
	if err := json.Unmarshal(lastCall.Payload, &lastPayload); err != nil {
		t.Fatalf("decode targeted message payload %s: %v", lastCall.Payload, err)
	}
	if lastCall.Target != "q_msg" || lastCall.Kind != "message" ||
		lastPayload["mode"] != "followUp" || lastPayload["text"] != "answer" {
		t.Fatalf("targeted message runtime call = %+v payload=%s", lastCall, lastCall.Payload)
	}
}

func TestInputFirstWriterWinsAgainstTimeoutAndConcurrentInput(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)

	for i := 0; i < 6; i++ {
		request := createAdmittedRequest(t, ctx, db, conn, fmt.Sprintf("input-race-timeout-%d", i), int64(480+i))
		waitID := insertSubmissionWait(t, ctx, conn, request, fmt.Sprintf("race-pi-%d", i), "tool_approval",
			fmt.Sprintf(`{"id":"race-pi-%d","kind":"tool_approval"}`, i), time.Now().Add(-time.Minute))
		start := make(chan struct{})
		type postResult struct {
			status int
			body   []byte
			err    error
		}
		type timeoutResult struct {
			expired []domain.ExpiredWait
			err     error
		}
		postCh := make(chan postResult, 1)
		timeoutCh := make(chan timeoutResult, 1)
		go func() {
			<-start
			raw, _ := json.Marshal(map[string]any{
				"idempotencyKey": fmt.Sprintf("race-timeout-%d", i),
				"target":         fmt.Sprintf("race-pi-%d", i),
				"kind":           "approve",
				"payload":        map[string]any{},
			})
			req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/requests/"+request.ID.String()+"/input", bytes.NewReader(raw))
			if err != nil {
				postCh <- postResult{err: err}
				return
			}
			req.Header.Set("Authorization", "Bearer "+testAPIToken)
			req.Header.Set("Content-Type", "application/json")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				postCh <- postResult{err: err}
				return
			}
			defer res.Body.Close()
			body, _ := io.ReadAll(res.Body)
			postCh <- postResult{status: res.StatusCode, body: body}
		}()
		go func() {
			<-start
			expired, err := db.ExpireDueWaits(ctx, 10)
			timeoutCh <- timeoutResult{expired: expired, err: err}
		}()
		close(start)
		select {
		case post := <-postCh:
			timeout := <-timeoutCh
			if post.err != nil || timeout.err != nil {
				t.Fatalf("race %d postErr=%v timeoutErr=%v", i, post.err, timeout.err)
			}
			state, _, _ := waitDBState(t, ctx, conn, waitID)
			var source, kind pgtype.Text
			if err := conn.QueryRow(ctx, `SELECT resolution_source, resolution_kind FROM vela.request_waits WHERE id=$1`, waitID).
				Scan(&source, &kind); err != nil {
				t.Fatal(err)
			}
			switch post.status {
			case http.StatusAccepted:
				if state != "accepted" || source.String != "user" || kind.String != "approve" {
					t.Fatalf("post winner %d wait state=%s source=%+v kind=%+v", i, state, source, kind)
				}
				for _, expired := range timeout.expired {
					if expired.ID == waitID {
						t.Fatalf("timeout reported wait %s after post won", waitID)
					}
				}
			case http.StatusConflict:
				if !strings.Contains(string(post.body), "input already resolved") ||
					state != "resolved" || source.String != "timeout" || kind.String != "error" {
					t.Fatalf("timeout winner %d post=%d body=%s state=%s source=%+v kind=%+v", i, post.status, post.body, state, source, kind)
				}
			default:
				t.Fatalf("race %d unexpected status=%d body=%s", i, post.status, post.body)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("input vs timeout race deadlocked")
		}
	}

	// Two concurrent different keys on one wait: first writer wins, loser 409.
	for i := 0; i < 4; i++ {
		request, waitID := createWaitRequest(t, ctx, db, conn, fmt.Sprintf("input-race-keys-%d", i), int64(490+i),
			fmt.Sprintf("keys-pi-%d", i), "tool_approval", fmt.Sprintf(`{"id":"keys-pi-%d","kind":"tool_approval"}`, i))
		start := make(chan struct{})
		results := make(chan int, 2)
		var wg sync.WaitGroup
		for j := 0; j < 2; j++ {
			wg.Add(1)
			go func(j int) {
				defer wg.Done()
				<-start
				raw, _ := json.Marshal(map[string]any{
					"idempotencyKey": fmt.Sprintf("race-key-%d-%d", i, j),
					"target":         fmt.Sprintf("keys-pi-%d", i),
					"kind":           "approve",
					"payload":        map[string]any{},
				})
				req, _ := http.NewRequest(http.MethodPost, server.URL+"/v1/requests/"+request.ID.String()+"/input", bytes.NewReader(raw))
				req.Header.Set("Authorization", "Bearer "+testAPIToken)
				req.Header.Set("Content-Type", "application/json")
				res, err := http.DefaultClient.Do(req)
				if err != nil {
					results <- 0
					return
				}
				_, _ = io.ReadAll(res.Body)
				_ = res.Body.Close()
				results <- res.StatusCode
			}(j)
		}
		close(start)
		wg.Wait()
		close(results)
		accepted, conflict := 0, 0
		for status := range results {
			switch status {
			case http.StatusAccepted:
				accepted++
			case http.StatusConflict:
				conflict++
			default:
				t.Fatalf("concurrent input status=%d", status)
			}
		}
		if accepted != 1 || conflict != 1 {
			t.Fatalf("concurrent input accepted=%d conflict=%d", accepted, conflict)
		}
		state, _, _ := waitDBState(t, ctx, conn, waitID)
		if state != "accepted" {
			t.Fatalf("concurrent input wait state=%s", state)
		}
	}
}

func int64Ptr(value int64) *int64 { return &value }

func newInputTestServerWithTimeout(t *testing.T, db *store.Store, runtime actor.Runtime, timeout time.Duration) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(api.API{
		Store: db, Health: db, AdminToken: adminToken, Resolver: fixedResolver{runtime},
		EventPollInterval: 10 * time.Millisecond, HeartbeatInterval: time.Hour,
		InputImmediateTimeout: timeout,
	}.Router())
	t.Cleanup(server.Close)
	return server
}

type blockingInputRuntime struct {
	mu      sync.Mutex
	calls   int
	entered chan struct{}
}

func (r *blockingInputRuntime) Ready(context.Context) error { return nil }
func (r *blockingInputRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *blockingInputRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}
func (r *blockingInputRuntime) Input(ctx context.Context, _ int64, _ actor.InputRequest) (actor.InputResult, error) {
	r.mu.Lock()
	r.calls++
	entered := r.entered
	r.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	<-ctx.Done()
	return actor.InputResult{}, ctx.Err()
}
func (r *blockingInputRuntime) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestInputImmediatePermanentFailureReplaysAfterVoidAndSettle(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)

	cases := []struct {
		name       string
		requestID  string
		submission int64
		pending    string
		err        error
		wantStatus int
	}{
		{"submission_404", "input-fail-404", 460, "pi_fail_404",
			fmt.Errorf("%w: submission gone", actor.ErrSubmissionNotFound), http.StatusNotFound},
		{"unsupported_501", "input-fail-501", 461, "pi_fail_501",
			actor.ErrInputUnsupported, http.StatusNotImplemented},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runtime.setInputErr(tc.err)
			runtime.setQuery("", "", nil)
			request, waitID := createWaitRequest(t, ctx, db, conn, tc.requestID, tc.submission, tc.pending,
				"tool_approval", fmt.Sprintf(`{"id":%q,"kind":"tool_approval"}`, tc.pending))
			body := map[string]any{
				"idempotencyKey": "fail-" + tc.name, "target": tc.pending,
				"kind": "approve", "payload": map[string]any{},
			}
			status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil)
			if status != tc.wantStatus {
				t.Fatalf("immediate failure status=%d raw=%s", status, raw)
			}
			var failure struct {
				Error string `json:"error"`
			}
			decodeBody(t, raw, &failure)
			if failure.Error == "" {
				t.Fatalf("immediate failure missing error: %s", raw)
			}
			state, _, _ := waitDBState(t, ctx, conn, waitID)
			if state != "void" {
				t.Fatalf("wait state=%s, want void", state)
			}
			var cancelRequested pgtype.Timestamptz
			var cancelReason pgtype.Text
			if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason
				FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&cancelRequested, &cancelReason); err != nil {
				t.Fatal(err)
			}
			if !cancelRequested.Valid || !cancelReason.Valid || cancelReason.String != "wait_delivery_failed" {
				t.Fatalf("cancel intent=%+v/%+v, want wait_delivery_failed", cancelRequested, cancelReason)
			}
			var receiptState string
			var rejectionStatus pgtype.Int4
			var lastError pgtype.Text
			var receiptWaitID uuid.NullUUID
			if err := conn.QueryRow(ctx, `SELECT state, rejection_status, last_error, wait_id
				FROM vela.request_input_receipts WHERE request_uuid=$1 AND idempotency_key=$2`,
				request.ID, "fail-"+tc.name).Scan(&receiptState, &rejectionStatus, &lastError, &receiptWaitID); err != nil {
				t.Fatal(err)
			}
			if receiptState != "rejected" || !rejectionStatus.Valid || int(rejectionStatus.Int32) != tc.wantStatus ||
				!lastError.Valid || lastError.String != failure.Error ||
				!receiptWaitID.Valid || receiptWaitID.UUID != waitID {
				t.Fatalf("receipt state=%s status=%+v err=%+v wait=%+v", receiptState, rejectionStatus, lastError, receiptWaitID)
			}
			callsBefore := len(runtime.calls())
			status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil)
			var replayFailure struct {
				Error string `json:"error"`
			}
			decodeBody(t, raw, &replayFailure)
			if status != tc.wantStatus || replayFailure.Error != failure.Error || len(runtime.calls()) != callsBefore {
				t.Fatalf("replay status=%d raw=%s calls=%d", status, raw, len(runtime.calls()))
			}
			status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
				"idempotencyKey": "fail-" + tc.name, "target": tc.pending,
				"kind": "reject", "payload": map[string]any{"reason": "different"},
			}, nil)
			if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
				t.Fatalf("different digest status=%d raw=%s", status, raw)
			}
			status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
				"idempotencyKey": "retry-" + tc.name, "target": tc.pending,
				"kind": "approve", "payload": map[string]any{},
			}, nil)
			if status != http.StatusConflict || !strings.Contains(string(raw), "input already resolved") {
				t.Fatalf("new key after void status=%d raw=%s", status, raw)
			}
			if err := db.SettleRequest(ctx, domain.SettleRequestInput{
				ID: request.ID, Status: "failed",
				Result:    json.RawMessage(`{"status":"actor_failed","reason":"wait_delivery_failed"}`),
				LastError: "wait_delivery_failed",
			}); err != nil {
				t.Fatal(err)
			}
			status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, body, nil)
			decodeBody(t, raw, &replayFailure)
			if status != tc.wantStatus || replayFailure.Error != failure.Error || len(runtime.calls()) != callsBefore {
				t.Fatalf("post-settle replay status=%d raw=%s calls=%d", status, raw, len(runtime.calls()))
			}
		})
	}

	// A disappeared target clears the wait without cancel intent, and the
	// immediate 409 failure is also replayed forever.
	requestGone, waitGone := createWaitRequest(t, ctx, db, conn, "input-gone-replay", 462, "pi_gone_replay",
		"tool_approval", `{"id":"pi_gone_replay","kind":"tool_approval"}`)
	runtime.setInputErr(actor.ErrInputConflict)
	runtime.setQuery(`{"status":"running","pendingInputs":[]}`, "running", nil)
	bodyGone := map[string]any{
		"idempotencyKey": "gone-key", "target": "pi_gone_replay",
		"kind": "approve", "payload": map[string]any{},
	}
	status, raw := doInputHTTP(t, server.URL, requestGone.ID, testAPIToken, bodyGone, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "input already resolved") {
		t.Fatalf("gone status=%d raw=%s", status, raw)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitGone)
	if state != "void" {
		t.Fatalf("gone wait state=%s", state)
	}
	callsBefore := len(runtime.calls())
	status, raw = doInputHTTP(t, server.URL, requestGone.ID, testAPIToken, bodyGone, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "input already resolved") || len(runtime.calls()) != callsBefore {
		t.Fatalf("gone replay status=%d raw=%s calls=%d", status, raw, len(runtime.calls()))
	}
}

func TestInputRejectedKeyReceiptSurvivesLaterSuccessfulKey(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	runtime.setResult(actor.InputResult{InputID: "rt-k2"})
	server := newInputTestServer(t, db, runtime, nil)
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-multi-key", 463, "pi_multi",
		"tool_approval", `{"id":"pi_multi","kind":"tool_approval","arguments":{"command":"ls"}}`)

	runtime.setInputErr(fmt.Errorf("%w: override not supported", actor.ErrInputInvalid))
	bodyK1 := map[string]any{
		"idempotencyKey": "k1", "target": "pi_multi", "kind": "approve",
		"payload": map[string]any{"arguments": map[string]any{"command": "ls"}},
	}
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, bodyK1, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "override not supported") {
		t.Fatalf("k1 status=%d raw=%s", status, raw)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitID)
	if state != "open" {
		t.Fatalf("wait after k1=%s, want open", state)
	}

	runtime.setInputErr(nil)
	bodyK2 := map[string]any{
		"idempotencyKey": "k2", "target": "pi_multi", "kind": "reject",
		"payload": map[string]any{"reason": "no"},
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, bodyK2, nil)
	if status != http.StatusAccepted {
		t.Fatalf("k2 status=%d raw=%s", status, raw)
	}
	responseK2 := decodeInputResponse(t, raw)
	if responseK2.InputID != waitID || !responseK2.Accepted {
		t.Fatalf("k2 response=%+v", responseK2)
	}
	var receiptCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_input_receipts WHERE request_uuid=$1 AND wait_id=$2`,
		request.ID, waitID).Scan(&receiptCount); err != nil || receiptCount != 2 {
		t.Fatalf("receipt count=%d err=%v, want 2", receiptCount, err)
	}
	rows, err := conn.Query(ctx, `SELECT idempotency_key, state, rejection_status, last_error
		FROM vela.request_input_receipts WHERE request_uuid=$1 ORDER BY idempotency_key`, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	receipts := map[string]string{}
	for rows.Next() {
		var key, state string
		var status pgtype.Int4
		var lastError pgtype.Text
		if err := rows.Scan(&key, &state, &status, &lastError); err != nil {
			t.Fatal(err)
		}
		receipts[key] = state
		if key == "k1" {
			if state != "rejected" || !status.Valid || status.Int32 != 400 ||
				!lastError.Valid || !strings.Contains(lastError.String, "override not supported") {
				t.Fatalf("k1 receipt state=%s status=%+v err=%+v", state, status, lastError)
			}
		}
		if key == "k2" && state != "accepted" {
			t.Fatalf("k2 receipt state=%s", state)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if receipts["k1"] != "rejected" || receipts["k2"] != "accepted" {
		t.Fatalf("receipts=%v", receipts)
	}

	callsBefore := len(runtime.calls())
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, bodyK1, nil)
	if status != http.StatusBadRequest || !strings.Contains(string(raw), "override not supported") || len(runtime.calls()) != callsBefore {
		t.Fatalf("k1 replay after k2 status=%d raw=%s calls=%d", status, raw, len(runtime.calls()))
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "k1", "target": "pi_multi", "kind": "reject",
		"payload": map[string]any{"reason": "different"},
	}, nil)
	if status != http.StatusConflict || !strings.Contains(string(raw), "idempotency key conflict") {
		t.Fatalf("k1 different digest status=%d raw=%s", status, raw)
	}
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, bodyK2, nil)
	responseK2 = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || responseK2.InputID != waitID || !responseK2.Accepted ||
		len(runtime.calls()) != callsBefore {
		t.Fatalf("k2 replay status=%d response=%+v calls=%d", status, responseK2, len(runtime.calls()))
	}
}

func TestToolRecoveryWaitDecisionsAndExpiry(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)
	const submissionID = 464
	const kind = "tool_recovery"
	request := createAdmittedRequest(t, ctx, db, conn, "input-tool-recovery", submissionID)
	openRecovery := func(target string, deadline time.Time) uuid.UUID {
		display := fmt.Sprintf(`{"id":%q,"kind":%q,"arguments":{"path":"saved.txt"}}`, target, kind)
		return insertSubmissionWait(t, ctx, conn, request, target, kind, display, deadline)
	}
	deadline := time.Now().Add(time.Hour)
	approved := openRecovery("tr_approve", deadline)
	rejected := openRecovery("tr_reject", deadline)
	expired := openRecovery("tr_expire", time.Now().Add(-time.Minute))
	post := func(target, decision, payload string) (int, []byte) {
		return doInputHTTP(t, server.URL, request.ID, testAPIToken, fmt.Sprintf(
			`{"idempotencyKey":%q,"target":%q,"kind":%q,"payload":%s}`, decision+target, target, decision, payload), nil)
	}
	if status, raw := post("tr_reject", "message", `{"text":"unknown outcome"}`); status != http.StatusBadRequest || len(runtime.calls()) != 0 {
		t.Fatalf("kind mismatch status=%d response=%s calls=%v", status, raw, runtime.calls())
	}
	for _, decision := range []struct {
		target  string
		kind    string
		payload string
		waitID  uuid.UUID
	}{
		{target: "tr_approve", kind: "approve", payload: `{}`, waitID: approved},
		{target: "tr_reject", kind: "reject", payload: `{"reason":"unknown outcome"}`, waitID: rejected},
	} {
		status, raw := post(decision.target, decision.kind, decision.payload)
		if status != http.StatusAccepted {
			t.Fatalf("%s status=%d response=%s", decision.kind, status, raw)
		}
		if response := decodeInputResponse(t, raw); !response.Accepted || response.InputID != decision.waitID {
			t.Fatalf("%s response=%+v", decision.kind, response)
		}
	}
	if state, _, _ := waitDBState(t, ctx, conn, expired); state != "open" {
		t.Fatalf("sibling recovery wait state=%s, want open", state)
	}
	if items, err := db.ExpireDueWaits(ctx, 10); err != nil || len(items) != 1 || items[0].ID != expired {
		t.Fatalf("expired items=%+v err=%v", items, err)
	}
	deliverer := worker.WaitDeliverer{Store: db, Handlers: worker.ResolutionHandlers{
		"submission_input": worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}},
	}}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := runtime.calls()
	if len(calls) != 3 {
		t.Fatalf("runtime inputs = %+v", calls)
	}
	for i, want := range []struct {
		target  string
		kind    string
		payload map[string]string
	}{
		{target: "tr_approve", kind: "approve"},
		{target: "tr_reject", kind: "reject", payload: map[string]string{"reason": "unknown outcome"}},
		{target: "tr_expire", kind: "error", payload: map[string]string{"code": "expired", "message": "wait deadline expired"}},
	} {
		call := calls[i]
		var payload map[string]string
		if err := json.Unmarshal(call.Payload, &payload); err != nil || payload == nil {
			t.Fatalf("runtime input %q payload=%s err=%v, want JSON object", call.Target, call.Payload, err)
		}
		if call.Target != want.target || call.Kind != want.kind || !maps.Equal(payload, want.payload) {
			t.Fatalf("runtime input %d target=%s kind=%s payload=%v, want %+v", i, call.Target, call.Kind, payload, want)
		}
	}
	if current, err := db.GetRequestByID(ctx, request.ID); err != nil || current.Status != "admitted" {
		t.Fatalf("request after decisions status=%s err=%v, want admitted", current.Status, err)
	}
	// A fresh runtime snapshot without the pendings confirms that the decisions were applied.
	if observed, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: submissionID, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "running",
	}); err != nil || !observed.Applied {
		t.Fatalf("observe resumed runtime = %+v err=%v", observed, err)
	}
	for _, id := range []uuid.UUID{approved, rejected, expired} {
		row, _, _, _ := waitColumnsForTest(t, ctx, conn, id)
		if row.State != "accepted" || !row.ClearedAt.Valid || len(row.Resolution) != 0 || displayHasArguments(row.Display) {
			t.Fatalf("recovery wait after runtime resumed = %+v", row)
		}
	}
}

func TestInputImmediateTimeoutQueuesWithoutLeavingDelivering(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &blockingInputRuntime{entered: make(chan struct{}, 1)}
	server := newInputTestServerWithTimeout(t, db, runtime, 60*time.Millisecond)
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-timeout", 464, "pi_timeout",
		"tool_approval", `{"id":"pi_timeout","kind":"tool_approval"}`)

	start := time.Now()
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "timeout-key", "target": "pi_timeout",
		"kind": "approve", "payload": map[string]any{},
	}, nil)
	elapsed := time.Since(start)
	response := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || response.Accepted || response.Delivery != "queued" || response.InputID != waitID {
		t.Fatalf("timeout status=%d response=%+v raw=%s", status, response, raw)
	}
	if elapsed > time.Second {
		t.Fatalf("immediate timeout took %v, want bounded promptly", elapsed)
	}
	var state string
	var leaseOwner pgtype.Text
	var attempts int
	if err := conn.QueryRow(ctx, `SELECT state, lease_owner, delivery_attempts
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(&state, &leaseOwner, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != "resolved" || leaseOwner.Valid || attempts != 1 {
		t.Fatalf("timed-out wait state=%s owner=%+v attempts=%d", state, leaseOwner, attempts)
	}
	if runtime.callCount() != 1 {
		t.Fatalf("runtime calls=%d, want 1", runtime.callCount())
	}
	// Replaying the same key returns the queued receipt without calling runtime.
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "timeout-key", "target": "pi_timeout",
		"kind": "approve", "payload": map[string]any{},
	}, nil)
	response = decodeInputResponse(t, raw)
	if status != http.StatusAccepted || response.Accepted || response.Delivery != "queued" || runtime.callCount() != 1 {
		t.Fatalf("timeout replay status=%d response=%+v calls=%d", status, response, runtime.callCount())
	}
}

func TestInputClientDisconnectCleansUpClaimedWait(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &blockingInputRuntime{entered: make(chan struct{}, 1)}
	server := newInputTestServer(t, db, runtime, nil)
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-disconnect", 465, "pi_disconnect",
		"tool_approval", `{"id":"pi_disconnect","kind":"tool_approval"}`)

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	body, _ := json.Marshal(map[string]any{
		"idempotencyKey": "disconnect-key", "target": "pi_disconnect",
		"kind": "approve", "payload": map[string]any{},
	})
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost,
		server.URL+"/v1/requests/"+request.ID.String()+"/input", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+testAPIToken)
	httpReq.Header.Set("Content-Type", "application/json")
	done := make(chan error, 1)
	go func() {
		res, err := http.DefaultClient.Do(httpReq)
		if err == nil {
			_, _ = io.Copy(io.Discard, res.Body)
			_ = res.Body.Close()
		}
		done <- err
	}()
	select {
	case <-runtime.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("runtime Input was never entered")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("client request did not return after disconnect")
	}
	eventually(t, 3*time.Second, func() bool {
		var state string
		var leaseOwner pgtype.Text
		if err := conn.QueryRow(ctx, `SELECT state, lease_owner FROM vela.request_waits WHERE id=$1`, waitID).
			Scan(&state, &leaseOwner); err != nil {
			return false
		}
		return state == "resolved" && !leaseOwner.Valid
	})
	var state string
	var leaseOwner pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT state, lease_owner FROM vela.request_waits WHERE id=$1`, waitID).
		Scan(&state, &leaseOwner); err != nil {
		t.Fatal(err)
	}
	if state != "resolved" || leaseOwner.Valid {
		t.Fatalf("disconnect left wait state=%s owner=%+v", state, leaseOwner)
	}
}

func TestInputNonUserShapeRejectionIsPermanent(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	request := createAdmittedRequest(t, ctx, db, conn, "input-nonuser-shape", 500)
	waitID := insertSubmissionWait(t, ctx, conn, request, "pi_timeout_shape", "tool_approval",
		`{"id":"pi_timeout_shape","kind":"tool_approval"}`, time.Now().Add(time.Hour))
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: request.ID, ResolutionKind: "error", ResolutionSource: "timeout",
		Resolution: json.RawMessage(`{"code":"expired","message":"wait deadline expired"}`),
	}); err != nil {
		t.Fatal(err)
	}
	runtime.setInputErr(fmt.Errorf("%w: timeout shape rejected", actor.ErrInputTooLarge))
	deliverer := &worker.WaitDeliverer{
		Store: db,
		Handlers: worker.ResolutionHandlers{
			"submission_input": worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}},
		},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	state, _, _ := waitDBState(t, ctx, conn, waitID)
	if state != "void" {
		t.Fatalf("non-user 413 wait state=%s, want void", state)
	}
	var cancelRequested pgtype.Timestamptz
	var cancelReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&cancelRequested, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if !cancelRequested.Valid || !cancelReason.Valid || cancelReason.String != "wait_delivery_failed" {
		t.Fatalf("non-user 413 cancel intent=%+v/%+v, want wait_delivery_failed", cancelRequested, cancelReason)
	}
	var receiptCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.request_input_receipts WHERE request_uuid=$1`, request.ID).Scan(&receiptCount); err != nil || receiptCount != 0 {
		t.Fatalf("non-user 413 created receipts=%d err=%v", receiptCount, err)
	}
}

func TestInputMessageOrderedQueueAndNoSubmissionQueueing(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	runtime.setResult(actor.InputResult{InputID: "msg-order"})
	server := newInputTestServer(t, db, runtime, nil)
	request := createAdmittedRequest(t, ctx, db, conn, "input-message-order", 510)

	// First message hits a transient failure and stays queued.
	runtime.setInputErr(actor.ErrInputUnavailable)
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "order-m1", "kind": "message", "payload": map[string]any{"text": "first"},
	}, nil)
	first := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || first.Accepted || first.Delivery != "queued" {
		t.Fatalf("first message status=%d response=%+v raw=%s", status, first, raw)
	}
	callsBefore := len(runtime.calls())

	// Second message must queue behind the earlier queued message instead of
	// delivering immediately.
	runtime.setInputErr(nil)
	status, raw = doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "order-m2", "kind": "message", "payload": map[string]any{"text": "second"},
	}, nil)
	second := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || second.Accepted || second.Delivery != "queued" {
		t.Fatalf("second message status=%d response=%+v raw=%s", status, second, raw)
	}
	if len(runtime.calls()) != callsBefore {
		t.Fatalf("second message delivered immediately behind queued message: calls=%d want=%d", len(runtime.calls()), callsBefore)
	}
	var secondState string
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts WHERE id=$1`, second.InputID).Scan(&secondState); err != nil || secondState != "queued" {
		t.Fatalf("second receipt state=%q err=%v, want queued", secondState, err)
	}

	// Even if the head message is not yet due, later messages stay blocked.
	if _, err := conn.Exec(ctx, `UPDATE vela.request_input_receipts
		SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE id=$1`, first.InputID); err != nil {
		t.Fatal(err)
	}
	deliverer := &worker.WaitDeliverer{
		Store: db,
		Handlers: worker.ResolutionHandlers{
			"submission_input": worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}},
		},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if len(runtime.calls()) != callsBefore {
		t.Fatalf("later message bypassed blocked head: calls=%d want=%d", len(runtime.calls()), callsBefore)
	}

	// Once due, messages deliver in created_at order.
	if _, err := conn.Exec(ctx, `UPDATE vela.request_input_receipts
		SET next_attempt_at = clock_timestamp() - interval '1 second' WHERE id=$1`, first.InputID); err != nil {
		t.Fatal(err)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var messagePayloads []string
	for _, call := range runtime.calls() {
		if call.Kind == "message" {
			messagePayloads = append(messagePayloads, string(call.Payload))
		}
	}
	if len(messagePayloads) != 3 {
		t.Fatalf("message calls=%v, want immediate failure + two delivered", messagePayloads)
	}
	if !strings.Contains(messagePayloads[1], `"first"`) || !strings.Contains(messagePayloads[2], `"second"`) {
		t.Fatalf("message delivery order=%v, want first then second", messagePayloads)
	}
	var states []string
	rows, err := conn.Query(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 ORDER BY created_at, id`, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var state string
		if err := rows.Scan(&state); err != nil {
			t.Fatal(err)
		}
		states = append(states, state)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(states) != 2 || states[0] != "accepted" || states[1] != "accepted" {
		t.Fatalf("ordered message receipt states=%v", states)
	}

	// A request without actor_submission_id queues the message instead of
	// rejecting it, and the worker leaves it queued until admission.
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	queuedReq, created, err := db.CreateRequest(ctx, "integration", agentID, "input-message-no-sub", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued request: created=%v err=%v", created, err)
	}
	status, raw = doInputHTTP(t, server.URL, queuedReq.ID, testAPIToken, map[string]any{
		"idempotencyKey": "nosub-m1", "kind": "message", "payload": map[string]any{"text": "wait for actor"},
	}, nil)
	noSub := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || noSub.Accepted || noSub.Delivery != "queued" {
		t.Fatalf("no-submission message status=%d response=%+v raw=%s", status, noSub, raw)
	}
	callsBefore = len(runtime.calls())
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	var noSubState string
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts WHERE id=$1`, noSub.InputID).Scan(&noSubState); err != nil || noSubState != "queued" {
		t.Fatalf("no-submission receipt state=%q err=%v, want queued", noSubState, err)
	}
	if len(runtime.calls()) != callsBefore {
		t.Fatalf("no-submission message was delivered before admission")
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET status='admitted', actor_submission_id=511 WHERE id=$1`, queuedReq.ID); err != nil {
		t.Fatal(err)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts WHERE id=$1`, noSub.InputID).Scan(&noSubState); err != nil || noSubState != "accepted" {
		t.Fatalf("no-submission receipt after admission state=%q err=%v, want accepted", noSubState, err)
	}
}

func TestInputMessageTerminalConvergenceAndDeliveringFence(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	runtime.setInputErr(actor.ErrInputUnavailable)
	server := newInputTestServer(t, db, runtime, nil)

	// Queued receipts converge to rejected 409 on terminal settlement.
	request := createAdmittedRequest(t, ctx, db, conn, "input-msg-terminal-queued", 520)
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "term-q1", "kind": "message", "payload": map[string]any{"text": "queued"},
	}, nil)
	queued := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || queued.Accepted || queued.Delivery != "queued" {
		t.Fatalf("queued message status=%d response=%+v raw=%s", status, queued, raw)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}); err != nil {
		t.Fatal(err)
	}
	var state string
	var rejectionStatus pgtype.Int4
	var lastError pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT state, rejection_status, last_error
		FROM vela.request_input_receipts WHERE id=$1`, queued.InputID).Scan(&state, &rejectionStatus, &lastError); err != nil {
		t.Fatal(err)
	}
	if state != "rejected" || !rejectionStatus.Valid || rejectionStatus.Int32 != 409 ||
		!lastError.Valid || !strings.Contains(lastError.String, "terminal submission") {
		t.Fatalf("terminal queued receipt state=%s status=%+v err=%+v", state, rejectionStatus, lastError)
	}

	// A delivering receipt is decided by its fence write-back, not by settle.
	request2 := createAdmittedRequest(t, ctx, db, conn, "input-msg-terminal-delivering", 521)
	status, raw = doInputHTTP(t, server.URL, request2.ID, testAPIToken, map[string]any{
		"idempotencyKey": "term-d1", "kind": "message", "payload": map[string]any{"text": "delivering"},
	}, nil)
	queued2 := decodeInputResponse(t, raw)
	if status != http.StatusAccepted || queued2.Accepted || queued2.Delivery != "queued" {
		t.Fatalf("delivering message status=%d response=%+v raw=%s", status, queued2, raw)
	}
	claims, err := db.ClaimDueMessageInputs(ctx, "test-claim", time.Minute, 1)
	if err != nil || len(claims) != 1 || claims[0].Receipt.ID != queued2.InputID {
		t.Fatalf("claim message input claims=%+v err=%v", claims, err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request2.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts WHERE id=$1`, queued2.InputID).Scan(&state); err != nil || state != "delivering" {
		t.Fatalf("delivering receipt after settle state=%q err=%v, want delivering", state, err)
	}
	if _, err := db.AcceptMessageInput(ctx, queued2.InputID, claims[0].ClaimGen, domain.MessageInputAccept{
		RuntimeInputID: "late-accept",
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts WHERE id=$1`, queued2.InputID).Scan(&state); err != nil || state != "accepted" {
		t.Fatalf("late accept receipt state=%q err=%v, want accepted", state, err)
	}
}

func TestInputReceiptConvergesOnWaitTransitionsAndStaleAccept(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)

	// Cleanup of a delivering wait converges the associated receipt, and a
	// stale runtime 202 still records the receipt accepted (never delivering).
	request, waitID := createWaitRequest(t, ctx, db, conn, "input-consistency-cleanup", 530, "pi_cons_cleanup",
		"tool_approval", `{"id":"pi_cons_cleanup","kind":"tool_approval"}`)
	resolved, err := db.ResolveTenantInput(ctx, domain.TenantInputParams{
		TenantID: request.TenantID, RequestUUID: request.ID, Target: "pi_cons_cleanup",
		Kind: "approve", Payload: json.RawMessage(`{}`), IdempotencyKey: "cons-cleanup",
		RequestHash: "hash-cleanup", ResolvedBy: "test", Owner: "test-owner", Lease: time.Minute,
	})
	if err != nil || resolved.Claim == nil || resolved.Wait.ID != waitID {
		t.Fatalf("resolve tenant input resolved=%+v err=%v", resolved, err)
	}
	if _, err := db.CleanupWait(ctx, waitID); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='cons-cleanup'`, request.ID).Scan(&state); err != nil || state != "rejected" {
		t.Fatalf("cleanup receipt state=%q err=%v, want rejected", state, err)
	}
	accepted, err := db.AcceptWait(ctx, waitID, resolved.Claim.ClaimGen)
	if err != nil {
		t.Fatal(err)
	}
	if accepted {
		t.Fatalf("stale AcceptWait reported wait transition accepted")
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='cons-cleanup'`, request.ID).Scan(&state); err != nil || state != "accepted" {
		t.Fatalf("stale accept receipt state=%q err=%v, want accepted", state, err)
	}
	waitState, _, _ := waitDBState(t, ctx, conn, waitID)
	if waitState != "void" {
		t.Fatalf("stale accept changed cleaned wait state=%s, want void", waitState)
	}

	// Settlement converges a delivering targeted receipt in the same tx.
	request2, wait2 := createWaitRequest(t, ctx, db, conn, "input-consistency-settle", 531, "pi_cons_settle",
		"tool_approval", `{"id":"pi_cons_settle","kind":"tool_approval"}`)
	if _, err := db.ResolveTenantInput(ctx, domain.TenantInputParams{
		TenantID: request2.TenantID, RequestUUID: request2.ID, Target: "pi_cons_settle",
		Kind: "approve", Payload: json.RawMessage(`{}`), IdempotencyKey: "cons-settle",
		RequestHash: "hash-settle", ResolvedBy: "test", Owner: "test-owner", Lease: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request2.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='cons-settle'`, request2.ID).Scan(&state); err != nil || state != "rejected" {
		t.Fatalf("settle receipt state=%q err=%v, want rejected", state, err)
	}
	wait2State, _, _ := waitDBState(t, ctx, conn, wait2)
	if wait2State != "void" {
		t.Fatalf("settled wait state=%s, want void", wait2State)
	}

	// Generic VoidWait converges the delivering receipt too.
	request3, wait3 := createWaitRequest(t, ctx, db, conn, "input-consistency-void", 532, "pi_cons_void",
		"tool_approval", `{"id":"pi_cons_void","kind":"tool_approval"}`)
	if _, err := db.ResolveTenantInput(ctx, domain.TenantInputParams{
		TenantID: request3.TenantID, RequestUUID: request3.ID, Target: "pi_cons_void",
		Kind: "approve", Payload: json.RawMessage(`{}`), IdempotencyKey: "cons-void",
		RequestHash: "hash-void", ResolvedBy: "test", Owner: "test-owner", Lease: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.VoidWait(ctx, wait3, "runtime"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT state FROM vela.request_input_receipts
		WHERE request_uuid=$1 AND idempotency_key='cons-void'`, request3.ID).Scan(&state); err != nil || state != "rejected" {
		t.Fatalf("void receipt state=%q err=%v, want rejected", state, err)
	}
}
