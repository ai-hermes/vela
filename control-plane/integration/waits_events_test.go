//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func doEventHTTP(t *testing.T, baseURL, token string, body any, headers map[string]string) (int, []byte) {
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
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/events", reader)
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

func createAdmittedRequestForAgent(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	tenantID string, agentID uuid.UUID, requestID string, submissionID int64) domain.Request {
	t.Helper()
	request, created, err := db.CreateRequest(ctx, tenantID, agentID, requestID, "default", "hello")
	if err != nil || !created {
		t.Fatalf("create request on agent %s: created=%v err=%v", agentID, created, err)
	}
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET status='admitted', actor_submission_id=$2 WHERE id=$1`,
		request.ID, submissionID); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	return current
}

func registerEventTestAgent(t *testing.T, ctx context.Context, db *store.Store, tenantID, name string) domain.Agent {
	t.Helper()
	reg := domain.Registration{
		Name: name, ClusterID: "substrate", Atespace: "vela-runtime",
		ActorName: "runtime-" + name, CredentialRef: "vela",
	}
	binding := domain.Binding{
		ClusterID: reg.ClusterID, Atespace: reg.Atespace, ActorName: reg.ActorName,
		ActorUID: "uid-" + name, HarnessID: "test:" + reg.Atespace + "/" + reg.ActorName,
		CredentialRef: reg.CredentialRef,
	}
	registered, err := db.RegisterAgent(ctx, tenantID, reg, binding)
	if err != nil {
		t.Fatalf("register agent %s: %v", name, err)
	}
	return registered.Agent
}

func observeEventWait(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	request domain.Request, pendingID, arguments string) domain.ObservationResult {
	t.Helper()
	return observeEventWaits(t, ctx, db, conn, request, map[string]string{pendingID: arguments})
}

func observeEventWaits(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn,
	request domain.Request, waits map[string]string) domain.ObservationResult {
	t.Helper()
	if request.ActorSubmissionID == nil {
		t.Fatal("request has no actor submission id")
	}
	inputs := make([]domain.PendingInput, 0, len(waits))
	for pendingID, arguments := range waits {
		inputs = append(inputs, domain.PendingInput{
			ID: pendingID, Kind: "event", Name: "wait_for_event",
			Arguments: json.RawMessage(arguments),
		})
	}
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: *request.ActorSubmissionID,
		IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted", PendingInputs: inputs,
	})
	if err != nil {
		t.Fatalf("observe event waits: %v", err)
	}
	if !result.Applied {
		t.Fatal("event observation was not applied")
	}
	return result
}

func insertDirectEventWait(t *testing.T, ctx context.Context, conn *pgx.Conn, request domain.Request,
	pendingID, route string, deadline time.Time) uuid.UUID {
	t.Helper()
	var submission int64
	if request.ActorSubmissionID != nil {
		submission = *request.ActorSubmissionID
	}
	var id uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, name,
		 display, route, state, deadline_at)
		VALUES ($1, $2, 'submission_input', $3, $4, $5, 'event', 'wait_for_event',
		 $6::jsonb, $7::jsonb, 'open', $8)
		RETURNING id`,
		request.TenantID, request.AgentID, request.ID, submission, pendingID,
		fmt.Sprintf(`{"id":%q,"kind":"event","name":"wait_for_event"}`, pendingID),
		route, deadline).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func decodeEventResponse(t *testing.T, body []byte) int {
	t.Helper()
	var response struct {
		Matched *int `json:"matched"`
	}
	if err := json.Unmarshal(body, &response); err != nil || response.Matched == nil {
		t.Fatalf("decode event response %s: %v", body, err)
	}
	return *response.Matched
}

func assertErrorJSON(t *testing.T, body []byte) {
	t.Helper()
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.Error == "" {
		t.Fatalf("error body is not JSON error: %s err=%v", body, err)
	}
}

func TestEventEndpointAuthValidationIsolationMatchingDeliveryAndSSE(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, logger)

	request1 := createAdmittedRequest(t, ctx, db, conn, "event-auth-1", 601)
	observeEventWaits(t, ctx, db, conn, request1, map[string]string{
		"pi_evt_auth": `{"source":"webhook","key":"ci:run:1"}`,
		"pi_evt_same": `{"source":"webhook","key":"ci:run:1"}`,
	})
	var route []byte
	if err := conn.QueryRow(ctx, `SELECT route FROM vela.request_waits WHERE request_uuid=$1 AND pending_id='pi_evt_auth'`, request1.ID).Scan(&route); err != nil {
		t.Fatal(err)
	}
	var routeMap map[string]any
	if err := json.Unmarshal(route, &routeMap); err != nil || routeMap["source"] != "webhook" || routeMap["key"] != "ci:run:1" {
		t.Fatalf("stored webhook route = %s err=%v", route, err)
	}

	if err := db.CreateTenant(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	otherKey, err := db.IssueKey(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}

	// Auth: no token, admin token, cross-tenant isolation.
	if status, body := doEventHTTP(t, server.URL, "", map[string]any{"key": "ci:run:1", "payload": map[string]any{}}, nil); status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated event status=%d body=%s", status, body)
	}
	if status, body := doEventHTTP(t, server.URL, adminToken, map[string]any{"key": "ci:run:1", "payload": map[string]any{}}, nil); status != http.StatusUnauthorized {
		t.Fatalf("admin token event status=%d body=%s", status, body)
	}
	if status, body := doEventHTTP(t, server.URL, otherKey.Key, map[string]any{"key": "ci:run:1", "payload": map[string]any{"ok": true}}, nil); status != http.StatusOK || decodeEventResponse(t, body) != 0 {
		t.Fatalf("cross-tenant event status=%d body=%s", status, body)
	}
	if state, _, _, _ := waitColumnsForTest(t, ctx, conn, mustWaitID(t, ctx, conn, request1.ID, "pi_evt_auth")); state.State != "open" {
		t.Fatalf("cross-tenant event resolved integration wait: %+v", state)
	}

	// Cookie session writes require CSRF.
	tenantCookie, tenantLogin := loginTenant(t, server.URL, testAPIToken)
	cookieOnly := map[string]string{"Cookie": authCookieHeader(tenantCookie)}
	cookieEvent := map[string]any{"key": "csrf:key", "payload": map[string]any{"ok": true}}
	res := authRequest(t, nil, http.MethodPost, server.URL+"/v1/events", cookieEvent, cookieOnly)
	if res.status != http.StatusForbidden {
		t.Fatalf("cookie event without CSRF status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, server.URL+"/v1/events", cookieEvent, map[string]string{
		"Cookie": authCookieHeader(tenantCookie), "X-CSRF-Token": "wrong",
	})
	if res.status != http.StatusForbidden {
		t.Fatalf("cookie event wrong CSRF status=%d body=%s", res.status, res.body)
	}
	res = authRequest(t, nil, http.MethodPost, server.URL+"/v1/events", cookieEvent, map[string]string{
		"Cookie": authCookieHeader(tenantCookie), "X-CSRF-Token": tenantLogin.CSRFToken,
	})
	if res.status != http.StatusOK || decodeEventResponse(t, res.body) != 0 {
		t.Fatalf("cookie event valid CSRF status=%d body=%s", res.status, res.body)
	}

	// Strict validation and payload/body caps.
	badBodies := []string{
		`{`,
		`null`,
		`[]`,
		`{"key":"k","payload":{},"extra":1}`,
		`{"key":"","payload":{}}`,
		`{"key":"   ","payload":{}}`,
		`{"key":"` + strings.Repeat("k", 201) + `","payload":{}}`,
		`{"key":"k"}`,
		`{"key":"k","payload":}`,
		`{"key":"k","payload":{}} {}`,
	}
	for _, bad := range badBodies {
		status, body := doEventHTTP(t, server.URL, testAPIToken, bad, nil)
		if status != http.StatusBadRequest {
			t.Fatalf("bad event body %q status=%d body=%s", bad, status, body)
		}
		assertErrorJSON(t, body)
	}
	serializedOversize := `{"key":"k","payload":"` + strings.Repeat("a", 65535) + `"}`
	if status, body := doEventHTTP(t, server.URL, testAPIToken, serializedOversize, nil); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("serialized oversize event status=%d body=%s", status, body)
	}
	bodyOversize := `{"key":"k","payload":"` + strings.Repeat("a", 72<<10) + `"}`
	if status, body := doEventHTTP(t, server.URL, testAPIToken, bodyOversize, nil); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("body oversize event status=%d body=%s", status, body)
	}

	// Match open webhook waits across requests and agents in the tenant.
	secondAgent := registerEventTestAgent(t, ctx, db, "integration", "events-agent-b")
	request2 := createAdmittedRequestForAgent(t, ctx, db, conn, "integration", secondAgent.ID, "event-auth-2", 602)
	observeEventWait(t, ctx, db, conn, request2, "pi_evt_b", `{"source":"webhook","key":"ci:run:1"}`)
	timerReq := createAdmittedRequest(t, ctx, db, conn, "event-timer-not-match", 603)
	observeEventWait(t, ctx, db, conn, timerReq, "pi_timer_not_match", fmt.Sprintf(`{"source":"timer","at":%d}`, time.Now().Add(time.Hour).UnixMilli()))

	oldUpdated := time.Now().Add(-time.Minute)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=$2 WHERE id=$1`, request1.ID, oldUpdated); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET updated_at=$2 WHERE id=$1`, request2.ID, oldUpdated); err != nil {
		t.Fatal(err)
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	response, lines := openEventsWithLastID(t, streamCtx, server.URL, request1.ID, "")
	defer response.Body.Close()
	initialID, initialFrame := readRequestFrame(t, lines, 3*time.Second)
	if initialFrame["waiting"] != true {
		t.Fatalf("initial SSE frame = %v", initialFrame)
	}

	logBuffer.Reset()
	const secret = "TOP_SECRET_EVENT_PAYLOAD"
	payload := map[string]any{"status": "passed", "secret": secret}
	status, body := doEventHTTP(t, server.URL, testAPIToken, map[string]any{"key": "ci:run:1", "payload": payload}, nil)
	if status != http.StatusOK || decodeEventResponse(t, body) != 3 {
		t.Fatalf("match event status=%d body=%s", status, body)
	}
	// Timer wait with another source must stay open.
	if timerState, _, _, _ := waitColumnsForTest(t, ctx, conn, mustWaitID(t, ctx, conn, timerReq.ID, "pi_timer_not_match")); timerState.State != "open" {
		t.Fatalf("timer wait matched webhook event: %+v", timerState)
	}

	for _, check := range []struct {
		request domain.Request
		pending string
	}{
		{request1, "pi_evt_auth"}, {request1, "pi_evt_same"}, {request2, "pi_evt_b"},
	} {
		waitID := mustWaitID(t, ctx, conn, check.request.ID, check.pending)
		row, _, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "resolved" || !row.ResolutionKind.Valid || row.ResolutionKind.String != "result" ||
			!row.ResolutionSource.Valid || row.ResolutionSource.String != "event" ||
			!nextAttempt.Valid || row.ClearedAt.Valid || len(row.Display) == 0 {
			t.Fatalf("resolved event wait %s = %+v next=%+v", check.pending, row, nextAttempt)
		}
		var resolution struct {
			Output map[string]any `json:"output"`
		}
		if err := json.Unmarshal(row.Resolution, &resolution); err != nil ||
			resolution.Output["status"] != "passed" || resolution.Output["secret"] != secret {
			t.Fatalf("event resolution = %s err=%v", row.Resolution, err)
		}
		var routeAfter map[string]any
		var routeRaw []byte
		if err := conn.QueryRow(ctx, `SELECT route FROM vela.request_waits WHERE id=$1`, waitID).Scan(&routeRaw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(routeRaw, &routeAfter); err != nil || routeAfter["source"] != "webhook" || routeAfter["key"] != "ci:run:1" {
			t.Fatalf("event wait route changed: %s", routeRaw)
		}
	}
	for _, request := range []domain.Request{request1, request2} {
		current, err := db.GetRequestByID(ctx, request.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !current.UpdatedAt.After(oldUpdated.Add(30 * time.Second)) {
			t.Fatalf("event resolution did not bump request updated_at: %v (old %v)", current.UpdatedAt, oldUpdated)
		}
	}

	resolvedID, resolvedFrame := readRequestFrame(t, lines, 3*time.Second)
	if resolvedID == initialID || resolvedFrame["waiting"] != false {
		t.Fatalf("event SSE frame id=%s payload=%v (initial=%s)", resolvedID, resolvedFrame, initialID)
	}
	if _, ok := resolvedFrame["pendingInputs"]; ok {
		t.Fatalf("resolved SSE frame still has pendingInputs: %v", resolvedFrame)
	}
	cancelStream()
	_ = response.Body.Close()

	// Repeated and unmatched events return matched 0 (not idempotency-keyed).
	if status, body := doEventHTTP(t, server.URL, testAPIToken, map[string]any{"key": "ci:run:1", "payload": payload}, nil); status != http.StatusOK || decodeEventResponse(t, body) != 0 {
		t.Fatalf("repeat event status=%d body=%s", status, body)
	}
	if status, body := doEventHTTP(t, server.URL, testAPIToken, map[string]any{"key": "missing:key", "payload": payload}, nil); status != http.StatusOK || decodeEventResponse(t, body) != 0 {
		t.Fatalf("unmatched event status=%d body=%s", status, body)
	}

	// Audit is safe and includes required fields, with no payload.
	logs := logBuffer.String()
	if strings.Contains(logs, secret) || strings.Contains(logs, "hello") {
		t.Fatalf("event audit leaked payload or prompt: %s", logs)
	}
	eventAudits := 0
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["audit_event"] != "request.input" || entry["source"] != "event" {
			continue
		}
		eventAudits++
		for _, key := range []string{"tenant_id", "agent_id", "request_id", "actor", "submission_id", "kind", "target", "input_id", "event_key"} {
			if _, ok := entry[key]; !ok {
				t.Fatalf("event audit missing %s: %v", key, entry)
			}
		}
		if entry["kind"] != "result" || entry["event_key"] != "ci:run:1" {
			t.Fatalf("event audit fields = %v", entry)
		}
	}
	if eventAudits != 3 {
		t.Fatalf("event audit count = %d, want 3: %s", eventAudits, logs)
	}

	// Deliver resolved event results to runtime as /input kind:"result".
	handler := worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), Batch: 20, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := runtime.calls()
	if len(calls) != 3 {
		t.Fatalf("runtime event input calls = %d, want 3", len(calls))
	}
	targets := map[string]bool{}
	for _, call := range calls {
		if call.Kind != "result" || !strings.Contains(string(call.Payload), secret) {
			t.Fatalf("runtime event input = %+v payload=%s", call, call.Payload)
		}
		targets[call.Target] = true
	}
	for _, pending := range []string{"pi_evt_auth", "pi_evt_same", "pi_evt_b"} {
		if !targets[pending] {
			t.Fatalf("runtime event inputs missing target %s: %+v", pending, calls)
		}
	}

	// Once runtime reports done, the request resumes and completes.
	runtime.setQuery(`{"status":"done","answerEntry":{"model":[]}}`, "done", nil)
	runCtx, cancelReconcile := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- (&worker.Reconciler{
			Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond,
			Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		}).Run(runCtx)
	}()
	go (&worker.Harvester{Store: db, Resolver: fixedResolver{runtime}, Interval: 10 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}).Run(runCtx)
	eventually(t, 5*time.Second, func() bool {
		current, err := db.GetRequestByID(ctx, request1.ID)
		return err == nil && current.Status == "completed"
	})
	cancelReconcile()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func mustWaitID(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID, pendingID string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := conn.QueryRow(ctx, `SELECT id FROM vela.request_waits WHERE request_uuid=$1 AND pending_id=$2`,
		requestID, pendingID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestEventTimerDeadlinesResolutionAuditDeliveryAndUnsupported(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)

	// Deadline = min(created + TTL, runtime expiresAt, at).
	t.Setenv("CONTROL_WAIT_TTL_EVENT", "720h")
	timerAt := time.Now().UTC().Add(5 * time.Minute).UnixMilli()
	reqAt := createAdmittedRequest(t, ctx, db, conn, "timer-min-at", 701)
	observeEventWait(t, ctx, db, conn, reqAt, "pi_t_at", fmt.Sprintf(`{"source":"timer","at":%d}`, timerAt))
	atWaitID := mustWaitID(t, ctx, conn, reqAt.ID, "pi_t_at")
	rowAt, _, _, _ := waitColumnsForTest(t, ctx, conn, atWaitID)
	if rowAt.DeadlineAt.UnixMilli() != timerAt {
		t.Fatalf("timer at deadline = %v want %v", rowAt.DeadlineAt, time.UnixMilli(timerAt))
	}
	var routeRaw []byte
	if err := conn.QueryRow(ctx, `SELECT route FROM vela.request_waits WHERE id=$1`, atWaitID).Scan(&routeRaw); err != nil {
		t.Fatal(err)
	}
	var routeMap map[string]any
	if err := json.Unmarshal(routeRaw, &routeMap); err != nil || routeMap["source"] != "timer" || int64(routeMap["at"].(float64)) != timerAt {
		t.Fatalf("timer route = %s err=%v", routeRaw, err)
	}

	expiresMs := time.Now().UTC().Add(2 * time.Minute).UnixMilli()
	laterAt := time.Now().UTC().Add(10 * time.Minute).UnixMilli()
	reqExpires := createAdmittedRequest(t, ctx, db, conn, "timer-min-expires", 702)
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: reqExpires.ID, SubmissionID: 702, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{
			ID: "pi_t_expires", Kind: "event", Name: "wait_for_event",
			Arguments: json.RawMessage(fmt.Sprintf(`{"source":"timer","at":%d}`, laterAt)),
			ExpiresAt: json.RawMessage(fmt.Sprintf(`%d`, expiresMs)),
		}},
	}); err != nil || !result.Applied {
		t.Fatalf("observe expires event: result=%+v err=%v", result, err)
	}
	expiresWaitID := mustWaitID(t, ctx, conn, reqExpires.ID, "pi_t_expires")
	rowExpires, _, _, _ := waitColumnsForTest(t, ctx, conn, expiresWaitID)
	if rowExpires.DeadlineAt.UnixMilli() != expiresMs {
		t.Fatalf("timer expiresAt deadline = %v want %v", rowExpires.DeadlineAt, time.UnixMilli(expiresMs))
	}

	t.Setenv("CONTROL_WAIT_TTL_EVENT", "1m")
	ttlAt := time.Now().UTC().Add(10 * time.Minute).UnixMilli()
	ttlStart := time.Now().UTC()
	reqTTL := createAdmittedRequest(t, ctx, db, conn, "timer-min-ttl", 703)
	observeEventWait(t, ctx, db, conn, reqTTL, "pi_t_ttl", fmt.Sprintf(`{"source":"timer","at":%d}`, ttlAt))
	rowTTL, _, _, _ := waitColumnsForTest(t, ctx, conn, mustWaitID(t, ctx, conn, reqTTL.ID, "pi_t_ttl"))
	if rowTTL.DeadlineAt.UnixMilli() >= ttlAt || rowTTL.DeadlineAt.Before(ttlStart.Add(50*time.Second)) ||
		rowTTL.DeadlineAt.After(ttlStart.Add(70*time.Second)) {
		t.Fatalf("timer TTL deadline = %v want ~now+1m (< at %v)", rowTTL.DeadlineAt, time.UnixMilli(ttlAt))
	}
	t.Setenv("CONTROL_WAIT_TTL_EVENT", "720h")

	// Timer earliest resolves result/source=timer with firedAt and audits source timer.
	pastAt := time.Now().UTC().Add(-time.Second).UnixMilli()
	reqFire := createAdmittedRequest(t, ctx, db, conn, "timer-fire", 704)
	observeEventWait(t, ctx, db, conn, reqFire, "pi_t_fire", fmt.Sprintf(`{"source":"timer","at":%d}`, pastAt))
	fireWaitID := mustWaitID(t, ctx, conn, reqFire.ID, "pi_t_fire")
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	scanner := &worker.WaitTimeoutScanner{Store: db, Logger: logger, Batch: 50}
	if err := scanner.Once(ctx); err != nil {
		t.Fatal(err)
	}
	fireRow, _, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, fireWaitID)
	if fireRow.State != "resolved" || fireRow.ResolutionKind.String != "result" ||
		fireRow.ResolutionSource.String != "timer" || !nextAttempt.Valid {
		t.Fatalf("timer fire wait = %+v next=%+v", fireRow, nextAttempt)
	}
	var fireResolution struct {
		Output struct {
			Source  string `json:"source"`
			FiredAt string `json:"firedAt"`
		} `json:"output"`
	}
	if err := json.Unmarshal(fireRow.Resolution, &fireResolution); err != nil ||
		fireResolution.Output.Source != "timer" || fireResolution.Output.FiredAt == "" {
		t.Fatalf("timer fire resolution = %s err=%v", fireRow.Resolution, err)
	}
	firedAt, err := time.Parse(time.RFC3339Nano, fireResolution.Output.FiredAt)
	if err != nil || firedAt.UnixMilli() != pastAt {
		t.Fatalf("firedAt = %q parsed=%v want ms=%d err=%v", fireResolution.Output.FiredAt, firedAt, pastAt, err)
	}
	fireLogs := logBuffer.String()
	if !strings.Contains(fireLogs, `"audit_event":"request.input"`) ||
		!strings.Contains(fireLogs, `"source":"timer"`) ||
		!strings.Contains(fireLogs, `"fired_at":"`+fireResolution.Output.FiredAt+`"`) ||
		strings.Contains(fireLogs, `"audit_event":"request.wait.expired"`) {
		t.Fatalf("timer fire audit invalid: %s", fireLogs)
	}

	// Tie: at == deadline_at must still resolve as timer, not expired.
	tieAt := time.Now().UTC().Add(-2 * time.Second).UnixMilli()
	reqTie := createAdmittedRequest(t, ctx, db, conn, "timer-tie", 705)
	tieWaitID := insertDirectEventWait(t, ctx, conn, reqTie, "pi_t_tie",
		fmt.Sprintf(`{"source":"timer","at":%d}`, tieAt), time.UnixMilli(tieAt).UTC())
	if err := (&worker.WaitTimeoutScanner{Store: db, Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), Batch: 50}).Once(ctx); err != nil {
		t.Fatal(err)
	}
	tieRow, _, _, _ := waitColumnsForTest(t, ctx, conn, tieWaitID)
	if tieRow.State != "resolved" || tieRow.ResolutionKind.String != "result" || tieRow.ResolutionSource.String != "timer" {
		t.Fatalf("timer tie wait = %+v", tieRow)
	}
	var tieResolution struct {
		Output struct {
			Source  string `json:"source"`
			FiredAt string `json:"firedAt"`
		} `json:"output"`
	}
	if err := json.Unmarshal(tieRow.Resolution, &tieResolution); err != nil || tieResolution.Output.Source != "timer" {
		t.Fatalf("timer tie resolution = %s err=%v", tieRow.Resolution, err)
	}
	if parsed, err := time.Parse(time.RFC3339Nano, tieResolution.Output.FiredAt); err != nil || parsed.UnixMilli() != tieAt {
		t.Fatalf("timer tie firedAt = %q err=%v", tieResolution.Output.FiredAt, err)
	}

	// TTL/expiresAt earlier than at resolves error(expired) source timeout.
	expiredExpiresMs := time.Now().UTC().Add(-time.Second).UnixMilli()
	reqExpiredExpires := createAdmittedRequest(t, ctx, db, conn, "timer-expired-expires", 706)
	if result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: reqExpiredExpires.ID, SubmissionID: 706, IssuedAt: dbClock(t, ctx, conn), RuntimeState: "interrupted",
		PendingInputs: []domain.PendingInput{{
			ID: "pi_t_expired_expires", Kind: "event", Name: "wait_for_event",
			Arguments: json.RawMessage(fmt.Sprintf(`{"source":"timer","at":%d}`, time.Now().Add(time.Hour).UnixMilli())),
			ExpiresAt: json.RawMessage(fmt.Sprintf(`%d`, expiredExpiresMs)),
		}},
	}); err != nil || !result.Applied {
		t.Fatalf("observe expired expires: result=%+v err=%v", result, err)
	}
	t.Setenv("CONTROL_WAIT_TTL_EVENT", "1ms")
	reqExpiredTTL := createAdmittedRequest(t, ctx, db, conn, "timer-expired-ttl", 707)
	observeEventWait(t, ctx, db, conn, reqExpiredTTL, "pi_t_expired_ttl",
		fmt.Sprintf(`{"source":"timer","at":%d}`, time.Now().Add(time.Hour).UnixMilli()))
	time.Sleep(10 * time.Millisecond)
	t.Setenv("CONTROL_WAIT_TTL_EVENT", "720h")
	if err := (&worker.WaitTimeoutScanner{Store: db, Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), Batch: 50}).Once(ctx); err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		request domain.Request
		pending string
	}{
		{reqExpiredExpires, "pi_t_expired_expires"}, {reqExpiredTTL, "pi_t_expired_ttl"},
	} {
		waitID := mustWaitID(t, ctx, conn, check.request.ID, check.pending)
		row, _, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "resolved" || row.ResolutionKind.String != "error" || row.ResolutionSource.String != "timeout" {
			t.Fatalf("expired timer wait %s = %+v", check.pending, row)
		}
		var payload struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(row.Resolution, &payload); err != nil || payload.Code != "expired" {
			t.Fatalf("expired timer resolution = %s err=%v", row.Resolution, err)
		}
	}

	// Unknown/invalid event source is resolved immediately as error(unsupported, source=runtime).
	reqUnsupported := createAdmittedRequest(t, ctx, db, conn, "event-unsupported", 708)
	unsupportedResult := observeEventWait(t, ctx, db, conn, reqUnsupported, "pi_evt_unsupported",
		`{"source":"cron","key":"x"}`)
	if len(unsupportedResult.Unsupported) != 1 || unsupportedResult.Unsupported[0].PendingID != "pi_evt_unsupported" {
		t.Fatalf("unsupported observation result = %+v", unsupportedResult)
	}
	unsupportedWaitID := mustWaitID(t, ctx, conn, reqUnsupported.ID, "pi_evt_unsupported")
	unsupportedRow, _, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, unsupportedWaitID)
	if unsupportedRow.State != "resolved" || unsupportedRow.ResolutionKind.String != "error" ||
		unsupportedRow.ResolutionSource.String != "runtime" || !nextAttempt.Valid {
		t.Fatalf("unsupported event wait = %+v next=%+v", unsupportedRow, nextAttempt)
	}
	var unsupportedResolution struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(unsupportedRow.Resolution, &unsupportedResolution); err != nil ||
		unsupportedResolution.Code != "unsupported" || unsupportedResolution.Message == "" {
		t.Fatalf("unsupported resolution = %s err=%v", unsupportedRow.Resolution, err)
	}
	reqInvalidArgs := createAdmittedRequest(t, ctx, db, conn, "event-invalid-args", 709)
	invalidResult := observeEventWait(t, ctx, db, conn, reqInvalidArgs, "pi_evt_invalid",
		`{"source":"webhook"}`)
	if len(invalidResult.Unsupported) != 1 {
		t.Fatalf("invalid event args not resolved: %+v", invalidResult)
	}

	// Deliver timer result and unsupported error to runtime through WaitDeliverer.
	runtime := &inputTestRuntime{}
	handler := worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), Batch: 20, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := runtime.calls()
	byTarget := map[string]string{}
	for _, call := range calls {
		byTarget[call.Target] = string(call.Payload)
		if call.Target == "pi_t_fire" && call.Kind != "result" {
			t.Fatalf("timer runtime input = %+v", call)
		}
		if call.Target == "pi_evt_unsupported" && call.Kind != "error" {
			t.Fatalf("unsupported runtime input = %+v", call)
		}
	}
	if payload, ok := byTarget["pi_t_fire"]; !ok {
		t.Fatalf("timer payload not delivered")
	} else {
		var delivered struct {
			Output struct {
				Source  string `json:"source"`
				FiredAt string `json:"firedAt"`
			} `json:"output"`
		}
		if err := json.Unmarshal([]byte(payload), &delivered); err != nil ||
			delivered.Output.Source != "timer" || delivered.Output.FiredAt != fireResolution.Output.FiredAt {
			t.Fatalf("timer delivered payload = %q err=%v", payload, err)
		}
	}
	if payload, ok := byTarget["pi_evt_unsupported"]; !ok {
		t.Fatalf("unsupported payload not delivered")
	} else {
		var delivered struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal([]byte(payload), &delivered); err != nil || delivered.Code != "unsupported" {
			t.Fatalf("unsupported delivered payload = %q err=%v", payload, err)
		}
	}
	fireAccepted, _, _, _ := waitColumnsForTest(t, ctx, conn, fireWaitID)
	if fireAccepted.State != "accepted" {
		t.Fatalf("timer wait after delivery = %+v", fireAccepted)
	}
	unsupportedAccepted, _, _, _ := waitColumnsForTest(t, ctx, conn, unsupportedWaitID)
	if unsupportedAccepted.State != "accepted" {
		t.Fatalf("unsupported wait after delivery = %+v", unsupportedAccepted)
	}
}

func TestEventVsTimeoutFirstWriterWinsRace(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &inputTestRuntime{}
	server := newInputTestServer(t, db, runtime, nil)

	for i := 0; i < 4; i++ {
		request := createAdmittedRequest(t, ctx, db, conn, fmt.Sprintf("event-race-%d", i), int64(800+i))
		key := fmt.Sprintf("race:key:%d", i)
		pending := fmt.Sprintf("pi_race_%d", i)
		observeEventWait(t, ctx, db, conn, request, pending, fmt.Sprintf(`{"source":"webhook","key":%q}`, key))
		waitID := mustWaitID(t, ctx, conn, request.ID, pending)
		if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
			SET deadline_at=clock_timestamp()-interval '1 minute' WHERE id=$1`, waitID); err != nil {
			t.Fatal(err)
		}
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
			status, body := doEventHTTP(t, server.URL, testAPIToken, map[string]any{"key": key, "payload": map[string]any{"i": i}}, nil)
			postCh <- postResult{status: status, body: body}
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
			if post.status != http.StatusOK {
				t.Fatalf("race %d event status=%d body=%s", i, post.status, post.body)
			}
			matched := decodeEventResponse(t, post.body)
			row, _, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
			if row.State != "resolved" || !row.ResolutionKind.Valid || !row.ResolutionSource.Valid {
				t.Fatalf("race %d wait = %+v", i, row)
			}
			switch matched {
			case 1:
				if row.ResolutionSource.String != "event" || row.ResolutionKind.String != "result" ||
					!strings.Contains(string(row.Resolution), fmt.Sprintf(`"i": %d`, i)) && !strings.Contains(string(row.Resolution), fmt.Sprintf(`"i":%d`, i)) {
					t.Fatalf("race %d event winner wait = %+v", i, row)
				}
				for _, expired := range timeout.expired {
					if expired.ID == waitID {
						t.Fatalf("race %d timeout reported wait after event won", i)
					}
				}
			case 0:
				if row.ResolutionSource.String != "timeout" || row.ResolutionKind.String != "error" {
					t.Fatalf("race %d timeout winner wait = %+v", i, row)
				}
			default:
				t.Fatalf("race %d matched=%d", i, matched)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("event vs timeout race deadlocked")
		}
	}
}
