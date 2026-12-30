//go:build integration

package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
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

type callbackReceiverCall struct {
	Header     http.Header
	Body       []byte
	ReceivedAt time.Time
}

type callbackReceiver struct {
	mu        sync.Mutex
	server    *httptest.Server
	status    int
	sleep     time.Duration
	calls     []callbackReceiverCall
	active    int
	maxActive int
}

func newCallbackReceiver(t *testing.T) *callbackReceiver {
	t.Helper()
	receiver := &callbackReceiver{status: http.StatusOK}
	receiver.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		receiver.mu.Lock()
		receiver.calls = append(receiver.calls, callbackReceiverCall{
			Header: r.Header.Clone(), Body: append([]byte(nil), body...), ReceivedAt: time.Now(),
		})
		status, sleep := receiver.status, receiver.sleep
		receiver.active++
		if receiver.active > receiver.maxActive {
			receiver.maxActive = receiver.active
		}
		receiver.mu.Unlock()
		if sleep > 0 {
			time.Sleep(sleep)
		}
		receiver.mu.Lock()
		receiver.active--
		receiver.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(receiver.server.Close)
	return receiver
}

func (r *callbackReceiver) configure(status int, sleep time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status, r.sleep = status, sleep
}

func (r *callbackReceiver) recorded() []callbackReceiverCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := make([]callbackReceiverCall, len(r.calls))
	for i, call := range r.calls {
		calls[i] = callbackReceiverCall{
			Header: call.Header.Clone(), Body: append([]byte(nil), call.Body...), ReceivedAt: call.ReceivedAt,
		}
	}
	return calls
}

func (r *callbackReceiver) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func (r *callbackReceiver) maxConcurrent() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxActive
}

func callbackReceiverHost(t *testing.T, rawURL string) string {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.Host
}

func createStoreCallbackEndpoint(t *testing.T, ctx context.Context, db *store.Store, ring *policy.KeyRing,
	rawURL, secret string, timeoutMS int, events []string) domain.CallbackEndpoint {
	return createStoreCallbackEndpointWithID(t, ctx, db, ring, uuid.New(), rawURL, secret, timeoutMS, events)
}

func createStoreCallbackEndpointWithID(t *testing.T, ctx context.Context, db *store.Store, ring *policy.KeyRing,
	id uuid.UUID, rawURL, secret string, timeoutMS int, events []string) domain.CallbackEndpoint {
	t.Helper()
	ciphertext, keyVersion, err := ring.Encrypt([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		events = callback.DefaultEvents()
	}
	endpoint, err := db.CreateCallbackEndpoint(ctx, domain.CallbackEndpoint{
		ID: id, TenantID: "integration", URL: rawURL, Enabled: true,
		Events: events, TimeoutMS: timeoutMS, SecretCiphertext: ciphertext,
		SecretKeyVersion: keyVersion, HasSecret: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return endpoint
}

// insertCallbackDeliveryState writes an outbox row directly with a controlled
// status/lease for claim-selection tests. leaseActive only applies to
// 'delivering' rows (an active in-flight lease); the row is always due
// (next_attempt_at in the past) and never records a trigger outbox write.
func insertCallbackDeliveryState(t *testing.T, ctx context.Context, conn *pgx.Conn,
	endpointID, requestID uuid.UUID, status string, leaseActive bool) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	err := conn.QueryRow(ctx, `INSERT INTO vela.callback_deliveries
		(tenant_id, endpoint_id, request_id, event, dedupe_key, payload, status, next_attempt_at, lease_until)
		VALUES ('integration', $1, $2, 'request.failed', $3, '{}', $4,
		        clock_timestamp() - interval '1 second',
		        CASE WHEN $5 THEN clock_timestamp() + interval '1 hour' ELSE NULL END)
		RETURNING id`,
		endpointID, requestID, uuid.NewString(), status, leaseActive).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func insertCallbackDeliveryStateAt(t *testing.T, ctx context.Context, conn *pgx.Conn,
	endpointID, requestID uuid.UUID, status string, leaseActive bool, dueAt time.Time) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	err := conn.QueryRow(ctx, `INSERT INTO vela.callback_deliveries
		(tenant_id, endpoint_id, request_id, event, dedupe_key, payload, status, next_attempt_at, lease_until)
		VALUES ('integration', $1, $2, 'request.failed', $3, '{}', $4, $6,
		        CASE WHEN $5 THEN clock_timestamp() + interval '1 hour' ELSE NULL END)
		RETURNING id`,
		endpointID, requestID, uuid.NewString(), status, leaseActive, dueAt).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func createCallbackTestRequest(t *testing.T, ctx context.Context, db *store.Store, requestID, prompt, callbackURL string) domain.Request {
	t.Helper()
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequestWithCallbackEndpoint(
		ctx, "integration", agentID, requestID, "default", prompt, &callbackURL)
	if err != nil || !created {
		t.Fatalf("create callback request: created=%v err=%v", created, err)
	}
	return request
}

func admitCallbackTestRequest(t *testing.T, ctx context.Context, conn *pgx.Conn, id uuid.UUID, submissionID int64) {
	t.Helper()
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET status='admitted', actor_submission_id=$2 WHERE id=$1`, id, submissionID); err != nil {
		t.Fatal(err)
	}
}

type callbackDeliveryRow struct {
	ID             uuid.UUID
	TenantID       string
	EndpointID     uuid.NullUUID
	RequestID      uuid.UUID
	Event          string
	DedupeKey      string
	Payload        []byte
	Status         string
	Attempts       int32
	NextAttemptAt  pgtype.Timestamptz
	LeaseUntil     pgtype.Timestamptz
	LastError      pgtype.Text
	LastStatusCode pgtype.Int4
	CreatedAt      pgtype.Timestamptz
	DeliveredAt    pgtype.Timestamptz
	DeadAt         pgtype.Timestamptz
}

const callbackDeliverySelect = `SELECT id, tenant_id, endpoint_id, request_id, event, dedupe_key,
	payload, status, attempts, next_attempt_at, lease_until, last_error,
	last_status_code, created_at, delivered_at, dead_at
	FROM vela.callback_deliveries`

func scanCallbackDeliveryRow(row interface{ Scan(...any) error }) (callbackDeliveryRow, error) {
	var item callbackDeliveryRow
	err := row.Scan(&item.ID, &item.TenantID, &item.EndpointID, &item.RequestID,
		&item.Event, &item.DedupeKey, &item.Payload, &item.Status, &item.Attempts,
		&item.NextAttemptAt, &item.LeaseUntil, &item.LastError, &item.LastStatusCode,
		&item.CreatedAt, &item.DeliveredAt, &item.DeadAt)
	return item, err
}

func listCallbackDeliveryRows(t *testing.T, ctx context.Context, conn *pgx.Conn, requestID uuid.UUID) []callbackDeliveryRow {
	t.Helper()
	rows, err := conn.Query(ctx, callbackDeliverySelect+` WHERE request_id=$1 ORDER BY created_at, id`, requestID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	items := []callbackDeliveryRow{}
	for rows.Next() {
		item, err := scanCallbackDeliveryRow(rows)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return items
}

func loadCallbackDeliveryRow(t *testing.T, ctx context.Context, conn *pgx.Conn, id uuid.UUID) callbackDeliveryRow {
	t.Helper()
	item, err := scanCallbackDeliveryRow(conn.QueryRow(ctx, callbackDeliverySelect+` WHERE id=$1`, id))
	if err != nil {
		t.Fatal(err)
	}
	return item
}

func newCallbackDeliverer(db *store.Store, ring *policy.KeyRing, receiver *callbackReceiver,
	allowlist []string, log *slog.Logger) *worker.CallbackDeliverer {
	return &worker.CallbackDeliverer{
		Store: db, KeyRing: ring, Logger: log,
		HTTPClient: callbackReceiverClientNoError(receiver, allowlist),
	}
}

func callbackReceiverClientNoError(receiver *callbackReceiver, allowlist []string) *http.Client {
	pool := x509.NewCertPool()
	pool.AddCert(receiver.server.Certificate())
	return callback.NewHTTPClientWithTLSConfig(allowlist, &tls.Config{
		RootCAs: pool, MinVersion: tls.VersionTLS12,
	})
}

func parseCallbackBody(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode callback body: %v raw=%s", err, raw)
	}
	return decoded
}

func TestCallbackOutboxWritesInTriggerTransactionsAndPayloadSafety(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "OUTBOX_SECRET", 2000, nil)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}

	// Completed request: outbox row written in the settle transaction.
	completed := createCallbackTestRequest(t, ctx, db, "cb-completed", "PROMPT_COMPLETE_SECRET", receiver.server.URL)
	admitCallbackTestRequest(t, ctx, conn, completed.ID, 501)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: completed.ID, Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":"RESULT_COMPLETE_SECRET","detail":"DETAIL_SECRET"}`),
	}); err != nil {
		t.Fatal(err)
	}
	rows := listCallbackDeliveryRows(t, ctx, conn, completed.ID)
	if len(rows) != 1 || rows[0].Event != callback.EventCompleted || rows[0].Status != "pending" ||
		rows[0].Attempts != 0 || rows[0].EndpointID.UUID != endpoint.ID || !rows[0].EndpointID.Valid {
		t.Fatalf("completed deliverables = %+v", rows)
	}
	payloadText := string(rows[0].Payload)
	for _, forbidden := range []string{
		"PROMPT_COMPLETE_SECRET", "RESULT_COMPLETE_SECRET", "DETAIL_SECRET",
		`"prompt"`, "promptPreview", `"result"`, `"pendingInputs"`, `"arguments"`,
	} {
		if strings.Contains(payloadText, forbidden) {
			t.Fatalf("completed payload leaked %q: %s", forbidden, payloadText)
		}
	}
	payload := parseCallbackBody(t, rows[0].Payload)
	if payload["id"] != rows[0].ID.String() || payload["event"] != callback.EventCompleted ||
		payload["attempt"] != float64(1) {
		t.Fatalf("completed payload header fields = %v", payload)
	}
	requestPayload := payload["request"].(map[string]any)
	if requestPayload["id"] != completed.ID.String() || requestPayload["status"] != "completed" ||
		requestPayload["callbackUrl"] != receiver.server.URL || requestPayload["waiting"] != false {
		t.Fatalf("completed payload request = %v", requestPayload)
	}
	var updatedAt time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, completed.ID).Scan(&updatedAt); err != nil {
		t.Fatal(err)
	}
	occurredAt, err := time.Parse(time.RFC3339Nano, payload["occurredAt"].(string))
	if err != nil || !occurredAt.Equal(updatedAt) {
		t.Fatalf("occurredAt=%v err=%v want request updated_at=%v", payload["occurredAt"], err, updatedAt)
	}

	// Failed (queued) request triggers request.failed.
	failedPrompt := "PROMPT_FAILED_SECRET"
	failed := createCallbackTestRequest(t, ctx, db, "cb-failed", failedPrompt, receiver.server.URL)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: failed.ID, Status: "failed",
		Result:    json.RawMessage(`{"status":"actor_failed","reason":"RESULT_FAILED_SECRET"}`),
		LastError: "boom",
	}); err != nil {
		t.Fatal(err)
	}
	failedRows := listCallbackDeliveryRows(t, ctx, conn, failed.ID)
	if len(failedRows) != 1 || failedRows[0].Event != callback.EventFailed || failedRows[0].Status != "pending" {
		t.Fatalf("failed deliverables = %+v", failedRows)
	}
	if strings.Contains(string(failedRows[0].Payload), "PROMPT_FAILED_SECRET") ||
		strings.Contains(string(failedRows[0].Payload), "RESULT_FAILED_SECRET") {
		t.Fatalf("failed payload leaked prompt/result: %s", failedRows[0].Payload)
	}

	// Cancel settle path uses the same terminal outbox write.
	cancelled := createCallbackTestRequest(t, ctx, db, "cb-cancelled", "PROMPT_CANCEL_SECRET", receiver.server.URL)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='tenant_cancel' WHERE id=$1`, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	settled, err := db.SettleQueuedCancellations(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	foundCancel := false
	for _, item := range settled {
		if item.ID == cancelled.ID {
			foundCancel = true
		}
	}
	if !foundCancel {
		t.Fatalf("queued cancellation did not settle target request: %+v", settled)
	}
	cancelledRows := listCallbackDeliveryRows(t, ctx, conn, cancelled.ID)
	if len(cancelledRows) != 1 || cancelledRows[0].Event != callback.EventFailed {
		t.Fatalf("cancelled deliverables = %+v", cancelledRows)
	}

	// Child/subagent requests never inherit or emit callbacks.
	parent := createCallbackTestRequest(t, ctx, db, "cb-child-parent", "parent prompt", receiver.server.URL)
	admitCallbackTestRequest(t, ctx, conn, parent.ID, 502)
	parent, err = db.GetRequestByID(ctx, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	parentWait := insertSubmissionWait(t, ctx, conn, parent, "child-wait", "subagent_call",
		`{"id":"child-wait","kind":"subagent_call","name":"call_agent"}`, time.Now().Add(time.Hour))
	childID := insertSubagentChild(t, ctx, conn, parent, "cb-child", parentWait, "queued", 0, false)
	var childEndpoint uuid.NullUUID
	if err := conn.QueryRow(ctx, `SELECT callback_endpoint_id FROM vela.agent_requests WHERE id=$1`, childID).Scan(&childEndpoint); err != nil {
		t.Fatal(err)
	}
	if childEndpoint.Valid {
		t.Fatalf("child inherited callback endpoint %s", childEndpoint.UUID)
	}
	// Even if the linkage were somehow present, origin=subagent suppresses events.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET callback_endpoint_id=$2 WHERE id=$1`, childID, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: childID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	if childRows := listCallbackDeliveryRows(t, ctx, conn, childID); len(childRows) != 0 {
		t.Fatalf("child emitted callback deliveries: %+v", childRows)
	}

	// Waiting events only for newly opened human-actionable waits.
	waitingRequest := createCallbackTestRequest(t, ctx, db, "cb-waiting", "PROMPT_WAIT_SECRET", receiver.server.URL)
	admitCallbackTestRequest(t, ctx, conn, waitingRequest.ID, 503)
	issuedAt := dbClock(t, ctx, conn)
	observation := domain.RequestObservation{
		RequestID: waitingRequest.ID, SubmissionID: 503, IssuedAt: issuedAt,
		RuntimeState: "waiting",
		PendingInputs: []domain.PendingInput{
			{ID: "pi-a", Kind: "tool_approval", Name: "bash", Summary: "approve bash",
				Arguments: json.RawMessage(`{"command":"ARG_SECRET_A"}`)},
			{ID: "tr_r", Kind: "tool_recovery", CallID: "r", Name: "bash", Summary: "recover bash",
				Arguments: json.RawMessage(`{"command":"ARG_SECRET_R"}`)},
			{ID: "pi-c", Kind: "clarification", Summary: "which one?",
				Arguments: json.RawMessage(`{"q":"ARG_SECRET_C"}`)},
			{ID: "pi-x", Kind: "custom", Name: "form", Summary: "fill form",
				Arguments: json.RawMessage(`{"x":"ARG_SECRET_X"}`)},
			{ID: "pi-s", Kind: "subagent_call", Name: "call_agent",
				Arguments: json.RawMessage(`{}`)},
			{ID: "pi-e", Kind: "event", Name: "timer",
				Arguments: json.RawMessage(`{"source":"webhook","key":"event-key"}`)},
		},
	}
	observed, err := db.ObserveRequest(ctx, observation)
	if err != nil || !observed.Applied {
		t.Fatalf("observe waits applied=%v err=%v", observed.Applied, err)
	}
	waitingRows := listCallbackDeliveryRows(t, ctx, conn, waitingRequest.ID)
	if len(waitingRows) != 4 {
		t.Fatalf("waiting deliveries = %d, want 4: %+v", len(waitingRows), waitingRows)
	}
	gotPending := map[string]bool{}
	for _, row := range waitingRows {
		if row.Event != callback.EventWaiting || row.Status != "pending" {
			t.Fatalf("waiting row = %+v", row)
		}
		rawText := string(row.Payload)
		for _, forbidden := range []string{
			"PROMPT_WAIT_SECRET", "ARG_SECRET_A", "ARG_SECRET_R", "ARG_SECRET_C", "ARG_SECRET_X",
			`"arguments"`, `"prompt"`, `"result"`,
		} {
			if strings.Contains(rawText, forbidden) {
				t.Fatalf("waiting payload leaked %q: %s", forbidden, rawText)
			}
		}
		payload := parseCallbackBody(t, row.Payload)
		pending := payload["pendingInput"].(map[string]any)
		id := pending["id"].(string)
		gotPending[id] = true
		if pending["kind"] == "" || pending["deadlineAt"] == "" || pending["name"] == nil || pending["summary"] == nil {
			t.Fatalf("pendingInput summary incomplete: %v", pending)
		}
		if id == "tr_r" && pending["kind"] != "tool_recovery" {
			t.Fatalf("recovery pending kind = %v", pending["kind"])
		}
		requestPayload := payload["request"].(map[string]any)
		if requestPayload["waiting"] != true || requestPayload["status"] != "admitted" {
			t.Fatalf("waiting request payload = %v", requestPayload)
		}
	}
	if len(gotPending) != 4 || !gotPending["pi-a"] || !gotPending["tr_r"] || !gotPending["pi-c"] || !gotPending["pi-x"] {
		t.Fatalf("waiting pending ids = %v", gotPending)
	}

	// Re-observing the same waits does not duplicate deliveries (dedupe).
	observation.IssuedAt = dbClock(t, ctx, conn)
	if _, err := db.ObserveRequest(ctx, observation); err != nil {
		t.Fatal(err)
	}
	if rows := listCallbackDeliveryRows(t, ctx, conn, waitingRequest.ID); len(rows) != 4 {
		t.Fatalf("re-observation duplicated waiting deliveries: %d", len(rows))
	}

	// Q12: a wait reopened after runtime rejection must not emit again.
	waitA, err := getWaitByPending(t, ctx, conn, waitingRequest.ID, "pi-a")
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := db.ResolveTenantInput(ctx, domain.TenantInputParams{
		TenantID: "integration", RequestUUID: waitingRequest.ID, Target: "pi-a", Kind: "approve",
		Payload: json.RawMessage(`{"kind":"approve"}`), IdempotencyKey: "q12-key",
		RequestHash: "q12-hash", ResolvedBy: "user-1", Owner: "test", Lease: time.Minute,
	})
	if err != nil || resolved.Claim == nil {
		t.Fatalf("resolve q12 wait claim=%+v err=%v", resolved.Claim, err)
	}
	reopened, err := db.ReopenWaitUserInput(ctx, waitA.ID, resolved.Claim.ClaimGen, http.StatusBadRequest, "bad shape")
	if err != nil || !reopened {
		t.Fatalf("reopen q12 wait = %v err=%v", reopened, err)
	}
	observation.IssuedAt = dbClock(t, ctx, conn)
	if _, err := db.ObserveRequest(ctx, observation); err != nil {
		t.Fatal(err)
	}
	if rows := listCallbackDeliveryRows(t, ctx, conn, waitingRequest.ID); len(rows) != 4 {
		t.Fatalf("Q12 reopen emitted a duplicate waiting delivery: %d", len(rows))
	}

	// A policy_decision wait is not human-actionable for request.waiting.
	hookID := uuid.New()
	if _, err := db.CreatePolicyDecision(ctx, domain.PolicyDecisionCreateParams{
		TenantID: "integration", AgentID: agentID, RequestUUID: waitingRequest.ID,
		Action: domain.PolicyAction{
			ID: uuid.NewString(), Event: "request.input", HookID: &hookID, Kind: "approve",
			Target: "pi-a", HasTarget: true, Payload: json.RawMessage(`{"kind":"approve"}`),
			IdempotencyKey: "policy-q", RequestHash: "policy-hash",
		},
		DeadlineAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if rows := listCallbackDeliveryRows(t, ctx, conn, waitingRequest.ID); len(rows) != 4 {
		t.Fatalf("policy wait emitted request.waiting: %d", len(rows))
	}
	_ = logger
}

func TestCallbackDeliverySuccessSigningAndNetguard(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	host := callbackReceiverHost(t, receiver.server.URL)
	secret := "DELIVERY_SIGNING_SECRET"
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, secret, 2000, nil)
	request := createCallbackTestRequest(t, ctx, db, "cb-success", "PROMPT_SECRET", receiver.server.URL)
	admitCallbackTestRequest(t, ctx, conn, request.ID, 601)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed",
		Result: json.RawMessage(`{"status":"done","answer":"ANSWER_SECRET"}`),
	}); err != nil {
		t.Fatal(err)
	}
	row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]

	// Loopback is blocked unless allowlisted; netguard is never bypassed.
	blockedDeliverer := newCallbackDeliverer(db, ring, receiver, nil, logger)
	if err := blockedDeliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if receiver.callCount() != 0 {
		t.Fatalf("blocked callback reached receiver %d times", receiver.callCount())
	}
	row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
	if row.Status != "pending" || row.Attempts != 1 || row.LastError.String != "blocked" ||
		row.LastStatusCode.Valid || !row.NextAttemptAt.Valid {
		t.Fatalf("blocked retry row = %+v", row)
	}
	var delaySeconds float64
	if err := conn.QueryRow(ctx, `SELECT extract(epoch FROM next_attempt_at - clock_timestamp())
		FROM vela.callback_deliveries WHERE id=$1`, row.ID).Scan(&delaySeconds); err != nil {
		t.Fatal(err)
	}
	if delaySeconds < 50 || delaySeconds > 70 {
		t.Fatalf("first retry delay = %v seconds, want ~60 with jitter", delaySeconds)
	}

	// Allowlisted host delivers; attempt is now 2 after one failed attempt.
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
		SET next_attempt_at=clock_timestamp() WHERE id=$1`, row.ID); err != nil {
		t.Fatal(err)
	}
	deliverer := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if receiver.callCount() != 1 {
		t.Fatalf("delivered callback calls = %d, want 1", receiver.callCount())
	}
	call := receiver.recorded()[0]
	if call.Header.Get(callback.EventHeader) != callback.EventCompleted ||
		call.Header.Get(callback.DeliveryHeader) != row.ID.String() ||
		call.Header.Get(callback.EndpointIDHeader) != endpoint.ID.String() ||
		call.Header.Get(callback.TimestampHeader) == "" ||
		!callback.VerifySignature([]byte(secret), call.Header.Get(callback.TimestampHeader), call.Body,
			call.Header.Get(callback.SignatureHeader)) {
		t.Fatalf("callback headers/signature invalid: %v body=%s", call.Header, call.Body)
	}
	body := parseCallbackBody(t, call.Body)
	if body["attempt"] != float64(2) || body["id"] != row.ID.String() || body["event"] != callback.EventCompleted {
		t.Fatalf("delivered body = %s", call.Body)
	}
	if strings.Contains(string(call.Body), "PROMPT_SECRET") || strings.Contains(string(call.Body), "ANSWER_SECRET") {
		t.Fatalf("delivered body leaked prompt/result: %s", call.Body)
	}
	row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
	if row.Status != "delivered" || row.Attempts != 2 || !row.DeliveredAt.Valid ||
		!row.LastStatusCode.Valid || row.LastStatusCode.Int32 != 200 || row.LastError.Valid || row.LeaseUntil.Valid {
		t.Fatalf("delivered row = %+v", row)
	}

	// A fresh delivery succeeds on attempt 1.
	second := createCallbackTestRequest(t, ctx, db, "cb-success-2", "SECOND_PROMPT", receiver.server.URL)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: second.ID, Status: "failed", LastError: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := receiver.recorded()
	if len(calls) != 2 {
		t.Fatalf("receiver calls = %d, want 2", len(calls))
	}
	secondBody := parseCallbackBody(t, calls[1].Body)
	if secondBody["attempt"] != float64(1) {
		t.Fatalf("fresh delivery attempt = %v", secondBody["attempt"])
	}
	if !callback.VerifySignature([]byte(secret), calls[1].Header.Get(callback.TimestampHeader),
		calls[1].Body, calls[1].Header.Get(callback.SignatureHeader)) {
		t.Fatalf("fresh delivery signature invalid")
	}
	secondRows := listCallbackDeliveryRows(t, ctx, conn, second.ID)
	if len(secondRows) != 1 || secondRows[0].Status != "delivered" || secondRows[0].Attempts != 1 {
		t.Fatalf("fresh delivered row = %+v", secondRows)
	}
	// Gauge reflects zero non-terminal outbox rows after delivery.
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(metrics.Default().CallbackOutboxPending); got != 0 {
		t.Fatalf("callback_outbox_pending = %v, want 0", got)
	}
}

func TestCallbackDeliveryRetryBackoffAttemptsAndMaxDead(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	receiver.configure(http.StatusInternalServerError, 0)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	host := callbackReceiverHost(t, receiver.server.URL)
	secret := "RETRY_SECRET"
	createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, secret, 1000, nil)
	request := createCallbackTestRequest(t, ctx, db, "cb-retry", "PROMPT_RETRY", receiver.server.URL)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]
	deliverer := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
	deliverer.Rand = func() float64 { return 0.5 } // zero jitter

	expectedDelays := []float64{60, 300, 1800, 7200, 21600, 43200}
	var firstBody map[string]any
	var firstTimestamp int64
	for attempt := 1; attempt <= 7; attempt++ {
		if attempt > 1 {
			if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
				SET next_attempt_at=clock_timestamp() WHERE id=$1`, row.ID); err != nil {
				t.Fatal(err)
			}
		}
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		calls := receiver.recorded()
		if len(calls) != attempt {
			t.Fatalf("attempt %d receiver calls = %d", attempt, len(calls))
		}
		call := calls[attempt-1]
		if !callback.VerifySignature([]byte(secret), call.Header.Get(callback.TimestampHeader),
			call.Body, call.Header.Get(callback.SignatureHeader)) {
			t.Fatalf("attempt %d signature invalid", attempt)
		}
		body := parseCallbackBody(t, call.Body)
		if body["attempt"] != float64(attempt) {
			t.Fatalf("attempt %d body attempt = %v", attempt, body["attempt"])
		}
		if attempt == 1 {
			firstBody = body
			firstTimestamp = parseUnixHeader(t, call.Header.Get(callback.TimestampHeader))
			// Force the next attempt into a new Unix second so the fresh
			// timestamp is observably different.
			target := time.Unix(firstTimestamp+1, 0)
			if wait := time.Until(target); wait > 0 {
				time.Sleep(wait + 20*time.Millisecond)
			}
		} else if attempt == 2 {
			secondTimestamp := parseUnixHeader(t, call.Header.Get(callback.TimestampHeader))
			if secondTimestamp <= firstTimestamp {
				t.Fatalf("retry timestamp not fresh: first=%d second=%d", firstTimestamp, secondTimestamp)
			}
			secondBody := parseCallbackBody(t, call.Body)
			delete(firstBody, "attempt")
			delete(secondBody, "attempt")
			if !reflect.DeepEqual(firstBody, secondBody) {
				t.Fatalf("retry body changed beyond attempt: first=%v second=%v", firstBody, secondBody)
			}
		}
		row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
		if attempt < 7 {
			if row.Status != "pending" || row.Attempts != int32(attempt) ||
				row.LastError.String != "http_status" || !row.LastStatusCode.Valid ||
				row.LastStatusCode.Int32 != 500 || row.DeadAt.Valid || row.DeliveredAt.Valid {
				t.Fatalf("attempt %d failed row = %+v", attempt, row)
			}
			var delaySeconds float64
			if err := conn.QueryRow(ctx, `SELECT extract(epoch FROM next_attempt_at - clock_timestamp())
				FROM vela.callback_deliveries WHERE id=$1`, row.ID).Scan(&delaySeconds); err != nil {
				t.Fatal(err)
			}
			want := expectedDelays[attempt-1]
			if delaySeconds < want-3 || delaySeconds > want+3 {
				t.Fatalf("attempt %d delay = %v sec, want ~%v", attempt, delaySeconds, want)
			}
		} else {
			if row.Status != "dead" || row.Attempts != 7 || !row.DeadAt.Valid ||
				row.LastError.String != "http_status" || !row.LastStatusCode.Valid ||
				row.LastStatusCode.Int32 != 500 || row.LeaseUntil.Valid {
				t.Fatalf("max-attempt dead row = %+v", row)
			}
		}
	}
	// Dead rows are not claimed again even if made due.
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries SET next_attempt_at=clock_timestamp() WHERE id=$1`, row.ID); err != nil {
		t.Fatal(err)
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if receiver.callCount() != 7 {
		t.Fatalf("dead row redelivered: calls=%d", receiver.callCount())
	}
}

func parseUnixHeader(t *testing.T, raw string) int64 {
	t.Helper()
	if raw == "" {
		t.Fatal("missing Unix timestamp header")
	}
	var value int64
	if _, err := fmt.Sscanf(raw, "%d", &value); err != nil {
		t.Fatalf("parse timestamp %q: %v", raw, err)
	}
	return value
}

func TestCallbackDeliveryImmediateDeadStatesAndSecretUnavailable(t *testing.T) {
	t.Run("http_410_gone", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		receiver.configure(http.StatusGone, 0)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		host := callbackReceiverHost(t, receiver.server.URL)
		createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "GONE_SECRET", 1000, nil)
		request := createCallbackTestRequest(t, ctx, db, "cb-gone", "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
		beforeDead := testutil.ToFloat64(metrics.Default().CallbackDeadTotal)
		deliverer := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]
		if row.Status != "dead" || row.Attempts != 1 || !row.DeadAt.Valid ||
			row.LastError.String != "gone" || !row.LastStatusCode.Valid ||
			row.LastStatusCode.Int32 != 410 || row.LeaseUntil.Valid {
			t.Fatalf("410 row = %+v", row)
		}
		if got := testutil.ToFloat64(metrics.Default().CallbackDeadTotal); got != beforeDead+1 {
			t.Fatalf("callback_dead_total = %v, want %v", got, beforeDead+1)
		}
	})

	t.Run("endpoint_disabled", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "DISABLED_SECRET", 1000, nil)
		request := createCallbackTestRequest(t, ctx, db, "cb-disabled", "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_endpoints SET enabled=false WHERE id=$1`, endpoint.ID); err != nil {
			t.Fatal(err)
		}
		deliverer := newCallbackDeliverer(db, ring, receiver, []string{callbackReceiverHost(t, receiver.server.URL)}, logger)
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]
		if row.Status != "dead" || row.Attempts != 1 || row.LastError.String != "endpoint_disabled" ||
			row.LastStatusCode.Valid || !row.DeadAt.Valid || receiver.callCount() != 0 {
			t.Fatalf("disabled row = %+v calls=%d", row, receiver.callCount())
		}
	})

	t.Run("endpoint_deleted", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "DELETED_SECRET", 1000, nil)
		request := createCallbackTestRequest(t, ctx, db, "cb-deleted", "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
		if err := db.DeleteCallbackEndpoint(ctx, "integration", endpoint.ID); err != nil {
			t.Fatal(err)
		}
		row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]
		if row.EndpointID.Valid {
			t.Fatalf("endpoint_id not cleared on delete: %+v", row.EndpointID)
		}
		deliverer := newCallbackDeliverer(db, ring, receiver, []string{callbackReceiverHost(t, receiver.server.URL)}, logger)
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
		if row.Status != "dead" || row.Attempts != 1 || row.LastError.String != "endpoint_deleted" ||
			row.LastStatusCode.Valid || !row.DeadAt.Valid || receiver.callCount() != 0 {
			t.Fatalf("deleted row = %+v calls=%d", row, receiver.callCount())
		}
	})

	t.Run("secret_unavailable_retry_and_recovery", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		host := callbackReceiverHost(t, receiver.server.URL)
		createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "SECRET_UNAVAILABLE", 1000, nil)
		request := createCallbackTestRequest(t, ctx, db, "cb-secret", "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
		row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]
		noKey := newCallbackDeliverer(db, nil, receiver, []string{host}, logger)
		if err := noKey.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
		if row.Status != "pending" || row.Attempts != 1 || row.LastError.String != "secret_unavailable" ||
			row.LastStatusCode.Valid || !row.NextAttemptAt.Valid || receiver.callCount() != 0 {
			t.Fatalf("secret_unavailable row = %+v", row)
		}
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
			SET next_attempt_at=clock_timestamp() WHERE id=$1`, row.ID); err != nil {
			t.Fatal(err)
		}
		withKey := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
		if err := withKey.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row = loadCallbackDeliveryRow(t, ctx, conn, row.ID)
		if row.Status != "delivered" || row.Attempts != 2 || !row.DeliveredAt.Valid || receiver.callCount() != 1 {
			t.Fatalf("recovered row = %+v calls=%d", row, receiver.callCount())
		}
	})
}

func TestCallbackLeaseFenceMultiWorkerConcurrencyAndCleanup(t *testing.T) {
	t.Run("lease_fence_and_multi_worker_claim", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "LEASE_SECRET", 1000, nil)
		requests := make([]domain.Request, 0, 5)
		for i := 0; i < 5; i++ {
			request := createCallbackTestRequest(t, ctx, db, "cb-lease-"+uuid.NewString(), "prompt", receiver.server.URL)
			if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
				t.Fatal(err)
			}
			requests = append(requests, request)
		}
		firstID := listCallbackDeliveryRows(t, ctx, conn, requests[0].ID)[0].ID
		claimRes, err := db.ClaimDueCallbackDeliveries(ctx, 10, 4, 7)
		if err != nil || len(claimRes.Deliveries) == 0 {
			t.Fatalf("initial claim len=%d err=%v", len(claimRes.Deliveries), err)
		}
		var claim domain.CallbackDeliveryClaim
		found := false
		for _, candidate := range claimRes.Deliveries {
			if candidate.Delivery.ID == firstID {
				claim = candidate
				found = true
			}
		}
		if !found {
			t.Fatalf("first row not in initial claims")
		}
		oldLease := claim.LeaseUntil
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
			SET lease_until=clock_timestamp() - interval '1 second' WHERE id=$1`, firstID); err != nil {
			t.Fatal(err)
		}
		reclaimRes, err := db.ClaimDueCallbackDeliveries(ctx, 10, 4, 7)
		if err != nil {
			t.Fatal(err)
		}
		var newLease time.Time
		reclaimedExpired := false
		for _, candidate := range reclaimRes.Deliveries {
			if candidate.Delivery.ID == firstID {
				newLease = candidate.LeaseUntil
				reclaimedExpired = candidate.LeaseExpired
			}
		}
		if newLease.IsZero() || !newLease.After(oldLease) {
			t.Fatalf("reclaim lease = %v old = %v", newLease, oldLease)
		}
		if !reclaimedExpired {
			t.Fatalf("expired-lease row was not flagged as a lease-expiry reclaim")
		}
		// Stale worker writes with the old lease are all fenced out.
		if ok, err := db.CompleteCallbackDelivery(ctx, firstID, oldLease, 200); err != nil || ok {
			t.Fatalf("stale complete = %v err=%v", ok, err)
		}
		if ok, err := db.RetryCallbackDelivery(ctx, firstID, oldLease, time.Minute, "network", nil); err != nil || ok {
			t.Fatalf("stale retry = %v err=%v", ok, err)
		}
		if ok, err := db.DeadCallbackDelivery(ctx, firstID, oldLease, "network", nil); err != nil || ok {
			t.Fatalf("stale dead = %v err=%v", ok, err)
		}
		// The lease timeout counts as one attempt.
		row := loadCallbackDeliveryRow(t, ctx, conn, firstID)
		if row.Status != "delivering" || row.Attempts != 1 || !row.LeaseUntil.Valid ||
			!row.LeaseUntil.Time.Equal(newLease) || !row.LastError.Valid ||
			row.LastError.String != "timeout" {
			t.Fatalf("stale write mutated row = %+v", row)
		}
		if ok, err := db.CompleteCallbackDelivery(ctx, firstID, newLease, 204); err != nil || !ok {
			t.Fatalf("current complete = %v err=%v", ok, err)
		}
		row = loadCallbackDeliveryRow(t, ctx, conn, firstID)
		if row.Status != "delivered" || row.Attempts != 2 || !row.DeliveredAt.Valid ||
			!row.LastStatusCode.Valid || row.LastStatusCode.Int32 != 204 {
			t.Fatalf("completed row = %+v", row)
		}
		// Cleanup remaining delivering rows from the earlier broad claim so the
		// multi-worker claim test starts from four pending rows.
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
			SET status='pending', lease_until=NULL, next_attempt_at=clock_timestamp()
			WHERE status='delivering'`); err != nil {
			t.Fatal(err)
		}

		// Two workers concurrently claim disjoint rows; across retries every
		// due row is claimed exactly once.
		claimed := map[uuid.UUID]bool{}
		var mu sync.Mutex
		var wg sync.WaitGroup
		for workerIdx := 0; workerIdx < 2; workerIdx++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rowRes, err := db.ClaimDueCallbackDeliveries(ctx, 2, 10, 7)
				if err != nil {
					t.Errorf("concurrent claim: %v", err)
					return
				}
				mu.Lock()
				for _, item := range rowRes.Deliveries {
					if claimed[item.Delivery.ID] {
						t.Errorf("delivery %s claimed twice", item.Delivery.ID)
					}
					claimed[item.Delivery.ID] = true
				}
				mu.Unlock()
			}()
		}
		wg.Wait()
		for {
			rowRes, err := db.ClaimDueCallbackDeliveries(ctx, 10, 10, 7)
			if err != nil {
				t.Fatal(err)
			}
			if len(rowRes.Deliveries) == 0 {
				break
			}
			for _, item := range rowRes.Deliveries {
				if claimed[item.Delivery.ID] {
					t.Fatalf("delivery %s claimed twice", item.Delivery.ID)
				}
				claimed[item.Delivery.ID] = true
			}
		}
		if len(claimed) != 4 {
			t.Fatalf("claimed rows = %d, want 4", len(claimed))
		}
	})

	t.Run("per_endpoint_concurrency_cap", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		receiver.configure(http.StatusOK, 250*time.Millisecond)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		host := callbackReceiverHost(t, receiver.server.URL)
		createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "CONCURRENCY_SECRET", 2000, nil)
		for i := 0; i < 3; i++ {
			request := createCallbackTestRequest(t, ctx, db, "cb-conc-"+uuid.NewString(), "prompt", receiver.server.URL)
			if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
				t.Fatal(err)
			}
		}
		deliverer := newCallbackDeliverer(db, ring, receiver, []string{host}, logger)
		deliverer.PerEndpointConcurrency = 2
		deliverer.Batch = 10
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		if receiver.callCount() != 2 {
			t.Fatalf("first capped batch calls = %d, want 2", receiver.callCount())
		}
		if receiver.maxConcurrent() > 2 {
			t.Fatalf("per-endpoint concurrency exceeded: maxActive=%d", receiver.maxConcurrent())
		}
		var delivered, pending int
		if err := conn.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE status='delivered'),
			count(*) FILTER (WHERE status='pending')
			FROM vela.callback_deliveries`).Scan(&delivered, &pending); err != nil {
			t.Fatal(err)
		}
		if delivered != 2 || pending != 1 {
			t.Fatalf("after capped batch delivered=%d pending=%d", delivered, pending)
		}
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		if receiver.callCount() != 3 || receiver.maxConcurrent() > 2 {
			t.Fatalf("second batch calls=%d maxActive=%d", receiver.callCount(), receiver.maxConcurrent())
		}
	})

	t.Run("cleanup_retention_and_metrics", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		receiver := newCallbackReceiver(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "CLEANUP_SECRET", 1000, nil)
		request := createCallbackTestRequest(t, ctx, db, "cb-cleanup", "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
		// Remove the real outbox row so direct inserts control the retention set.
		if _, err := conn.Exec(ctx, `DELETE FROM vela.callback_deliveries WHERE request_id=$1`, request.ID); err != nil {
			t.Fatal(err)
		}
		insert := func(dedupe, status, deadOffset, deliveredOffset string) uuid.UUID {
			t.Helper()
			var id uuid.UUID
			if err := conn.QueryRow(ctx, `INSERT INTO vela.callback_deliveries
				(tenant_id, request_id, event, dedupe_key, payload, status, dead_at, delivered_at)
				VALUES ('integration', $1, 'request.failed', $2, '{"ok":true}', $3,
					CASE WHEN $4 = '' THEN NULL ELSE clock_timestamp() + $4::interval END,
					CASE WHEN $5 = '' THEN NULL ELSE clock_timestamp() + $5::interval END)
				RETURNING id`, request.ID, dedupe, status, deadOffset, deliveredOffset).Scan(&id); err != nil {
				t.Fatal(err)
			}
			return id
		}
		oldDead := insert("old-dead", "dead", "-31 days", "")
		recentDead := insert("recent-dead", "dead", "-29 days", "")
		oldDelivered := insert("old-delivered", "delivered", "", "-8 days")
		recentDelivered := insert("recent-delivered", "delivered", "", "-6 days")
		pendingID := insert("pending-old", "pending", "", "")
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
			SET next_attempt_at=clock_timestamp() + interval '1 hour' WHERE id=$1`, pendingID); err != nil {
			t.Fatal(err)
		}
		deadRemoved, deliveredRemoved, err := db.CleanupCallbackDeliveries(ctx)
		if err != nil || deadRemoved != 1 || deliveredRemoved != 1 {
			t.Fatalf("cleanup removed dead=%d delivered=%d err=%v", deadRemoved, deliveredRemoved, err)
		}
		rows, err := conn.Query(ctx, `SELECT id FROM vela.callback_deliveries`)
		if err != nil {
			t.Fatal(err)
		}
		remaining := map[uuid.UUID]bool{}
		for rows.Next() {
			var id uuid.UUID
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			remaining[id] = true
		}
		rows.Close()
		if remaining[oldDead] || remaining[oldDelivered] || !remaining[recentDead] ||
			!remaining[recentDelivered] || !remaining[pendingID] || len(remaining) != 3 {
			t.Fatalf("cleanup remaining rows = %v", remaining)
		}
		deliverer := &worker.CallbackDeliverer{Store: db, KeyRing: ring, Logger: logger}
		if err := deliverer.CleanupOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		if got := testutil.ToFloat64(metrics.Default().CallbackOutboxPending); got != 1 {
			t.Fatalf("callback_outbox_pending = %v, want 1", got)
		}
	})
}

func callbackReceiversClientNoError(receivers []*callbackReceiver, allowlist []string) *http.Client {
	pool := x509.NewCertPool()
	for _, receiver := range receivers {
		pool.AddCert(receiver.server.Certificate())
	}
	return callback.NewHTTPClientWithTLSConfig(allowlist, &tls.Config{
		RootCAs: pool, MinVersion: tls.VersionTLS12,
	})
}

func waitForCallback(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", msg)
}

func TestCallbackGlobalPerEndpointConcurrencyAcrossReplicas(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "GLOBAL_CAP_SECRET", 1000, nil)
	for i := 0; i < 8; i++ {
		request := createCallbackTestRequest(t, ctx, db, "cb-global-"+uuid.NewString(), "prompt", receiver.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
	}

	const cap = 2
	var mu sync.Mutex
	claimedTotal := 0
	var wg sync.WaitGroup
	for replica := 0; replica < 2; replica++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				res, err := db.ClaimDueCallbackDeliveries(ctx, 4, cap, 7)
				if err != nil {
					t.Errorf("concurrent claim: %v", err)
					return
				}
				mu.Lock()
				claimedTotal += len(res.Deliveries)
				mu.Unlock()
			}
		}()
	}
	// Observe in-flight from the main goroutine while the replicas claim. The
	// delivering rows are never completed, so the count plateaus at the cap.
	maxInFlight := 0
	for i := 0; i < 100; i++ {
		var inFlight int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries
			WHERE endpoint_id=$1 AND status='delivering' AND lease_until > clock_timestamp()`,
			endpoint.ID).Scan(&inFlight); err != nil {
			t.Fatal(err)
		}
		if inFlight > maxInFlight {
			maxInFlight = inFlight
		}
		time.Sleep(2 * time.Millisecond)
	}
	wg.Wait()

	if maxInFlight > cap {
		t.Fatalf("global in-flight delivering exceeded cap: got %d want <= %d", maxInFlight, cap)
	}
	if claimedTotal != cap {
		t.Fatalf("concurrent replicas claimed %d rows, want exactly cap %d", claimedTotal, cap)
	}
	var delivering int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries
		WHERE endpoint_id=$1 AND status='delivering'`, endpoint.ID).Scan(&delivering); err != nil {
		t.Fatal(err)
	}
	if delivering != cap {
		t.Fatalf("delivering rows plateaued at %d, want %d", delivering, cap)
	}
}

func TestCallbackEndpointIsolationNoBatchWait(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	slow := newCallbackReceiver(t)
	slow.configure(http.StatusOK, 2*time.Second)
	fast := newCallbackReceiver(t)
	slowHost := callbackReceiverHost(t, slow.server.URL)
	fastHost := callbackReceiverHost(t, fast.server.URL)
	// The slow endpoint's timeout must exceed the receiver's sleep so the slow
	// send ultimately succeeds rather than retrying.
	createStoreCallbackEndpoint(t, ctx, db, ring, slow.server.URL, "SLOW_SECRET", 10000, nil)
	createStoreCallbackEndpoint(t, ctx, db, ring, fast.server.URL, "FAST_SECRET", 1000, nil)

	slowRequest := createCallbackTestRequest(t, ctx, db, "cb-slow-"+uuid.NewString(), "prompt", slow.server.URL)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: slowRequest.ID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	slowRow := listCallbackDeliveryRows(t, ctx, conn, slowRequest.ID)[0]
	for i := 0; i < 3; i++ {
		request := createCallbackTestRequest(t, ctx, db, "cb-fast-"+uuid.NewString(), "prompt", fast.server.URL)
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
			t.Fatal(err)
		}
	}

	deliverer := &worker.CallbackDeliverer{
		Store: db, KeyRing: ring, Logger: logger,
		HTTPClient:             callbackReceiversClientNoError([]*callbackReceiver{slow, fast}, []string{slowHost, fastHost}),
		Interval:               10 * time.Millisecond,
		PerEndpointConcurrency: 1,
		Batch:                  20,
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = deliverer.Run(runCtx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	// The fast endpoint drains promptly while the slow endpoint is still in
	// flight, proving a slow endpoint does not block other endpoints.
	waitForCallback(t, 2*time.Second, "fast endpoint delivery", func() bool {
		return fast.callCount() == 3
	})
	slowState := loadCallbackDeliveryRow(t, ctx, conn, slowRow.ID)
	if slowState.Status != "delivering" {
		t.Fatalf("slow endpoint row should still be delivering while fast finished: %+v", slowState)
	}
	// The slow endpoint eventually completes once its receiver returns.
	waitForCallback(t, 5*time.Second, "slow endpoint delivery", func() bool {
		return loadCallbackDeliveryRow(t, ctx, conn, slowRow.ID).Status == "delivered"
	})
}

func TestCallbackLeaseTimeoutCountsAttemptAndDead(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, "LEASE_TIMEOUT_SECRET", 1000, nil)
	request := createCallbackTestRequest(t, ctx, db, "cb-lease-timeout", "prompt", receiver.server.URL)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{ID: request.ID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	row := listCallbackDeliveryRows(t, ctx, conn, request.ID)[0]

	const maxAttempts = 3
	// Simulate the in-flight attempt timing out with no writeback.
	if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
		SET status='delivering', lease_until = clock_timestamp() - interval '1 second'
		WHERE id=$1`, row.ID); err != nil {
		t.Fatal(err)
	}
	// An expired lease must not count as in-flight.
	var inFlight int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries
		WHERE endpoint_id=$1 AND status='delivering' AND lease_until > clock_timestamp()`,
		endpoint.ID).Scan(&inFlight); err != nil {
		t.Fatal(err)
	}
	if inFlight != 0 {
		t.Fatalf("expired lease counted as in-flight: %d", inFlight)
	}

	for attempt := 1; attempt < maxAttempts; attempt++ {
		res, err := db.ClaimDueCallbackDeliveries(ctx, 10, 4, maxAttempts)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.TimedOutDeadEvents) != 0 {
			t.Fatalf("attempt %d unexpectedly dead: %+v", attempt, res)
		}
		if len(res.Deliveries) != 1 {
			t.Fatalf("attempt %d claims = %d, want 1", attempt, len(res.Deliveries))
		}
		claim := res.Deliveries[0]
		if claim.Delivery.ID != row.ID || !claim.LeaseExpired || claim.Delivery.Attempts != attempt {
			t.Fatalf("attempt %d claim = %+v", attempt, claim)
		}
		rowState := loadCallbackDeliveryRow(t, ctx, conn, row.ID)
		if rowState.Status != "delivering" || rowState.Attempts != int32(attempt) ||
			!rowState.LastError.Valid || rowState.LastError.String != "timeout" {
			t.Fatalf("attempt %d row = %+v", attempt, rowState)
		}
		// Simulate this redelivery attempt timing out again.
		if _, err := conn.Exec(ctx, `UPDATE vela.callback_deliveries
			SET lease_until = clock_timestamp() - interval '1 second' WHERE id=$1`, row.ID); err != nil {
			t.Fatal(err)
		}
	}

	// The final timeout exhausts maxAttempts: the row goes dead, not redelivered.
	res, err := db.ClaimDueCallbackDeliveries(ctx, 10, 4, maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Deliveries) != 0 {
		t.Fatalf("exhausted row was redelivered: %+v", res.Deliveries)
	}
	if len(res.TimedOutDeadEvents) != 1 || res.TimedOutDeadEvents[0] != callback.EventFailed {
		t.Fatalf("timed-out dead events = %v", res.TimedOutDeadEvents)
	}
	rowState := loadCallbackDeliveryRow(t, ctx, conn, row.ID)
	if rowState.Status != "dead" || rowState.Attempts != maxAttempts ||
		!rowState.DeadAt.Valid || !rowState.LastError.Valid ||
		rowState.LastError.String != "timeout" || rowState.LeaseUntil.Valid {
		t.Fatalf("exhausted dead row = %+v", rowState)
	}
}

func TestCallbackEndpointClaimNotStarvedByFullEndpoints(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)

	const batch = 20
	const cap = 4

	// A single request satisfies the callback_deliveries -> agent_requests FK
	// for every directly inserted outbox row below.
	requestID := createNotifyRequest(t, ctx, db, "cb-starve-core")

	// The first `batch` endpoints (lowest-ordered UUIDs) are full: `cap` active
	// in-flight rows each plus one due pending row. The ordering by endpoint id
	// plus LIMIT batch would, before the fix, select exactly these full
	// endpoints and starve everything after them.
	fullEndpointIDs := make([]uuid.UUID, 0, batch)
	for i := 0; i < batch; i++ {
		id := uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1))
		createStoreCallbackEndpointWithID(t, ctx, db, ring, id,
			fmt.Sprintf("https://full-%d.example.invalid/hook", i+1), "STARVE_FULL_SECRET", 1000, nil)
		for j := 0; j < cap; j++ {
			insertCallbackDeliveryState(t, ctx, conn, id, requestID, "delivering", true)
		}
		insertCallbackDeliveryState(t, ctx, conn, id, requestID, "pending", false)
		fullEndpointIDs = append(fullEndpointIDs, id)
	}

	// A higher-ordered endpoint with a due pending delivery must not be starved
	// by the full endpoints ahead of it.
	laterID := uuid.MustParse("10000000-0000-0000-0000-000000000000")
	createStoreCallbackEndpointWithID(t, ctx, db, ring, laterID,
		"https://later.example.invalid/hook", "STARVE_LATER_SECRET", 1000, nil)
	laterDeliveryID := insertCallbackDeliveryState(t, ctx, conn, laterID, requestID, "pending", false)

	res, err := db.ClaimDueCallbackDeliveries(ctx, batch, cap, 7)
	if err != nil {
		t.Fatal(err)
	}
	claimedLater := false
	for _, item := range res.Deliveries {
		if item.Delivery.ID == laterDeliveryID {
			claimedLater = true
		}
	}
	if !claimedLater {
		claimed := make([]uuid.UUID, 0, len(res.Deliveries))
		for _, item := range res.Deliveries {
			claimed = append(claimed, item.Delivery.ID)
		}
		t.Fatalf("later endpoint's due delivery was starved by full endpoints; claimed=%v", claimed)
	}

	// The later delivery is now claimed while every full endpoint's due row
	// stays pending: full endpoints must not consume candidate slots.
	row := loadCallbackDeliveryRow(t, ctx, conn, laterDeliveryID)
	if row.Status != "delivering" || !row.LeaseUntil.Valid {
		t.Fatalf("later delivery not claimed: %+v", row)
	}
	for _, id := range fullEndpointIDs {
		var pending int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries
			WHERE endpoint_id=$1 AND status='pending'`, id).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending != 1 {
			t.Fatalf("full endpoint %s pending rows = %d, want 1 (must stay unclaimed)", id, pending)
		}
	}
}

func TestCallbackEndpointClaimFairnessOrdersByEarliestDueDelivery(t *testing.T) {
	t.Run("earliest_due_and_rotation", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		requestID := createNotifyRequest(t, ctx, db, "cb-fairness-core")

		lowID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
		highID := uuid.MustParse("20000000-0000-0000-0000-000000000002")
		createStoreCallbackEndpointWithID(t, ctx, db, ring, lowID,
			"https://fairness-low.example.invalid/hook", "FAIRNESS_LOW_SECRET", 1000, nil)
		createStoreCallbackEndpointWithID(t, ctx, db, ring, highID,
			"https://fairness-high.example.invalid/hook", "FAIRNESS_HIGH_SECRET", 1000, nil)

		base := time.Now().UTC()
		lowDeliveryID := insertCallbackDeliveryStateAt(t, ctx, conn, lowID, requestID,
			"pending", false, base.Add(-10*time.Second))
		highDeliveryID := insertCallbackDeliveryStateAt(t, ctx, conn, highID, requestID,
			"pending", false, base.Add(-60*time.Second))

		// claim_limit=1: the earliest due delivery wins even though lowID sorts
		// first by endpoint id.
		res, err := db.ClaimDueCallbackDeliveries(ctx, 1, 4, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Deliveries) != 1 || res.Deliveries[0].Delivery.ID != highDeliveryID {
			t.Fatalf("first claim = %+v, want earliest-due delivery %s", res.Deliveries, highDeliveryID)
		}
		if row := loadCallbackDeliveryRow(t, ctx, conn, lowDeliveryID); row.Status != "pending" {
			t.Fatalf("later-due low-id delivery was claimed early: %+v", row)
		}

		// Newer due work on the high-id endpoint must not starve the low-id
		// endpoint's older due delivery on the next claim.
		newerHighID := insertCallbackDeliveryStateAt(t, ctx, conn, highID, requestID,
			"pending", false, base)
		res, err = db.ClaimDueCallbackDeliveries(ctx, 1, 4, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Deliveries) != 1 || res.Deliveries[0].Delivery.ID != lowDeliveryID {
			t.Fatalf("second claim = %+v, want older due delivery %s", res.Deliveries, lowDeliveryID)
		}
		if row := loadCallbackDeliveryRow(t, ctx, conn, newerHighID); row.Status != "pending" {
			t.Fatalf("newer due delivery on high-id endpoint was claimed early: %+v", row)
		}
	})

	t.Run("deterministic_id_tie_break", func(t *testing.T) {
		ctx, db, conn := setupNotifyTest(t)
		ring := testPolicyKeyRing(t, 1, 0, 1)
		requestID := createNotifyRequest(t, ctx, db, "cb-fairness-tie")

		lowID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
		highID := uuid.MustParse("20000000-0000-0000-0000-000000000002")
		createStoreCallbackEndpointWithID(t, ctx, db, ring, lowID,
			"https://tie-low.example.invalid/hook", "TIE_LOW_SECRET", 1000, nil)
		createStoreCallbackEndpointWithID(t, ctx, db, ring, highID,
			"https://tie-high.example.invalid/hook", "TIE_HIGH_SECRET", 1000, nil)
		dueAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
		lowDeliveryID := insertCallbackDeliveryStateAt(t, ctx, conn, lowID, requestID,
			"pending", false, dueAt)
		highDeliveryID := insertCallbackDeliveryStateAt(t, ctx, conn, highID, requestID,
			"pending", false, dueAt)

		res, err := db.ClaimDueCallbackDeliveries(ctx, 1, 4, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Deliveries) != 1 || res.Deliveries[0].Delivery.ID != lowDeliveryID {
			t.Fatalf("tie-break claim = %+v, want low-id delivery %s", res.Deliveries, lowDeliveryID)
		}
		res, err = db.ClaimDueCallbackDeliveries(ctx, 1, 4, 7)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Deliveries) != 1 || res.Deliveries[0].Delivery.ID != highDeliveryID {
			t.Fatalf("remaining tie claim = %+v, want high-id delivery %s", res.Deliveries, highDeliveryID)
		}
	})
}

func TestCallbackEndpointClaimLockDoesNotBlockKeyShare(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := createStoreCallbackEndpoint(t, ctx, db, ring,
		"https://claim-nokeyupdate.example.invalid/hook", "LOCK_NKU_SECRET", 1000, nil)

	// Hold the claim lock mode (FOR NO KEY UPDATE) on the endpoint row.
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT id FROM vela.callback_endpoints WHERE id=$1 FOR NO KEY UPDATE`, endpoint.ID); err != nil {
		t.Fatal(err)
	}

	// ResolveCallbackEndpointForRequest acquires FOR KEY SHARE (submit/settle
	// outbox FK write path). It must not block behind the claim lock.
	resolved := make(chan error, 1)
	go func() {
		_, err := db.ResolveCallbackEndpointForRequest(ctx, "integration", agentID, endpoint.URL)
		resolved <- err
	}()
	select {
	case err := <-resolved:
		if err != nil {
			t.Fatalf("resolve under NO KEY UPDATE claim lock: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("FOR KEY SHARE resolve blocked behind FOR NO KEY UPDATE claim lock")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
