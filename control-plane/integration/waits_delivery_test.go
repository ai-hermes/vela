//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestClaimDueWaitFenceLeaseReclaimAndStaleWrite(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "claim-fence", 301)
	waitID := insertSubmissionWait(t, ctx, conn, request, "claim-pending", "tool_approval",
		`{"id":"claim-pending","kind":"tool_approval","arguments":{"command":"ls"}}`, time.Now().Add(time.Hour))
	resolved, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{"kind":"approve"}`),
	})
	if err != nil || !resolved {
		t.Fatalf("resolve wait: resolved=%v err=%v", resolved, err)
	}

	claims, err := db.ClaimDueWaits(ctx, "worker-a", time.Minute, 10)
	if err != nil || len(claims) != 1 {
		t.Fatalf("first claim = %+v err=%v, want 1", claims, err)
	}
	claim := claims[0]
	if claim.Wait.ID != waitID || claim.ClaimGen != 1 || claim.Wait.State != "delivering" ||
		claim.Wait.LeaseOwner == nil || *claim.Wait.LeaseOwner != "worker-a" ||
		claim.Wait.LeaseExpiresAt == nil || !claim.Wait.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("first claim = %+v", claim)
	}
	if claims, err := db.ClaimDueWaits(ctx, "worker-b", time.Minute, 10); err != nil || len(claims) != 0 {
		t.Fatalf("second worker claimed active lease: claims=%+v err=%v", claims, err)
	}
	// Stale claim_gen writes are ignored.
	if ok, err := db.RetryWaitDelivery(ctx, waitID, 999, time.Now().Add(time.Second), "stale"); err != nil || ok {
		t.Fatalf("stale retry write = %v err=%v, want false", ok, err)
	}
	if ok, err := db.VoidWaitDelivery(ctx, waitID, 999, "stale", "wait_delivery_failed"); err != nil || ok {
		t.Fatalf("stale void write = %v err=%v, want false", ok, err)
	}

	// Expire the lease and reclaim with claim_gen=2.
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id=$1`, waitID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := db.ClaimDueWaits(ctx, "worker-b", time.Minute, 10)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ClaimGen != 2 {
		t.Fatalf("reclaim = %+v err=%v, want claim_gen=2", reclaimed, err)
	}
	if accepted, err := db.AcceptWait(ctx, waitID, 1); err != nil || accepted {
		t.Fatalf("stale accept = %v err=%v, want false", accepted, err)
	}

	// Prepare request observation state to verify acceptance clears state and
	// advances runtime_observed_at.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET runtime_state='interrupted',
		    runtime_observed_at=clock_timestamp() - interval '1 minute'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var staleObserved time.Time
	if err := conn.QueryRow(ctx, `SELECT runtime_observed_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&staleObserved); err != nil {
		t.Fatal(err)
	}
	if accepted, err := db.AcceptWait(ctx, waitID, 2); err != nil || !accepted {
		t.Fatalf("accept claim_gen=2 = %v err=%v, want true", accepted, err)
	}
	var state pgtype.Text
	var observedAt pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT runtime_state, runtime_observed_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&state, &observedAt); err != nil {
		t.Fatal(err)
	}
	if state.Valid || !observedAt.Valid || !observedAt.Time.After(staleObserved) {
		t.Fatalf("accept request state=%+v observed=%+v before=%v", state, observedAt, staleObserved)
	}
	var waitState string
	var claimGen int64
	var leaseOwner pgtype.Text
	var leaseExpires pgtype.Timestamptz
	var lastError pgtype.Text
	var acceptedAt pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT state, claim_gen, lease_owner, lease_expires_at, last_error, accepted_at
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(
		&waitState, &claimGen, &leaseOwner, &leaseExpires, &lastError, &acceptedAt); err != nil {
		t.Fatal(err)
	}
	if waitState != "accepted" || claimGen != 2 || leaseOwner.Valid || leaseExpires.Valid || lastError.Valid || !acceptedAt.Valid {
		t.Fatalf("accepted wait row = state:%s gen:%d owner:%+v lease:%+v err:%+v accepted:%+v",
			waitState, claimGen, leaseOwner, leaseExpires, lastError, acceptedAt)
	}
	if accepted, err := db.AcceptWait(ctx, waitID, 2); err != nil || accepted {
		t.Fatalf("second accept = %v err=%v, want false", accepted, err)
	}

	// Concurrent workers must never claim the same due wait twice.
	request2 := createAdmittedRequest(t, ctx, db, conn, "claim-concurrent", 302)
	var concurrentIDs []uuid.UUID
	for i, pending := range []string{"concurrent-a", "concurrent-b"} {
		id := insertSubmissionWait(t, ctx, conn, request2, pending, "tool_approval",
			fmt.Sprintf(`{"id":%q,"kind":"tool_approval"}`, pending), time.Now().Add(time.Hour))
		if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
			ID: id, RequestUUID: request2.ID, ResolutionKind: "approve", ResolutionSource: "user",
			Resolution: json.RawMessage(`{"kind":"approve"}`),
		}); err != nil {
			t.Fatalf("resolve concurrent %d: %v", i, err)
		}
		concurrentIDs = append(concurrentIDs, id)
	}
	var wg sync.WaitGroup
	results := make(chan []domain.WaitClaim, 2)
	errs := make(chan error, 2)
	for _, owner := range []string{"c1", "c2"} {
		wg.Add(1)
		go func(owner string) {
			defer wg.Done()
			claims, err := db.ClaimDueWaits(ctx, owner, time.Minute, 5)
			results <- claims
			errs <- err
		}(owner)
	}
	wg.Wait()
	close(results)
	close(errs)
	seen := make(map[uuid.UUID]int)
	total := 0
	for claims := range results {
		for _, claim := range claims {
			seen[claim.Wait.ID]++
			total++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if total != 2 || len(seen) != 2 {
		t.Fatalf("concurrent claims total=%d distinct=%d ids=%v", total, len(seen), concurrentIDs)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("wait %s claimed %d times", id, count)
		}
	}
}

type scriptedResolutionHandler struct {
	err   error
	calls int
}

func (h *scriptedResolutionHandler) Deliver(context.Context, domain.RequestWait, domain.Request) error {
	h.calls++
	return h.err
}

func waitColumnsForTest(t *testing.T, ctx context.Context, conn *pgx.Conn, waitID uuid.UUID) (row waitRow, attempts int, nextAttempt pgtype.Timestamptz, lastError pgtype.Text) {
	t.Helper()
	err := conn.QueryRow(ctx, `SELECT id, state, resolution_kind, resolution_source, resolution, display,
		cleared_at, deadline_at, resolution_key, resolution_hash, resolved_by,
		delivery_attempts, next_attempt_at, last_error
		FROM vela.request_waits WHERE id=$1`, waitID).Scan(
		&row.ID, &row.State, &row.ResolutionKind, &row.ResolutionSource, &row.Resolution,
		&row.Display, &row.ClearedAt, &row.DeadlineAt, &row.ResolutionKey, &row.ResolutionHash,
		&row.ResolvedBy, &attempts, &nextAttempt, &lastError)
	if err != nil {
		t.Fatal(err)
	}
	return row, attempts, nextAttempt, lastError
}

func TestWaitDelivererRetriesThenVoidsAndAuditIsSafe(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "deliver-retry", 303)
	const secret = "TOP_SECRET_RESOLUTION_PAYLOAD"
	waitID := insertSubmissionWait(t, ctx, conn, request, "retry-pending", "tool_approval",
		`{"id":"retry-pending","kind":"tool_approval","arguments":{"command":"`+secret+`"}}`,
		time.Now().Add(time.Hour))
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{"arguments":{"command":"` + secret + `"}}`),
	}); err != nil {
		t.Fatal(err)
	}
	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	handler := &scriptedResolutionHandler{err: errors.New("503 runtime unavailable")}
	now := time.Now().UTC()
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: logger, MaxAttempts: 2, RetryBase: time.Second, RetryMax: time.Minute,
		Lease: time.Minute, Now: func() time.Time { return now },
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	row, attempts, nextAttempt, lastError := waitColumnsForTest(t, ctx, conn, waitID)
	if row.State != "resolved" || attempts != 1 || !nextAttempt.Valid || !nextAttempt.Time.After(now) ||
		!lastError.Valid || !strings.Contains(lastError.String, "503") {
		t.Fatalf("retry wait = %+v attempts=%d next=%+v err=%+v", row, attempts, nextAttempt, lastError)
	}
	if handler.calls != 1 {
		t.Fatalf("handler calls = %d, want 1", handler.calls)
	}
	if !strings.Contains(logBuffer.String(), `"audit_event":"request.wait.delivery"`) ||
		!strings.Contains(logBuffer.String(), `"result":"retry"`) ||
		!strings.Contains(logBuffer.String(), `"attempts":1`) {
		t.Fatalf("retry audit missing: %s", logBuffer.String())
	}
	if strings.Contains(logBuffer.String(), secret) {
		t.Fatalf("audit/operator log leaked resolution payload: %s", logBuffer.String())
	}

	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET next_attempt_at = clock_timestamp() - interval '1 second' WHERE id=$1`, waitID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	row, attempts, _, lastError = waitColumnsForTest(t, ctx, conn, waitID)
	if row.State != "void" || attempts != 2 || !row.ClearedAt.Valid || len(row.Resolution) != 0 ||
		displayHasArguments(row.Display) || !lastError.Valid {
		t.Fatalf("void wait = %+v attempts=%d err=%+v", row, attempts, lastError)
	}
	if handler.calls != 2 {
		t.Fatalf("handler calls = %d, want 2", handler.calls)
	}
	var cancelRequested pgtype.Timestamptz
	var cancelReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&cancelRequested, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if !cancelRequested.Valid || !cancelReason.Valid || cancelReason.String != "wait_delivery_failed" {
		t.Fatalf("cancel intent = %+v / %+v", cancelRequested, cancelReason)
	}
	if !strings.Contains(logBuffer.String(), `"result":"void"`) ||
		strings.Contains(logBuffer.String(), secret) {
		t.Fatalf("void audit invalid/unsafe: %s", logBuffer.String())
	}
}

func TestWaitDelivererPermanentFailureAndRetryableConflict(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	permanentReq := createAdmittedRequest(t, ctx, db, conn, "deliver-permanent", 304)
	permanentWait := insertSubmissionWait(t, ctx, conn, permanentReq, "perm-pending", "tool_approval",
		`{"id":"perm-pending","kind":"tool_approval"}`, time.Now().Add(time.Hour))
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: permanentWait, RequestUUID: permanentReq.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": &scriptedResolutionHandler{
			err: fmt.Errorf("%w: invalid shape", actor.ErrInputInvalid),
		}},
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), MaxAttempts: 5,
		RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	row, attempts, _, _ := waitColumnsForTest(t, ctx, conn, permanentWait)
	if row.State != "void" || attempts != 1 || !row.ClearedAt.Valid {
		t.Fatalf("permanent failure wait = %+v attempts=%d", row, attempts)
	}
	var cancelRequested pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, permanentReq.ID).Scan(&cancelRequested); err != nil || !cancelRequested.Valid {
		t.Fatalf("permanent failure cancel intent = %+v err=%v", cancelRequested, err)
	}

	conflictReq := createAdmittedRequest(t, ctx, db, conn, "deliver-conflict", 305)
	conflictWait := insertSubmissionWait(t, ctx, conn, conflictReq, "conflict-pending", "tool_approval",
		`{"id":"conflict-pending","kind":"tool_approval"}`, time.Now().Add(time.Hour))
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: conflictWait, RequestUUID: conflictReq.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	conflictHandler := &scriptedResolutionHandler{err: fmt.Errorf("%w: unproven", actor.ErrInputConflict)}
	deliverer.Handlers["submission_input"] = conflictHandler
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	row, attempts, _, _ = waitColumnsForTest(t, ctx, conn, conflictWait)
	if row.State != "resolved" || attempts != 1 {
		t.Fatalf("409 conflict wait = %+v attempts=%d, want retryable resolved", row, attempts)
	}
	var conflictCancel pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, conflictReq.ID).Scan(&conflictCancel); err != nil || conflictCancel.Valid {
		t.Fatalf("409 conflict recorded cancel intent: %+v err=%v", conflictCancel, err)
	}
}

func TestWaitTimeoutScannerExpiresAndCancelsSubagentChild(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "timeout-parent", 306)
	const secret = "TOP_SECRET_TIMEOUT_DISPLAY"
	parentWait := insertSubmissionWait(t, ctx, conn, request, "sub-timeout", "subagent_call",
		`{"id":"sub-timeout","kind":"subagent_call","arguments":{"command":"`+secret+`"}}`,
		time.Now().Add(-time.Minute))
	child := insertSubagentChild(t, ctx, conn, request, "timeout-child", parentWait, "admitted", 307, false)
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET child_request_id=$2 WHERE id=$1`, parentWait, child); err != nil {
		t.Fatal(err)
	}
	futureWait := insertSubmissionWait(t, ctx, conn, request, "future-open", "tool_approval",
		`{"id":"future-open","kind":"tool_approval"}`, time.Now().Add(time.Hour))
	var resolvedPast, deliveringPast uuid.UUID
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution_source, resolution, next_attempt_at)
		VALUES ($1, $2, 'submission_input', $3, 306, 'resolved-past', 'tool_approval', 'resolved',
		 clock_timestamp() - interval '1 minute', 'approve', 'user', '{"kind":"approve"}',
		 clock_timestamp() + interval '1 hour') RETURNING id`,
		request.TenantID, request.AgentID, request.ID).Scan(&resolvedPast); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `INSERT INTO vela.request_waits
		(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id, kind, state,
		 deadline_at, resolution_kind, resolution_source, resolution, claim_gen,
		 lease_owner, lease_expires_at)
		VALUES ($1, $2, 'submission_input', $3, 306, 'delivering-past', 'tool_approval', 'delivering',
		 clock_timestamp() - interval '1 minute', 'approve', 'user', '{"kind":"approve"}', 1,
		 'other', clock_timestamp() + interval '1 hour') RETURNING id`,
		request.TenantID, request.AgentID, request.ID).Scan(&deliveringPast); err != nil {
		t.Fatal(err)
	}

	var logBuffer bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuffer, nil))
	scanner := &worker.WaitTimeoutScanner{Store: db, Logger: logger, Batch: 50}
	if err := scanner.Once(ctx); err != nil {
		t.Fatal(err)
	}
	row, _, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, parentWait)
	if row.State != "resolved" || !row.ResolutionKind.Valid || row.ResolutionKind.String != "error" ||
		!row.ResolutionSource.Valid || row.ResolutionSource.String != "timeout" || !nextAttempt.Valid {
		t.Fatalf("expired wait = %+v next=%+v", row, nextAttempt)
	}
	var payload struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(row.Resolution, &payload); err != nil || payload.Code != "expired" || payload.Message == "" {
		t.Fatalf("expired payload = %s err=%v", row.Resolution, err)
	}
	var childCancel pgtype.Timestamptz
	var childReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason FROM vela.agent_requests WHERE id=$1`, child).
		Scan(&childCancel, &childReason); err != nil {
		t.Fatal(err)
	}
	if !childCancel.Valid || !childReason.Valid {
		t.Fatalf("subagent child cancel intent = %+v / %+v", childCancel, childReason)
	}
	future, _, _, _ := waitColumnsForTest(t, ctx, conn, futureWait)
	if future.State != "open" {
		t.Fatalf("future wait expired early: %+v", future)
	}
	resolvedRow, _, _, _ := waitColumnsForTest(t, ctx, conn, resolvedPast)
	if resolvedRow.State != "resolved" || resolvedRow.ResolutionSource.String != "user" {
		t.Fatalf("resolved wait was touched by timeout scanner: %+v", resolvedRow)
	}
	deliveringRow, _, _, _ := waitColumnsForTest(t, ctx, conn, deliveringPast)
	if deliveringRow.State != "delivering" || deliveringRow.ResolutionSource.String != "user" {
		t.Fatalf("delivering wait was touched by timeout scanner: %+v", deliveringRow)
	}
	if !strings.Contains(logBuffer.String(), `"audit_event":"request.wait.expired"`) {
		t.Fatalf("missing timeout audit: %s", logBuffer.String())
	}
	if strings.Contains(logBuffer.String(), secret) {
		t.Fatalf("timeout audit leaked display arguments: %s", logBuffer.String())
	}
}

func TestCancelerSettlesQueuedCancelledRequest(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "cancel-queued", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued request: created=%v err=%v", created, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='published'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	const secret = "TOP_SECRET_QUEUED_DISPLAY"
	insertQueuedWait(t, ctx, conn, request, "queued-cancel-wait", "tool_approval",
		`{"id":"queued-cancel-wait","kind":"tool_approval","arguments":{"command":"`+secret+`"}}`)
	var logBuffer bytes.Buffer
	canceler := &worker.Canceler{Store: db, Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil))}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != "failed" || current.LastError == nil || *current.LastError != "request cancelled" {
		t.Fatalf("cancelled queued request = %+v", current)
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(current.Result, &result); err != nil || result.Status != "actor_failed" || result.Reason != "cancelled" {
		t.Fatalf("cancelled queued result = %s err=%v", current.Result, err)
	}
	wait, err := getWaitByPending(t, ctx, conn, request.ID, "queued-cancel-wait")
	if err != nil || wait.State != "void" || !wait.ClearedAt.Valid || displayHasArguments(wait.Display) {
		t.Fatalf("queued request wait after cancel = %+v err=%v", wait, err)
	}
	if !strings.Contains(logBuffer.String(), `"audit_event":"request.cancel"`) ||
		!strings.Contains(logBuffer.String(), `"state":"cancelled"`) ||
		strings.Contains(logBuffer.String(), secret) {
		t.Fatalf("queued cancel audit invalid/unsafe: %s", logBuffer.String())
	}
}

type cancelTestRuntime struct {
	result actor.CancelResult
	err    error
	calls  int
}

func (r *cancelTestRuntime) Ready(context.Context) error { return nil }
func (r *cancelTestRuntime) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *cancelTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}
func (r *cancelTestRuntime) Cancel(context.Context, int64, string) (actor.CancelResult, error) {
	r.calls++
	return r.result, r.err
}

func TestCancelerAdmittedRetryBackoffAndUnconfirmed(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "cancel-admitted", 308)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='wait_delivery_failed'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	runtime := &cancelTestRuntime{err: errors.New("runtime unavailable")}
	var logBuffer bytes.Buffer
	now := time.Now().UTC()
	canceler := &worker.Canceler{
		Store: db, Resolver: fixedResolver{runtime}, Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil)),
		MaxAttempts: 2, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
		Now: func() time.Time { return now },
	}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 1 {
		t.Fatalf("cancel calls = %d, want 1", runtime.calls)
	}
	var status string
	var attempts int
	var nextAttempt pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT status, cancel_attempts, cancel_next_attempt_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &attempts, &nextAttempt); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" || attempts != 1 || !nextAttempt.Valid || !nextAttempt.Time.After(now) {
		t.Fatalf("after first cancel attempt = status:%s attempts:%d next:%+v", status, attempts, nextAttempt)
	}
	// A second immediate loop tick must not busy-loop before the backoff/lease.
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 1 {
		t.Fatalf("canceler retried before backoff elapsed: calls=%d", runtime.calls)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_next_attempt_at = clock_timestamp() - interval '1 second' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 2 {
		t.Fatalf("cancel calls = %d, want 2", runtime.calls)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != "failed" || current.LastError == nil || *current.LastError != "cancel_unconfirmed" ||
		current.CancelNextAttemptAt != nil || current.CancelAttempts != 2 {
		t.Fatalf("cancel unconfirmed request = %+v", current)
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(current.Result, &result); err != nil ||
		result.Status != "actor_failed" || result.Reason != "cancel_unconfirmed" {
		t.Fatalf("cancel unconfirmed result = %s err=%v", current.Result, err)
	}
	logs := logBuffer.String()
	if !strings.Contains(logs, `"audit_event":"request.cancel"`) ||
		!strings.Contains(logs, `"state":"cancel_unconfirmed"`) ||
		!strings.Contains(logs, `"attempt":2`) {
		t.Fatalf("cancel audit missing: %s", logs)
	}
}

func TestCancelerAdmittedSuccessLetsReconcilerSettle(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "cancel-success", 309)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='test'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	runtime := &cancelTestRuntime{result: actor.CancelResult{State: "settled"}}
	var logBuffer bytes.Buffer
	now := time.Now().UTC()
	canceler := &worker.Canceler{
		Store: db, Resolver: fixedResolver{runtime}, Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil)),
		MaxAttempts: 5, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
		Now: func() time.Time { return now },
	}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.calls != 1 {
		t.Fatalf("cancel calls = %d, want 1", runtime.calls)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != "admitted" || current.CancelAttempts != 1 ||
		current.CancelNextAttemptAt == nil || !current.CancelNextAttemptAt.After(now) {
		t.Fatalf("successful cancel request changed terminal state too early: %+v", current)
	}
	if !strings.Contains(logBuffer.String(), `"audit_event":"request.cancel"`) ||
		!strings.Contains(logBuffer.String(), `"state":"settled"`) {
		t.Fatalf("cancel success audit missing: %s", logBuffer.String())
	}
}
