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
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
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
		claim.Wait.DeliveryAttempts != 0 ||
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

	// Expire the lease and reclaim with claim_gen=2; reclaim increments
	// delivery_attempts so repeatedly stuck waits are bounded.
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
		SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id=$1`, waitID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := db.ClaimDueWaits(ctx, "worker-b", time.Minute, 10)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ClaimGen != 2 ||
		reclaimed[0].Wait.DeliveryAttempts != 1 {
		t.Fatalf("reclaim = %+v err=%v, want claim_gen=2 delivery_attempts=1", reclaimed, err)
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

func TestLeaseReclaimIncrementsAttemptsAndBoundsDelivery(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "lease-cap", 320)
	waitID := insertSubmissionWait(t, ctx, conn, request, "lease-cap-pending", "tool_approval",
		`{"id":"lease-cap-pending","kind":"tool_approval"}`, time.Now().Add(time.Hour))
	if _, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	claim := func(owner string) domain.WaitClaim {
		claims, err := db.ClaimDueWaits(ctx, owner, time.Minute, 10)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim %s = %+v err=%v", owner, claims, err)
		}
		return claims[0]
	}
	if c := claim("w1"); c.Wait.DeliveryAttempts != 0 {
		t.Fatalf("initial claim attempts = %d", c.Wait.DeliveryAttempts)
	}
	expire := func() {
		if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
			SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, waitID); err != nil {
			t.Fatal(err)
		}
	}
	expire()
	if c := claim("w2"); c.Wait.DeliveryAttempts != 1 || c.ClaimGen != 2 {
		t.Fatalf("first reclaim = %+v", c)
	}
	expire()
	if c := claim("w3"); c.Wait.DeliveryAttempts != 2 || c.ClaimGen != 3 {
		t.Fatalf("second reclaim = %+v", c)
	}
	expire()
	handler := &scriptedResolutionHandler{err: errors.New("should not run")}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), MaxAttempts: 2,
		RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if handler.count() != 0 {
		t.Fatalf("handler ran for exhausted reclaimed wait: calls=%d", handler.count())
	}
	row, _, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
	if row.State != "void" || !row.ClearedAt.Valid {
		t.Fatalf("exhausted reclaimed wait = %+v", row)
	}
	var cancelReason pgtype.Text
	if err := conn.QueryRow(ctx, `SELECT cancel_reason FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&cancelReason); err != nil ||
		!cancelReason.Valid || cancelReason.String != "wait_delivery_failed" {
		t.Fatalf("reclaimed cap cancel reason = %+v err=%v", cancelReason, err)
	}
}

type scriptedResolutionHandler struct {
	mu        sync.Mutex
	err       error
	onDeliver func(context.Context, domain.RequestWait, domain.Request) error
	calls     int
}

func (h *scriptedResolutionHandler) Deliver(ctx context.Context, wait domain.RequestWait, request domain.Request) error {
	h.mu.Lock()
	h.calls++
	call := h.onDeliver
	err := h.err
	h.mu.Unlock()
	if call != nil {
		return call(ctx, wait, request)
	}
	return err
}

func (h *scriptedResolutionHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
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
	if handler.count() != 1 {
		t.Fatalf("handler calls = %d, want 1", handler.count())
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
		displayHasArguments(row.Display) || !lastError.Valid ||
		!row.ResolutionSource.Valid || row.ResolutionSource.String != "user" {
		t.Fatalf("void wait = %+v attempts=%d err=%+v", row, attempts, lastError)
	}
	if handler.count() != 2 {
		t.Fatalf("handler calls = %d, want 2", handler.count())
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
	if row.State != "resolved" || attempts != 0 {
		t.Fatalf("409 conflict wait = %+v attempts=%d, want retryable resolved with attempts=0", row, attempts)
	}
	var conflictCancel pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, conflictReq.ID).Scan(&conflictCancel); err != nil || conflictCancel.Valid {
		t.Fatalf("409 conflict recorded cancel intent: %+v err=%v", conflictCancel, err)
	}
}

type deliveryTestRuntime struct {
	mu               sync.Mutex
	inputErr         error
	inputCalls       int
	queryRaw         string
	queryStatus      string
	queryErr         error
	queryCalls       int
	cancelResult     actor.CancelResult
	cancelErr        error
	cancelCalls      int
	cancelBlockFirst bool
	cancelEntered    chan int64
	cancelRelease    chan struct{}
}

func (r *deliveryTestRuntime) setInputErr(err error) {
	r.mu.Lock()
	r.inputErr = err
	r.mu.Unlock()
}
func (r *deliveryTestRuntime) setQuery(raw, status string, err error) {
	r.mu.Lock()
	r.queryRaw, r.queryStatus, r.queryErr = raw, status, err
	r.mu.Unlock()
}
func (r *deliveryTestRuntime) setCancel(result actor.CancelResult, err error) {
	r.mu.Lock()
	r.cancelResult, r.cancelErr = result, err
	r.mu.Unlock()
}
func (r *deliveryTestRuntime) setCancelBlock(entered chan int64, release chan struct{}) {
	r.mu.Lock()
	r.cancelBlockFirst = true
	r.cancelEntered, r.cancelRelease = entered, release
	r.mu.Unlock()
}
func (r *deliveryTestRuntime) cancelCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cancelCalls
}
func (r *deliveryTestRuntime) inputCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inputCalls
}

func (r *deliveryTestRuntime) Ready(context.Context) error { return nil }
func (r *deliveryTestRuntime) Submit(context.Context, actor.SubmitRequest) (actor.Submission, error) {
	return actor.Submission{}, errors.New("not used")
}
func (r *deliveryTestRuntime) Input(_ context.Context, submissionID int64, _ actor.InputRequest) (actor.InputResult, error) {
	r.mu.Lock()
	r.inputCalls++
	err := r.inputErr
	r.mu.Unlock()
	if err != nil {
		return actor.InputResult{}, err
	}
	return actor.InputResult{SubmissionID: submissionID, InputID: "in-1", Accepted: true}, nil
}
func (r *deliveryTestRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	r.mu.Lock()
	r.queryCalls++
	raw, status, err := r.queryRaw, r.queryStatus, r.queryErr
	r.mu.Unlock()
	if err != nil {
		return nil, "", err
	}
	if raw == "" {
		return nil, "", errors.New("query not configured")
	}
	if status == "" {
		status = "running"
	}
	return json.RawMessage(raw), status, nil
}
func (r *deliveryTestRuntime) Cancel(ctx context.Context, submissionID int64, reason string) (actor.CancelResult, error) {
	r.mu.Lock()
	r.cancelCalls++
	call := r.cancelCalls
	result, err := r.cancelResult, r.cancelErr
	block := r.cancelBlockFirst && call == 1
	entered, release := r.cancelEntered, r.cancelRelease
	r.mu.Unlock()
	if block {
		if entered != nil {
			entered <- submissionID
		}
		if release != nil {
			select {
			case <-release:
			case <-ctx.Done():
				return actor.CancelResult{}, ctx.Err()
			}
		}
	}
	if err != nil {
		return actor.CancelResult{}, err
	}
	return result, nil
}

func createResolvedSubmissionWait(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn, requestID string, submissionID int64, pending string, kind string) (domain.Request, uuid.UUID) {
	t.Helper()
	request := createAdmittedRequest(t, ctx, db, conn, requestID, submissionID)
	waitID := insertSubmissionWait(t, ctx, conn, request, pending, kind,
		fmt.Sprintf(`{"id":%q,"kind":%q}`, pending, kind), time.Now().Add(time.Hour))
	resolved, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	})
	if err != nil || !resolved {
		t.Fatalf("resolve wait %s: resolved=%v err=%v", pending, resolved, err)
	}
	return request, waitID
}

func TestWaitDelivererTargetNotFoundConflictDisappearanceAndSubmissionNotFound(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	runtime := &deliveryTestRuntime{}
	handler := worker.SubmissionInputHandler{Store: db, Resolver: fixedResolver{runtime}}
	var logBuffer bytes.Buffer
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil)), MaxAttempts: 1,
		RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	assertNoCancelIntent := func(t *testing.T, requestID uuid.UUID) {
		t.Helper()
		var cancel pgtype.Timestamptz
		if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&cancel); err != nil {
			t.Fatal(err)
		}
		if cancel.Valid {
			t.Fatalf("request %s unexpectedly has cancel intent", requestID)
		}
	}

	t.Run("submission 404 voids with cancel intent", func(t *testing.T) {
		runtime.setInputErr(actor.ErrSubmissionNotFound)
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn, "404-submission", 330, "sub-404", "tool_approval")
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row, attempts, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "void" || attempts != 1 || !row.ClearedAt.Valid ||
			!row.ResolutionSource.Valid || row.ResolutionSource.String != "user" {
			t.Fatalf("submission 404 wait = %+v attempts=%d", row, attempts)
		}
		var cancel pgtype.Timestamptz
		var reason pgtype.Text
		if err := conn.QueryRow(ctx, `SELECT cancel_requested_at, cancel_reason FROM vela.agent_requests WHERE id=$1`, req.ID).
			Scan(&cancel, &reason); err != nil || !cancel.Valid || !reason.Valid || reason.String != "wait_delivery_failed" {
			t.Fatalf("submission 404 cancel intent = %+v / %+v err=%v", cancel, reason, err)
		}
	})

	t.Run("target 404 clears without cancel intent", func(t *testing.T) {
		runtime.setInputErr(actor.ErrInputTargetNotFound)
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn, "404-target", 331, "target-404", "tool_approval")
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row, attempts, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "void" || attempts != 1 || !row.ClearedAt.Valid ||
			!row.ResolutionSource.Valid || row.ResolutionSource.String != "user" {
			t.Fatalf("target 404 wait = %+v attempts=%d", row, attempts)
		}
		assertNoCancelIntent(t, req.ID)
		if current, err := db.GetRequestByID(ctx, req.ID); err != nil || current.Status != "admitted" {
			t.Fatalf("target 404 request = %+v err=%v", current, err)
		}
	})

	t.Run("409 target present retries without void at max attempts", func(t *testing.T) {
		runtime.setInputErr(actor.ErrInputConflict)
		runtime.setQuery(`{"status":"running","pendingInputs":[{"id":"conflict-present"}]}`, "running", nil)
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn, "409-present", 332, "conflict-present", "tool_approval")
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row, attempts, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "resolved" || attempts != 0 || !nextAttempt.Valid {
			t.Fatalf("409 present wait = %+v attempts=%d next=%+v", row, attempts, nextAttempt)
		}
		assertNoCancelIntent(t, req.ID)
		if current, err := db.GetRequestByID(ctx, req.ID); err != nil || current.Status != "admitted" {
			t.Fatalf("409 present request = %+v err=%v", current, err)
		}
		if !strings.Contains(logBuffer.String(), `"result":"retry"`) {
			t.Fatalf("409 present retry audit missing: %s", logBuffer.String())
		}
		// N1 regression: repeated 409 retries must never exhaust max attempts or
		// void/cancel the healthy request (MaxAttempts is 1 here).
		for i := 0; i < 3; i++ {
			if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=$1`, waitID); err != nil {
				t.Fatal(err)
			}
			if err := deliverer.Once(ctx); err != nil {
				t.Fatal(err)
			}
			row, attempts, _, _ = waitColumnsForTest(t, ctx, conn, waitID)
			if row.State != "resolved" || attempts != 0 {
				t.Fatalf("409 repeat %d wait = %+v attempts=%d, want resolved attempts=0", i, row, attempts)
			}
			assertNoCancelIntent(t, req.ID)
			if current, err := db.GetRequestByID(ctx, req.ID); err != nil || current.Status != "admitted" {
				t.Fatalf("409 repeat %d request = %+v err=%v", i, current, err)
			}
		}
	})

	t.Run("409 target disappeared clears without cancel intent", func(t *testing.T) {
		runtime.setInputErr(actor.ErrInputConflict)
		runtime.setQuery(`{"status":"running","pendingInputs":[]}`, "running", nil)
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn, "409-gone", 333, "conflict-gone", "tool_approval")
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row, attempts, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "void" || attempts != 1 || !row.ClearedAt.Valid {
			t.Fatalf("409 gone wait = %+v attempts=%d", row, attempts)
		}
		assertNoCancelIntent(t, req.ID)
		if current, err := db.GetRequestByID(ctx, req.ID); err != nil || current.Status != "admitted" {
			t.Fatalf("409 gone request = %+v err=%v", current, err)
		}
		if !strings.Contains(logBuffer.String(), `"result":"cleared"`) {
			t.Fatalf("409 gone clear audit missing: %s", logBuffer.String())
		}
	})

	t.Run("409 GET failure retries without void at max attempts", func(t *testing.T) {
		runtime.setInputErr(actor.ErrInputConflict)
		runtime.setQuery("", "", errors.New("runtime GET failed"))
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn, "409-get-fail", 334, "conflict-get-fail", "tool_approval")
		if err := deliverer.Once(ctx); err != nil {
			t.Fatal(err)
		}
		row, attempts, nextAttempt, _ := waitColumnsForTest(t, ctx, conn, waitID)
		if row.State != "resolved" || attempts != 0 || !nextAttempt.Valid {
			t.Fatalf("409 GET failure wait = %+v attempts=%d next=%+v", row, attempts, nextAttempt)
		}
		assertNoCancelIntent(t, req.ID)
	})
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

func TestTimeoutVsManualResolveFirstWriterWinsAndLockOrderConcurrency(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	for i := 0; i < 6; i++ {
		request := createAdmittedRequest(t, ctx, db, conn, fmt.Sprintf("timeout-race-%d", i), int64(500+i))
		waitID := insertSubmissionWait(t, ctx, conn, request, fmt.Sprintf("race-%d", i), "tool_approval",
			fmt.Sprintf(`{"id":"race-%d","kind":"tool_approval"}`, i), time.Now().Add(-time.Minute))
		start := make(chan struct{})
		type manualResult struct {
			resolved bool
			err      error
		}
		type timeoutResult struct {
			expired []domain.ExpiredWait
			err     error
		}
		manualCh := make(chan manualResult, 1)
		timeoutCh := make(chan timeoutResult, 1)
		go func() {
			<-start
			resolved, err := db.ResolveWait(ctx, domain.ResolveWaitParams{
				ID: waitID, RequestUUID: request.ID, ResolutionKind: "approve", ResolutionSource: "user",
				Resolution: json.RawMessage(`{"kind":"approve"}`),
			})
			manualCh <- manualResult{resolved: resolved, err: err}
		}()
		go func() {
			<-start
			expired, err := db.ExpireDueWaits(ctx, 10)
			timeoutCh <- timeoutResult{expired: expired, err: err}
		}()
		close(start)
		select {
		case manual := <-manualCh:
			if manual.err != nil {
				t.Fatalf("manual resolve %d failed: %v", i, manual.err)
			}
			timeout := <-timeoutCh
			if timeout.err != nil {
				t.Fatalf("timeout scan %d failed: %v", i, timeout.err)
			}
			row, _, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
			if row.State != "resolved" || !row.ResolutionKind.Valid || !row.ResolutionSource.Valid {
				t.Fatalf("race %d wait = %+v", i, row)
			}
			switch {
			case manual.resolved:
				if row.ResolutionSource.String != "user" || row.ResolutionKind.String != "approve" {
					t.Fatalf("manual winner %d wait = %+v", i, row)
				}
			default:
				if row.ResolutionSource.String != "timeout" || row.ResolutionKind.String != "error" {
					t.Fatalf("timeout winner %d wait = %+v", i, row)
				}
				var payload struct {
					Code string `json:"code"`
				}
				if err := json.Unmarshal(row.Resolution, &payload); err != nil || payload.Code != "expired" {
					t.Fatalf("timeout winner %d payload = %s err=%v", i, row.Resolution, err)
				}
			}
			// Drain the resolved wait out of the delivery queue so later
			// accept/void claim checks see only the intended wait.
			if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
				SET state='accepted', accepted_at=clock_timestamp()
				WHERE id=$1 AND state='resolved'`, waitID); err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout vs manual resolve deadlocked")
		}
	}

	// Concurrent accept/void/timeout must serialize on request-then-wait lock
	// order, with exactly one terminal writer winning.
	for i := 0; i < 6; i++ {
		req, waitID := createResolvedSubmissionWait(t, ctx, db, conn,
			fmt.Sprintf("accept-void-%d", i), int64(520+i), fmt.Sprintf("av-%d", i), "tool_approval")
		claims, err := db.ClaimDueWaits(ctx, "av-worker", time.Minute, 10)
		if err != nil || len(claims) != 1 || claims[0].Wait.ID != waitID {
			t.Fatalf("accept/void claim %d = %+v err=%v", i, claims, err)
		}
		start := make(chan struct{})
		acceptCh := make(chan struct {
			ok  bool
			err error
		}, 1)
		voidCh := make(chan struct {
			ok  bool
			err error
		}, 1)
		go func() {
			<-start
			ok, err := db.AcceptWait(ctx, waitID, claims[0].ClaimGen)
			acceptCh <- struct {
				ok  bool
				err error
			}{ok, err}
		}()
		go func() {
			<-start
			ok, err := db.VoidWaitDelivery(ctx, waitID, claims[0].ClaimGen, "race void", "wait_delivery_failed")
			voidCh <- struct {
				ok  bool
				err error
			}{ok, err}
		}()
		timeoutCh := make(chan error, 1)
		go func() {
			<-start
			_, err := db.ExpireDueWaits(ctx, 10)
			timeoutCh <- err
		}()
		close(start)
		select {
		case accept := <-acceptCh:
			if accept.err != nil {
				t.Fatalf("accept %d failed: %v", i, accept.err)
			}
			void := <-voidCh
			if void.err != nil {
				t.Fatalf("void %d failed: %v", i, void.err)
			}
			if err := <-timeoutCh; err != nil {
				t.Fatalf("timeout scan %d failed: %v", i, err)
			}
			if accept.ok == void.ok {
				t.Fatalf("accept/void %d both or neither won: accept=%v void=%v", i, accept.ok, void.ok)
			}
			row, _, _, _ := waitColumnsForTest(t, ctx, conn, waitID)
			if accept.ok && row.State != "accepted" {
				t.Fatalf("accept won %d but wait = %+v", i, row)
			}
			if void.ok && row.State != "void" {
				t.Fatalf("void won %d but wait = %+v", i, row)
			}
			var cancel pgtype.Timestamptz
			if err := conn.QueryRow(ctx, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&cancel); err != nil {
				t.Fatal(err)
			}
			if cancel.Valid != void.ok {
				t.Fatalf("accept/void %d cancel intent = %v, voidWon=%v", i, cancel.Valid, void.ok)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent accept/void/timeout deadlocked")
		}
	}
}

func TestWaitDelivererPerItemLeaseSlowFirstDoesNotReclaimLater(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	_, wait1 := createResolvedSubmissionWait(t, ctx, db, conn, "slow-first", 340, "slow-1", "tool_approval")
	_, wait2 := createResolvedSubmissionWait(t, ctx, db, conn, "slow-second", 341, "slow-2", "tool_approval")
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET next_attempt_at=clock_timestamp()-interval '2 seconds' WHERE id=$1`, wait1); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=$1`, wait2); err != nil {
		t.Fatal(err)
	}
	entered := make(chan uuid.UUID, 1)
	release := make(chan struct{})
	handler := &scriptedResolutionHandler{}
	handler.onDeliver = func(ctx context.Context, wait domain.RequestWait, _ domain.Request) error {
		if wait.ID == wait1 {
			entered <- wait.ID
			<-release
		}
		return nil
	}
	deliverer := &worker.WaitDeliverer{
		Store: db, Handlers: worker.ResolutionHandlers{"submission_input": handler},
		Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		Batch:  2, Lease: 50 * time.Millisecond, MaxAttempts: 5,
	}
	done := make(chan error, 1)
	go func() { done <- deliverer.Once(ctx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first wait never entered handler")
	}
	time.Sleep(120 * time.Millisecond)
	var state string
	var claimGen int64
	var leaseOwner pgtype.Text
	var attempts int
	if err := conn.QueryRow(ctx, `SELECT state, claim_gen, lease_owner, delivery_attempts
		FROM vela.request_waits WHERE id=$1`, wait2).Scan(&state, &claimGen, &leaseOwner, &attempts); err != nil {
		t.Fatal(err)
	}
	if state != "resolved" || claimGen != 0 || leaseOwner.Valid || attempts != 0 {
		t.Fatalf("later wait was leased/reclaimed during slow first item: state=%s gen=%d owner=%+v attempts=%d",
			state, claimGen, leaseOwner, attempts)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	row, attempts, _, _ := waitColumnsForTest(t, ctx, conn, wait2)
	if row.State != "accepted" || attempts != 0 {
		t.Fatalf("second wait after slow first = %+v attempts=%d", row, attempts)
	}
	if row.ID != wait2 {
		t.Fatalf("unexpected wait id %s", row.ID)
	}
	// Both items should have been processed once (handler called twice).
	if handler.count() != 2 {
		t.Fatalf("handler calls = %d, want 2", handler.count())
	}
	if claims, err := db.ClaimDueWaits(ctx, "check", time.Second, 10); err != nil || len(claims) != 0 {
		t.Fatalf("later wait left claimable: claims=%+v err=%v", claims, err)
	}
}

func TestCancelerPerItemLeaseSlowFirstDoesNotInflateLaterAttempts(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	req1 := createAdmittedRequest(t, ctx, db, conn, "cancel-slow-first", 350)
	req2 := createAdmittedRequest(t, ctx, db, conn, "cancel-slow-second", 351)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp()-interval '2 seconds', cancel_reason='parent_settled'
		WHERE id=$1`, req1.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp()-interval '1 second', cancel_reason='parent_settled'
		WHERE id=$1`, req2.ID); err != nil {
		t.Fatal(err)
	}
	runtime := &deliveryTestRuntime{cancelResult: actor.CancelResult{State: "aborted"}}
	entered := make(chan int64, 1)
	release := make(chan struct{})
	runtime.setCancelBlock(entered, release)
	var logBuffer bytes.Buffer
	canceler := &worker.Canceler{
		Store: db, Resolver: fixedResolver{runtime},
		Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil)),
		Batch:  2, Lease: 50 * time.Millisecond, MaxAttempts: 5,
	}
	done := make(chan error, 1)
	go func() { done <- canceler.Once(ctx) }()
	select {
	case submission := <-entered:
		if submission != 350 {
			t.Fatalf("entered cancel submission = %d, want 350", submission)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first cancel never entered runtime Cancel")
	}
	time.Sleep(120 * time.Millisecond)
	var claimGen int64
	var attempts int
	var next pgtype.Timestamptz
	var accepted pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT cancel_claim_gen, cancel_attempts, cancel_next_attempt_at, cancel_accepted_at
		FROM vela.agent_requests WHERE id=$1`, req2.ID).Scan(&claimGen, &attempts, &next, &accepted); err != nil {
		t.Fatal(err)
	}
	if claimGen != 0 || attempts != 0 || next.Valid || accepted.Valid {
		t.Fatalf("later cancel request was leased/reclaimed during slow first item: gen=%d attempts=%d next=%+v accepted=%+v",
			claimGen, attempts, next, accepted)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if runtime.cancelCount() != 2 {
		t.Fatalf("cancel calls = %d, want 2", runtime.cancelCount())
	}
	for _, id := range []uuid.UUID{req1.ID, req2.ID} {
		var accepted pgtype.Timestamptz
		var attempts int
		var claimGen int64
		if err := conn.QueryRow(ctx, `SELECT cancel_accepted_at, cancel_attempts, cancel_claim_gen
			FROM vela.agent_requests WHERE id=$1`, id).Scan(&accepted, &attempts, &claimGen); err != nil {
			t.Fatal(err)
		}
		if !accepted.Valid || attempts != 0 || claimGen != 1 {
			t.Fatalf("request %s cancel state accepted=%+v attempts=%d gen=%d", id, accepted, attempts, claimGen)
		}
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

func TestCancelerAdmittedRetryBackoffAndUnconfirmed(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "cancel-admitted", 308)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='wait_delivery_failed'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	runtime := &deliveryTestRuntime{cancelErr: errors.New("runtime unavailable")}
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
	if runtime.cancelCount() != 1 {
		t.Fatalf("cancel calls = %d, want 1", runtime.cancelCount())
	}
	var status string
	var attempts int
	var claimGen int64
	var nextAttempt pgtype.Timestamptz
	if err := conn.QueryRow(ctx, `SELECT status, cancel_attempts, cancel_claim_gen, cancel_next_attempt_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &attempts, &claimGen, &nextAttempt); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" || attempts != 1 || claimGen != 1 || !nextAttempt.Valid || !nextAttempt.Time.After(now) {
		t.Fatalf("after first cancel attempt = status:%s attempts:%d gen:%d next:%+v", status, attempts, claimGen, nextAttempt)
	}
	// A second immediate loop tick must not busy-loop before the backoff/lease.
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.cancelCount() != 1 {
		t.Fatalf("canceler retried before backoff elapsed: calls=%d", runtime.cancelCount())
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_next_attempt_at = clock_timestamp() - interval '1 second' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if runtime.cancelCount() != 2 {
		t.Fatalf("cancel calls = %d, want 2", runtime.cancelCount())
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Q7: wait_delivery_failed final reason overrides cancel_unconfirmed.
	if current.Status != "failed" || current.LastError == nil || *current.LastError != "wait_delivery_failed" ||
		current.CancelNextAttemptAt != nil || current.CancelAttempts != 2 || current.CancelClaimGen != 2 {
		t.Fatalf("cancel unconfirmed request = %+v", current)
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(current.Result, &result); err != nil ||
		result.Status != "actor_failed" || result.Reason != "wait_delivery_failed" {
		t.Fatalf("cancel wait_delivery_failed result = %s err=%v", current.Result, err)
	}
	logs := logBuffer.String()
	if !strings.Contains(logs, `"audit_event":"request.cancel"`) ||
		!strings.Contains(logs, `"state":"cancel_unconfirmed"`) ||
		!strings.Contains(logs, `"attempt":2`) {
		t.Fatalf("cancel audit missing: %s", logs)
	}
}

func TestCancelerExplicitTenantReasonMaxSettlesUnconfirmed(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "cancel-tenant-reason", 311)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='parent_settled'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	runtime := &deliveryTestRuntime{cancelErr: errors.New("runtime unavailable")}
	canceler := &worker.Canceler{
		Store: db, Resolver: fixedResolver{runtime}, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		MaxAttempts: 1, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
	}
	if err := canceler.Once(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != "failed" || current.LastError == nil || *current.LastError != "cancel_unconfirmed" ||
		current.CancelAttempts != 1 || current.CancelAcceptedAt != nil {
		t.Fatalf("explicit reason cancel max request = %+v", current)
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(current.Result, &result); err != nil ||
		result.Status != "actor_failed" || result.Reason != "cancel_unconfirmed" {
		t.Fatalf("explicit reason cancel max result = %s err=%v", current.Result, err)
	}
}

func TestSettleRequestQ7WaitDeliveryFailedOverride(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createAdmittedRequest(t, ctx, db, conn, "q7-settle", 312)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='wait_delivery_failed'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed",
		Result:    json.RawMessage(`{"status":"unanswered","reason":"aborted"}`),
		LastError: "actor aborted",
	}); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(current.Result, &result); err != nil ||
		result.Status != "actor_failed" || result.Reason != "wait_delivery_failed" {
		t.Fatalf("Q7 final result = %s err=%v", current.Result, err)
	}
	if current.LastError == nil || *current.LastError != "wait_delivery_failed" {
		t.Fatalf("Q7 final lastError = %+v", current.LastError)
	}

	other := createAdmittedRequest(t, ctx, db, conn, "q7-explicit", 313)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason='parent_settled'
		WHERE id=$1`, other.ID); err != nil {
		t.Fatal(err)
	}
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: other.ID, Status: "failed",
		Result:    json.RawMessage(`{"status":"unanswered","reason":"aborted"}`),
		LastError: "actor aborted",
	}); err != nil {
		t.Fatal(err)
	}
	current, err = db.GetRequestByID(ctx, other.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(current.Result, &result); err != nil ||
		result.Status != "unanswered" || result.Reason != "aborted" {
		t.Fatalf("explicit reason result changed = %s err=%v", current.Result, err)
	}
	if current.LastError == nil || *current.LastError != "actor aborted" {
		t.Fatalf("explicit reason lastError changed = %+v", current.LastError)
	}
}

func TestCancelerAdmittedSuccessStaysAcceptedAndIsNotRetried(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	for i, state := range []string{"settled", "aborted"} {
		t.Run(state, func(t *testing.T) {
			request := createAdmittedRequest(t, ctx, db, conn, fmt.Sprintf("cancel-success-%d", i), int64(360+i))
			if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
				SET cancel_requested_at=clock_timestamp(), cancel_reason='test'
				WHERE id=$1`, request.ID); err != nil {
				t.Fatal(err)
			}
			runtime := &deliveryTestRuntime{cancelResult: actor.CancelResult{State: state}}
			var logBuffer bytes.Buffer
			now := time.Now().UTC()
			canceler := &worker.Canceler{
				Store: db, Resolver: fixedResolver{runtime}, Logger: slog.New(slog.NewJSONHandler(&logBuffer, nil)),
				MaxAttempts: 1, RetryBase: time.Second, RetryMax: time.Minute, Lease: time.Minute,
				Now: func() time.Time { return now },
			}
			if err := canceler.Once(ctx); err != nil {
				t.Fatal(err)
			}
			if runtime.cancelCount() != 1 {
				t.Fatalf("cancel calls = %d, want 1", runtime.cancelCount())
			}
			current, err := db.GetRequestByID(ctx, request.ID)
			if err != nil {
				t.Fatal(err)
			}
			if current.Status != "admitted" || current.CancelAttempts != 0 ||
				current.CancelAcceptedAt == nil || current.CancelNextAttemptAt != nil ||
				current.CancelClaimGen != 1 {
				t.Fatalf("successful cancel request = %+v", current)
			}
			if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
				SET cancel_next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=$1`, request.ID); err != nil {
				t.Fatal(err)
			}
			if err := canceler.Once(ctx); err != nil {
				t.Fatal(err)
			}
			if runtime.cancelCount() != 1 {
				t.Fatalf("accepted cancel was re-sent: calls=%d", runtime.cancelCount())
			}
			current, err = db.GetRequestByID(ctx, request.ID)
			if err != nil {
				t.Fatal(err)
			}
			if current.Status != "admitted" || current.CancelAttempts != 0 {
				t.Fatalf("accepted cancel was retried/settled after max: %+v", current)
			}
			if !strings.Contains(logBuffer.String(), `"audit_event":"request.cancel"`) ||
				!strings.Contains(logBuffer.String(), `"state":"`+state+`"`) {
				t.Fatalf("cancel success audit missing: %s", logBuffer.String())
			}
		})
	}
}

type racingDispatchRuntime struct {
	submitCalls   int
	submitEntered chan struct{}
	submitRelease chan struct{}
	enteredOnce   sync.Once
	mu            sync.Mutex
	cancelCalls   []int64
	cancelReasons []string
}

func (r *racingDispatchRuntime) Ready(context.Context) error { return nil }
func (r *racingDispatchRuntime) Submit(ctx context.Context, input actor.SubmitRequest) (actor.Submission, error) {
	r.mu.Lock()
	r.submitCalls++
	r.mu.Unlock()
	r.enteredOnce.Do(func() { close(r.submitEntered) })
	select {
	case <-r.submitRelease:
	case <-ctx.Done():
		return actor.Submission{}, ctx.Err()
	}
	return actor.Submission{SubmissionID: 901, RequestID: input.RequestID}, nil
}
func (r *racingDispatchRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("not used")
}
func (r *racingDispatchRuntime) Cancel(_ context.Context, submissionID int64, reason string) (actor.CancelResult, error) {
	r.mu.Lock()
	r.cancelCalls = append(r.cancelCalls, submissionID)
	r.cancelReasons = append(r.cancelReasons, reason)
	r.mu.Unlock()
	return actor.CancelResult{State: "aborted"}, nil
}
func (r *racingDispatchRuntime) snapshot() (int, []int64, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.submitCalls, append([]int64(nil), r.cancelCalls...), append([]string(nil), r.cancelReasons...)
}

type oneMessageDispatchStream struct {
	message stream.Message
	mu      sync.Mutex
	sent    bool
	acked   chan string
}

func (s *oneMessageDispatchStream) Read(ctx context.Context, _ time.Duration, _ int64) ([]stream.Message, error) {
	s.mu.Lock()
	if !s.sent {
		s.sent = true
		msg := s.message
		s.mu.Unlock()
		return []stream.Message{msg}, nil
	}
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(10 * time.Millisecond):
		return nil, nil
	}
}
func (s *oneMessageDispatchStream) Claim(context.Context, time.Duration, string, int64) ([]stream.Message, string, error) {
	return nil, "0-0", nil
}
func (s *oneMessageDispatchStream) Ack(_ context.Context, id string) error {
	select {
	case s.acked <- id:
	default:
	}
	return nil
}

func TestDispatchCancelRaceCancelsOrphanRuntimeRun(t *testing.T) {
	for _, legacy := range []bool{true, false} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			testDispatchCancelRace(t, legacy, "wait_delivery_failed")
		})
	}
	t.Run("emergency_stop", func(t *testing.T) { testDispatchCancelRace(t, false, "emergency_stop") })
}

func testDispatchCancelRace(t *testing.T, legacy bool, cancelReason string) {
	ctx, db, conn := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	request, created, err := db.CreateRequest(ctx, "integration", agentID, "dispatch-cancel-race", "default", "hello")
	if err != nil || !created {
		t.Fatalf("create queued request: created=%v err=%v", created, err)
	}
	runtime := &racingDispatchRuntime{
		submitEntered: make(chan struct{}),
		submitRelease: make(chan struct{}),
	}
	streamStub := &oneMessageDispatchStream{
		message: stream.Message{ID: "race-1", Values: map[string]any{"aggregate_id": request.ID.String()}},
		acked:   make(chan string, 1),
	}
	dispatcher := &worker.Dispatcher{
		Store: db, Stream: streamStub, Resolver: fixedResolver{runtime},
		MinIdle: time.Second, Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	}
	if legacy {
		// Preserve the compensation test for a store without claim support.
		dispatcher.Store = struct{ worker.DispatchStore }{db}
	} else {
		dispatcher.Canceler = &worker.Canceler{Store: db, Resolver: dispatcher.Resolver, Logger: dispatcher.Logger}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- dispatcher.Run(runCtx) }()
	select {
	case <-runtime.submitEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("dispatcher never submitted")
	}
	if !legacy {
		var claimed bool
		err := conn.QueryRow(ctx, `SELECT EXISTS (
 SELECT FROM vela.dispatch_claims c JOIN vela.actor_bindings b ON b.id=c.binding_id
 WHERE c.request_id=$1 AND c.fence_epoch=-1 AND b.aggregate_id IS NULL
 AND NOT EXISTS (SELECT FROM vela.actor_config_assignments x WHERE x.binding_id=b.id))`, request.ID).Scan(&claimed)
		if err != nil || !claimed {
			t.Fatalf("non-opt-in shared Submit missing claim: %v", err)
		}
	}
	// Try local settlement while Submit is still in flight.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET cancel_requested_at=clock_timestamp(), cancel_reason=$2
		WHERE id=$1`, request.ID, cancelReason); err != nil {
		t.Fatal(err)
	}
	settled, err := db.SettleQueuedCancellations(ctx, 10)
	want := 0
	if legacy || cancelReason == "emergency_stop" {
		want = 1
	}
	if err != nil || len(settled) != want {
		t.Fatalf("queued cancellation settled=%+v err=%v", settled, err)
	}
	close(runtime.submitRelease)
	eventually(t, 5*time.Second, func() bool {
		_, cancels, _ := runtime.snapshot()
		return len(cancels) == 1
	})
	select {
	case id := <-streamStub.acked:
		if id != "race-1" {
			t.Fatalf("acked message = %q", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("raced dispatch message was not ACKed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	submits, cancels, reasons := runtime.snapshot()
	if submits != 1 || len(cancels) != 1 || cancels[0] != 901 || reasons[0] != cancelReason {
		t.Fatalf("runtime race result submits=%d cancels=%v reasons=%v", submits, cancels, reasons)
	}
	current, err := db.GetRequestByID(ctx, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !legacy && cancelReason != "emergency_stop" {
		if current.Status != "admitted" || current.ActorSubmissionID == nil || *current.ActorSubmissionID != 901 || current.CancelAcceptedAt == nil {
			t.Fatalf("claimed race = %+v", current)
		}
		return
	}
	if current.Status != "failed" || current.ActorSubmissionID != nil {
		t.Fatalf("raced request = %+v", current)
	}
}
