//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func compactJSON(t *testing.T, raw []byte) string {
	t.Helper()
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		t.Fatal(err)
	}
	return compact.String()
}

func canonicalJSON(t *testing.T, raw []byte) string {
	t.Helper()
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func createHarvestRequest(t *testing.T, ctx context.Context, db *store.Store, conn *pgx.Conn, requestID, callbackURL string) domain.Request {
	t.Helper()
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	var url *string
	if callbackURL != "" {
		url = &callbackURL
	}
	request, created, err := db.CreateRequestWithCallbackEndpoint(
		ctx, "integration", agentID, requestID, "default", "hello", url)
	if err != nil || !created {
		t.Fatalf("create request: created=%v err=%v", created, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET status='admitted', actor_submission_id=42 WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	return request
}

func TestRequestHarvestSettlesAfterStepsAndBeforeCallback(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/harvest", "secret", 1000, []string{"request.completed"})
	request := createHarvestRequest(t, ctx, db, conn, "harvest-order", endpoint.URL)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET runtime_state='interrupted' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	var updatedBefore time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&updatedBefore); err != nil {
		t.Fatal(err)
	}

	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	var status, harvestState string
	var runtimeState *string
	var observedAt time.Time
	if err := conn.QueryRow(ctx, `SELECT status, harvest_state, runtime_state, runtime_observed_at
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &harvestState, &runtimeState, &observedAt); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" || harvestState != "pending" {
		t.Fatalf("staged request status/state = %s/%s", status, harvestState)
	}
	if runtimeState != nil {
		t.Fatalf("stale interrupted runtime_state was not cleared: %q", *runtimeState)
	}
	if observedAt.IsZero() {
		t.Fatal("staging did not advance runtime_observed_at")
	}
	var callbacks int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries WHERE request_id=$1`, request.ID).Scan(&callbacks); err != nil {
		t.Fatal(err)
	}
	if callbacks != 0 {
		t.Fatalf("callback written before harvest completed: %d", callbacks)
	}
	admitted, err := db.ListAdmitted(ctx, uuid.Nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range admitted {
		if item.ID == request.ID {
			t.Fatal("pending harvest request is still reconcilable")
		}
	}

	claims, err := db.ClaimPendingHarvests(ctx, "worker-a", 30*time.Second, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(claims) != 1 {
		t.Fatalf("claims = %d, want 1", len(claims))
	}
	if claims[0].Settlement.Status != "completed" || compactJSON(t, claims[0].Settlement.Result) != `{"status":"done"}` {
		t.Fatalf("staged settlement = %+v", claims[0].Settlement)
	}
	if claims[0].LeaseOwner != "worker-a" || claims[0].DeadlineAt.IsZero() {
		t.Fatalf("claim lease/deadline = %q/%v", claims[0].LeaseOwner, claims[0].DeadlineAt)
	}
	var updatedAfter time.Time
	if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&updatedAfter); err != nil {
		t.Fatal(err)
	}
	if !updatedBefore.Equal(updatedAfter) {
		t.Fatalf("harvest bookkeeping bumped updated_at: %v -> %v", updatedBefore, updatedAfter)
	}
	second, err := db.ClaimPendingHarvests(ctx, "worker-b", 30*time.Second, 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 0 {
		t.Fatalf("second worker claimed a held lease: %+v", second)
	}

	ok, err := db.CompleteHarvest(ctx, claims[0], json.RawMessage(`{"toolCalls":"complete"}`), false)
	if err != nil || !ok {
		t.Fatalf("complete harvest ok=%v err=%v", ok, err)
	}
	var harvest []byte
	if err := conn.QueryRow(ctx, `SELECT status, harvest_state, harvest
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &harvestState, &harvest); err != nil {
		t.Fatal(err)
	}
	if status != "completed" || harvestState != "done" {
		t.Fatalf("settled request status/state = %s/%s", status, harvestState)
	}
	if compactJSON(t, harvest) != `{"toolCalls":"complete"}` {
		t.Fatalf("harvest = %s", harvest)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries WHERE request_id=$1`, request.ID).Scan(&callbacks); err != nil {
		t.Fatal(err)
	}
	if callbacks != 1 {
		t.Fatalf("callback deliveries after settlement = %d, want 1", callbacks)
	}
}

func TestCompleteHarvestFencesReclaimedLeaseWithSameOwner(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "harvest-lease", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(ctx, "same-owner", 30*time.Second, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	if claims[0].LeaseExpiresAt.IsZero() {
		t.Fatal("claim did not return the lease expiry")
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET harvest_lease_expires_at = clock_timestamp() - interval '1 second'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := db.ClaimPendingHarvests(ctx, "same-owner", 30*time.Second, 8)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaimed claims = %d err=%v", len(reclaimed), err)
	}
	if reclaimed[0].LeaseOwner != "same-owner" || reclaimed[0].LeaseToken == uuid.Nil ||
		reclaimed[0].LeaseToken == claims[0].LeaseToken {
		t.Fatalf("reclaimed lease = %+v, old = %+v", reclaimed[0], claims[0])
	}
	// A stale claim has the same owner and may even have the same expiry, but
	// its old claim token must not settle over the new owner.
	ok, err := db.CompleteHarvest(ctx, claims[0], json.RawMessage(`{"toolCalls":"complete"}`), false)
	if err != nil || ok {
		t.Fatalf("stale same-owner completion ok=%v err=%v", ok, err)
	}
	var status string
	if err := conn.QueryRow(ctx, `SELECT status FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" {
		t.Fatalf("stale completion settled request: %s", status)
	}
	ok, err = db.CompleteHarvest(ctx, reclaimed[0], json.RawMessage(`{"toolCalls":"unavailable"}`), false)
	if err != nil || !ok {
		t.Fatalf("reclaimed completion ok=%v err=%v", ok, err)
	}
}

func TestPendingHarvestLeaseTracksDeadlineAndReleaseFence(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "harvest-lease-deadline", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(ctx, "lease-owner", 30*time.Second, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	claim := claims[0]
	if !claim.LeaseExpiresAt.After(claim.DeadlineAt.Add(29*time.Second)) ||
		claim.LeaseExpiresAt.After(claim.DeadlineAt.Add(31*time.Second)) {
		t.Fatalf("fresh lease expiry %v, deadline %v, want deadline + 30s", claim.LeaseExpiresAt, claim.DeadlineAt)
	}
	stale := claim
	stale.LeaseExpiresAt = stale.LeaseExpiresAt.Add(time.Second)
	released, err := db.ReleaseHarvestClaim(ctx, stale)
	if err != nil || released {
		t.Fatalf("release with wrong expiry released=%v err=%v", released, err)
	}
	var owner string
	if err := conn.QueryRow(ctx, `SELECT harvest_lease_owner FROM vela.agent_requests WHERE id=$1`,
		request.ID).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	if owner != "lease-owner" {
		t.Fatalf("stale release changed lease owner to %q", owner)
	}

	released, err = db.ReleaseHarvestClaim(ctx, claim)
	if err != nil || !released {
		t.Fatalf("early current lease release released=%v err=%v", released, err)
	}
	reclaimed, err := db.ClaimPendingHarvests(ctx, "lease-owner", 30*time.Second, 8)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaimed = %d err=%v", len(reclaimed), err)
	}
	if reclaimed[0].LeaseToken == uuid.Nil || reclaimed[0].LeaseToken == claim.LeaseToken {
		t.Fatalf("early reclaim token = %s, old = %s", reclaimed[0].LeaseToken, claim.LeaseToken)
	}
	released, err = db.ReleaseHarvestClaim(ctx, claim)
	if err != nil || released {
		t.Fatalf("stale owner release after reclaim released=%v err=%v", released, err)
	}
	released, err = db.ReleaseHarvestClaim(ctx, reclaimed[0])
	if err != nil || !released {
		t.Fatalf("current lease release released=%v err=%v", released, err)
	}
	var leaseOwner, leaseExpires *string
	if err := conn.QueryRow(ctx, `SELECT harvest_lease_owner::text, harvest_lease_expires_at::text
FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&leaseOwner, &leaseExpires); err != nil {
		t.Fatal(err)
	}
	if leaseOwner != nil || leaseExpires != nil {
		t.Fatalf("released lease owner/expiry = %v/%v", leaseOwner, leaseExpires)
	}

	// An already expired deadline needs only the recovery grace period. It
	// must not inherit the original full harvest timeout as lease duration.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET harvest_deadline_at = clock_timestamp() - interval '1 hour' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	claims, err = db.ClaimPendingHarvests(ctx, "expired-owner", 30*time.Second, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("expired claims = %d err=%v", len(claims), err)
	}
	if claims[0].LeaseExpiresAt.Before(before.Add(29*time.Second)) ||
		claims[0].LeaseExpiresAt.After(time.Now().Add(31*time.Second)) {
		t.Fatalf("expired deadline lease expiry = %v, want about 30s", claims[0].LeaseExpiresAt)
	}
}

func TestClaimPendingHarvestsQuarantinesCorruptRowsUnderSingleClaimLimit(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	valid := createHarvestRequest(t, ctx, db, conn, "harvest-valid-row", "")
	secondValid := createHarvestRequest(t, ctx, db, conn, "harvest-second-valid-row", "")
	malformed := createHarvestRequest(t, ctx, db, conn, "harvest-malformed-row", "")
	invalid := createHarvestRequest(t, ctx, db, conn, "harvest-invalid-row", "")
	for _, id := range []uuid.UUID{valid.ID, secondValid.ID, malformed.ID, invalid.ID} {
		if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
			ID: id, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
		}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET pending_settlement='[]'::jsonb WHERE id=$1`, malformed.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET pending_settlement=$2::jsonb WHERE id=$1`, invalid.ID,
		`{"id":"`+valid.ID.String()+`","status":"queued"}`); err != nil {
		t.Fatal(err)
	}
	// Keep both corrupt rows ahead of every valid row in the claim order.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET harvest_deadline_at = clock_timestamp() - interval '2 hours' WHERE id=$1`, malformed.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET harvest_deadline_at = clock_timestamp() - interval '1 hour' WHERE id=$1`, invalid.ID); err != nil {
		t.Fatal(err)
	}

	type lease struct {
		owner  string
		expiry time.Time
		token  uuid.UUID
	}
	readLease := func(id uuid.UUID) lease {
		t.Helper()
		var got lease
		if err := conn.QueryRow(ctx, `SELECT harvest_lease_owner, harvest_lease_expires_at,
harvest_claim_token FROM vela.agent_requests WHERE id=$1`, id).Scan(&got.owner, &got.expiry, &got.token); err != nil {
			t.Fatal(err)
		}
		if got.owner == "" || got.token == uuid.Nil {
			t.Fatalf("request %s has no fenced quarantine lease: %+v", id, got)
		}
		return got
	}
	claimOne := func() []domain.HarvestClaim {
		t.Helper()
		claims, err := db.ClaimPendingHarvests(ctx, "isolation-worker", 30*time.Second, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(claims) > 1 {
			t.Fatalf("single-claim poll returned %+v", claims)
		}
		return claims
	}

	// Each corrupt row consumes one claim and then remains leased. The next
	// poll must progress instead of selecting and releasing the same row.
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("malformed row claim = %+v, want quarantine only", claims)
	}
	malformedBefore := readLease(malformed.ID)
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("invalid row claim = %+v, want quarantine only", claims)
	}
	invalidBefore := readLease(invalid.ID)

	first := claimOne()
	if len(first) != 1 || first[0].Request.ID != valid.ID {
		t.Fatalf("first valid claim = %+v, want %s", first, valid.ID)
	}
	second := claimOne()
	if len(second) != 1 || second[0].Request.ID != secondValid.ID {
		t.Fatalf("second valid claim = %+v, want %s", second, secondValid.ID)
	}
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("claims while all rows are leased = %+v", claims)
	}

	// Expiry permits a fenced recheck of each corrupt row. The replacement
	// token must not reuse the old quarantine claim, and valid leases stay held.
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET harvest_lease_expires_at = clock_timestamp() - interval '1 second'
WHERE id IN ($1::uuid, $2::uuid)`, malformed.ID, invalid.ID); err != nil {
		t.Fatal(err)
	}
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("expired malformed row claim = %+v", claims)
	}
	malformedAfter := readLease(malformed.ID)
	if malformedAfter.token == malformedBefore.token {
		t.Fatal("corrupt-row recheck reused the old claim token")
	}
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("expired invalid row claim = %+v", claims)
	}
	invalidAfter := readLease(invalid.ID)
	if invalidAfter.token == invalidBefore.token {
		t.Fatal("invalid-row recheck reused the old claim token")
	}
	if claims := claimOne(); len(claims) != 0 {
		t.Fatalf("claims after corrupt-row rechecks = %+v", claims)
	}

	// Valid rows remain completable and reclaimable with their exact leases.
	for _, claim := range append(first, second...) {
		released, err := db.ReleaseHarvestClaim(ctx, claim)
		if err != nil || !released {
			t.Fatalf("release valid request %s released=%v err=%v", claim.Request.ID, released, err)
		}
	}
	gotValid := make(map[uuid.UUID]bool, 2)
	for range 2 {
		claims := claimOne()
		if len(claims) != 1 {
			t.Fatalf("valid reclaim after quarantine = %+v", claims)
		}
		gotValid[claims[0].Request.ID] = true
	}
	if !gotValid[valid.ID] || !gotValid[secondValid.ID] {
		t.Fatalf("reclaimed valid requests = %v, want %s and %s", gotValid, valid.ID, secondValid.ID)
	}
	for _, id := range []uuid.UUID{malformed.ID, invalid.ID} {
		readLease(id)
	}
}

func TestHarvestTimeoutAppendsLastErrorDiagnostic(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	completed := createHarvestRequest(t, ctx, db, conn, "harvest-timeout-completed", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: completed.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	failed := createHarvestRequest(t, ctx, db, conn, "harvest-timeout-failed", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: failed.ID, Status: "failed", Result: json.RawMessage(`{"status":"failed"}`),
		LastError: "actor submission failed",
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(ctx, "timeout-worker", time.Minute, 8)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	for _, claim := range claims {
		ok, err := db.CompleteHarvest(ctx, claim, json.RawMessage(`{}`), true)
		if err != nil || !ok {
			t.Fatalf("complete %s ok=%v err=%v", claim.Request.ID, ok, err)
		}
	}
	var completedError, failedError *string
	if err := conn.QueryRow(ctx, `SELECT last_error FROM vela.agent_requests WHERE id=$1`, completed.ID).Scan(&completedError); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT last_error FROM vela.agent_requests WHERE id=$1`, failed.ID).Scan(&failedError); err != nil {
		t.Fatal(err)
	}
	if completedError == nil || *completedError != "request harvest timed out" {
		t.Fatalf("completed lastError = %v", completedError)
	}
	if failedError == nil || *failedError != "actor submission failed; request harvest timed out" {
		t.Fatalf("failed lastError = %v, want the runtime reason preserved", failedError)
	}
}

func TestPendingHarvestCannotBeRestagedOrSettledDirectly(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "harvest-guard", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done","result":"first"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	var deadlineBefore time.Time
	var pendingBefore []byte
	if err := conn.QueryRow(ctx, `SELECT harvest_deadline_at, pending_settlement
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&deadlineBefore, &pendingBefore); err != nil {
		t.Fatal(err)
	}
	err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"failed","result":"second"}`),
	}, time.Minute)
	if !errors.Is(err, domain.ErrHarvestPending) {
		t.Fatalf("restage error = %v, want ErrHarvestPending", err)
	}
	var deadlineAfter time.Time
	var pendingAfter []byte
	if err := conn.QueryRow(ctx, `SELECT harvest_deadline_at, pending_settlement
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&deadlineAfter, &pendingAfter); err != nil {
		t.Fatal(err)
	}
	if !deadlineBefore.Equal(deadlineAfter) || string(pendingBefore) != string(pendingAfter) {
		t.Fatalf("restage changed deadline/pending: %v -> %v, %s -> %s",
			deadlineBefore, deadlineAfter, pendingBefore, pendingAfter)
	}
	err = db.SettleRequestWithHarvest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"failed"}`),
	}, json.RawMessage(`{"toolCalls":"unavailable"}`))
	if !errors.Is(err, domain.ErrHarvestPending) {
		t.Fatalf("direct settle error = %v, want ErrHarvestPending", err)
	}
	err = db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"failed"}`),
	})
	if !errors.Is(err, domain.ErrHarvestPending) {
		t.Fatalf("generic direct settle error = %v, want ErrHarvestPending", err)
	}
	var status string
	if err := conn.QueryRow(ctx, `SELECT status FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" {
		t.Fatalf("direct settle changed status to %s", status)
	}
}

func TestSettleRequestWithHarvestRecordsUnavailableResult(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "harvest-bypass", "")
	if err := db.SettleRequestWithHarvest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"actor_failed"}`),
		LastError: "actor unreachable",
	}, json.RawMessage(`{"toolCalls":"unavailable"}`)); err != nil {
		t.Fatal(err)
	}
	var status, harvestState string
	var harvest []byte
	if err := conn.QueryRow(ctx, `SELECT status, harvest_state, harvest
		FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &harvestState, &harvest); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || harvestState != "done" || compactJSON(t, harvest) != `{"toolCalls":"unavailable"}` {
		t.Fatalf("settled bypass = %s/%s/%s", status, harvestState, harvest)
	}
}

func TestStageRequestSettlementFencesAggregateSuspendClaim(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-harvest-suspend-race")
	request := env.createRequest(t, agent, "harvest-suspend-race", "agg-harvest-suspend")
	env.exec(t, `UPDATE vela.agent_requests
SET status='admitted', actor_submission_id=42, runtime_state='interrupted'
WHERE id=$1`, request.ID)
	env.ageAggregate(t, agent.Agent.ID, request.AggregateID, time.Hour)
	aggregate := env.aggregateRecord(t, agent.Agent.ID, request.AggregateID)
	seen := aggregate.LastActivityAt
	if seen == nil {
		t.Fatal("aggregate has no activity timestamp")
	}
	if aggregate.ActiveBindingID == nil {
		t.Fatal("aggregate has no active binding")
	}
	bindingID := *aggregate.ActiveBindingID

	lockConn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockConn.Close(context.Background()) }()
	tx, err := lockConn.Begin(env.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(env.ctx) }()
	if _, err := tx.Exec(env.ctx, `SELECT active_binding_id FROM vela.aggregate_bindings
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2 FOR UPDATE`,
		agent.Agent.ID, request.AggregateID); err != nil {
		t.Fatal(err)
	}

	stageDone := make(chan error, 1)
	go func() {
		stageDone <- env.db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
		}, time.Minute)
	}()
	eventually(t, 5*time.Second, func() bool {
		select {
		case err := <-stageDone:
			t.Fatalf("staging returned while aggregate was locked: %v", err)
		default:
		}
		var blocked int
		err := lockConn.QueryRow(env.ctx, `SELECT count(*) FROM pg_stat_activity
WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&blocked)
		return err == nil && blocked > 0
	})

	// Staging is blocked on the aggregate and must not already own the request.
	probeConn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probeConn.Close(context.Background()) }()
	var lockedID uuid.UUID
	if err := probeConn.QueryRow(env.ctx, `SELECT id FROM vela.agent_requests
WHERE id=$1 FOR UPDATE NOWAIT`, request.ID).Scan(&lockedID); err != nil {
		t.Fatalf("staging locked the request before the aggregate: %v", err)
	}
	if err := tx.Commit(env.ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-stageDone; err != nil {
		t.Fatal(err)
	}

	// The old candidate cannot suspend while harvest is pending.
	claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID,
		request.AggregateID, bindingID, "stale-suspend", time.Minute, seen)
	if err != nil || claimed {
		t.Fatalf("stale suspend claim while pending = %v err=%v", claimed, err)
	}
	var status, harvestState string
	var runtimeState *string
	if err := probeConn.QueryRow(env.ctx, `SELECT status, harvest_state, runtime_state
FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status, &harvestState, &runtimeState); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" || harvestState != "pending" || runtimeState != nil {
		t.Fatalf("staged request = %s/%s/runtime=%v", status, harvestState, runtimeState)
	}

	// Even after harvest settles and the pending idle blocker disappears, the
	// observed activity timestamp remains stale.
	claims, err := env.db.ClaimPendingHarvests(env.ctx, "suspend-race-worker", time.Minute, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	if ok, err := env.db.CompleteHarvest(env.ctx, claims[0], json.RawMessage(`{}`), false); err != nil || !ok {
		t.Fatalf("complete harvest ok=%v err=%v", ok, err)
	}
	claimed, err = env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID,
		request.AggregateID, bindingID, "stale-suspend", time.Minute, seen)
	if err != nil || claimed {
		t.Fatalf("stale suspend claim after settlement = %v err=%v", claimed, err)
	}
	current := env.aggregateRecord(t, agent.Agent.ID, request.AggregateID)
	if current.State != "active" || current.LastActivityAt == nil || !current.LastActivityAt.After(*seen) {
		t.Fatalf("staging did not fence the observed aggregate activity: %+v", current)
	}
}

func TestStageRequestSettlementSettlesWhenSuspendWins(t *testing.T) {
	for _, state := range []string{"suspending", "suspended"} {
		t.Run(state, func(t *testing.T) {
			env := newPhase2Env(t, 0)
			agent := env.registerDedicated(t, "dedicated-harvest-suspend-wins-"+state)
			created := []domain.Request{
				env.createRequest(t, agent, "harvest-suspend-wins", "agg-harvest-suspend-wins"),
				env.createRequest(t, agent, "harvest-suspend-wins-q7", "agg-harvest-suspend-wins"),
			}
			requests := make([]domain.Request, 0, len(created))
			for _, item := range created {
				request, err := env.db.GetRequestByID(env.ctx, item.ID)
				if err != nil {
					t.Fatal(err)
				}
				requests = append(requests, request)
			}
			runtime, err := env.resolver.Resolve(env.ctx, requests[0])
			if err != nil {
				t.Fatal(err)
			}
			const usage = `[{"model":"suspend-wins-model","inputTokens":11,"outputTokens":7}]`
			env.actorStub.setRequestBehavior(requests[0].RequestID, stubRequestBehavior{
				status: "done", usage: json.RawMessage(usage),
			})
			submissionIDs := make(map[uuid.UUID]int64, len(requests))
			for _, request := range requests {
				submission, err := runtime.Submit(env.ctx, request.RequestID, "hello", request.AggregateID)
				if err != nil {
					t.Fatal(err)
				}
				submissionIDs[request.ID] = submission.SubmissionID
				env.exec(t, `UPDATE vela.agent_requests
SET status='admitted', actor_submission_id=$2, runtime_state='interrupted'
WHERE id=$1`, request.ID, submission.SubmissionID)
			}
			env.ageAggregate(t, agent.Agent.ID, requests[0].AggregateID, time.Hour)
			if err := runtime.Ready(env.ctx); err != nil {
				t.Fatal(err)
			}
			readyBefore := env.actorStub.readyCallCount()
			observed := make(map[uuid.UUID]json.RawMessage, len(requests))
			for _, request := range requests {
				result, status, err := runtime.Query(env.ctx, submissionIDs[request.ID])
				if err != nil || status != "done" {
					t.Fatalf("observe %s: status=%q err=%v", request.ID, status, err)
				}
				observed[request.ID] = result
			}
			var observedPayload struct {
				Usage json.RawMessage `json:"usage"`
			}
			if err := json.Unmarshal(observed[requests[0].ID], &observedPayload); err != nil ||
				canonicalJSON(t, observedPayload.Usage) != canonicalJSON(t, []byte(usage)) {
				t.Fatalf("terminal GET usage = %s, err=%v, want %s", observedPayload.Usage, err, usage)
			}

			record := env.aggregateRecord(t, agent.Agent.ID, requests[0].AggregateID)
			if record.ActiveBindingID == nil || record.LastActivityAt == nil {
				t.Fatalf("suspend candidate = %+v", record)
			}
			bindingID := *record.ActiveBindingID
			claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID,
				requests[0].AggregateID, bindingID, "suspend-winner", time.Minute, record.LastActivityAt)
			if err != nil || !claimed {
				t.Fatalf("suspend claim won = %v err=%v", claimed, err)
			}
			if state == "suspended" {
				if count, err := env.db.CommitAggregateSuspending(env.ctx, "integration", agent.Agent.ID,
					requests[0].AggregateID, bindingID, "suspend-winner"); err != nil || count != 1 {
					t.Fatalf("commit suspend count=%d err=%v", count, err)
				}
			}
			// Cancellation can record Q7 while the aggregate is inactive. The
			// direct terminal transition must still apply its explicit override.
			env.exec(t, `UPDATE vela.agent_requests
SET cancel_requested_at=clock_timestamp(), cancel_reason='wait_delivery_failed', cancel_claim_gen=8
WHERE id=$1`, requests[1].ID)

			db, err := store.Open(env.ctx, testDatabaseURL,
				store.WithHarvestStepNames([]string{"toolCalls", "artifacts"}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(db.Close)
			endpoint := createStoreCallbackEndpoint(t, env.ctx, db, testPolicyKeyRing(t, 1, 0, 1),
				"https://hooks.example.com/harvest-suspend-wins", "secret", 1000,
				[]string{"request.completed", "request.failed"})
			env.exec(t, `UPDATE vela.agent_requests SET callback_endpoint_id=$2
WHERE id IN ($1::uuid, $3::uuid)`, requests[0].ID, endpoint.ID, requests[1].ID)
			stage := func(request domain.Request, result json.RawMessage) error {
				return db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
					ID: request.ID, Status: "completed", Result: result,
				}, time.Minute)
			}
			beforeCompleted := testutil.ToFloat64(metrics.Default().RequestsTerminal.WithLabelValues("completed"))
			beforeFailed := testutil.ToFloat64(metrics.Default().RequestsTerminal.WithLabelValues("failed"))
			if err := stage(requests[0], observed[requests[0].ID]); err != nil {
				t.Fatalf("stage completed observation while %s: %v", state, err)
			}
			if err := stage(requests[1], observed[requests[1].ID]); err != nil {
				t.Fatalf("stage Q7 observation while %s: %v", state, err)
			}
			conn, err := pgx.Connect(env.ctx, testDatabaseURL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close(context.Background()) }()
			const unavailable = `{"artifacts":"unavailable","toolCalls":"unavailable"}`
			// The exact result comparison includes usage[] from the real GET.
			assertHarvestSettlement(t, env.ctx, db, conn, requests[0].ID, "completed",
				string(observed[requests[0].ID]), unavailable, "", 1)
			assertHarvestSettlement(t, env.ctx, db, conn, requests[1].ID, "failed",
				`{"reason":"wait_delivery_failed","status":"actor_failed"}`, unavailable, "wait_delivery_failed", 1)
			if got := testutil.ToFloat64(metrics.Default().RequestsTerminal.WithLabelValues("completed")); got != beforeCompleted+1 {
				t.Fatalf("suspend-wins completed terminal metric = %v, want %v", got, beforeCompleted+1)
			}
			if got := testutil.ToFloat64(metrics.Default().RequestsTerminal.WithLabelValues("failed")); got != beforeFailed+1 {
				t.Fatalf("suspend-wins Q7 failed terminal metric = %v, want %v", got, beforeFailed+1)
			}
			if settled, err := db.SettleCancelUnconfirmed(env.ctx, requests[1].ID, 8, "cancel_unconfirmed"); err != nil || settled {
				t.Fatalf("cancel worker repeated suspend-won settlement: settled=%v err=%v", settled, err)
			}
			assertHarvestSettlement(t, env.ctx, db, conn, requests[1].ID, "failed",
				`{"reason":"wait_delivery_failed","status":"actor_failed"}`, unavailable, "wait_delivery_failed", 1)

			// A delayed reconciler retry is harmless after either direct
			// settlement and cannot replace the authoritative result or add a callback.
			if err := stage(requests[0], json.RawMessage(`{"status":"done","stale":true}`)); err != nil {
				t.Fatalf("repeated stale staging err=%v", err)
			}
			assertHarvestSettlement(t, env.ctx, db, conn, requests[0].ID, "completed",
				string(observed[requests[0].ID]), unavailable, "", 1)
			if got := testutil.ToFloat64(metrics.Default().RequestsTerminal.WithLabelValues("completed")); got != beforeCompleted+1 {
				t.Fatalf("stale staging repeated terminal metric: %v, want %v", got, beforeCompleted+1)
			}
			claims, err := db.ClaimPendingHarvests(env.ctx, "no-pending-worker", time.Minute, 8)
			if err != nil || len(claims) != 0 {
				t.Fatalf("suspend-won settlement left pending claims=%+v err=%v", claims, err)
			}
			current := env.aggregateRecord(t, agent.Agent.ID, requests[0].AggregateID)
			if current.State != state {
				t.Fatalf("aggregate state = %s, want %s", current.State, state)
			}
			if got := env.actorStub.readyCallCount(); got != readyBefore {
				t.Fatalf("suspend-won settlement woke Actor: ready calls %d -> %d", readyBefore, got)
			}
		})
	}
}

func TestStageRequestSettlementSuspendWonKeepsPendingWorkerOwnership(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-harvest-suspend-pending")
	created := env.createRequest(t, agent, "harvest-suspend-pending", "agg-harvest-suspend-pending")
	request, err := env.db.GetRequestByID(env.ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	env.exec(t, `UPDATE vela.agent_requests
SET status='admitted', actor_submission_id=42, runtime_state='interrupted' WHERE id=$1`, request.ID)
	db, err := store.Open(env.ctx, testDatabaseURL,
		store.WithHarvestStepNames([]string{"toolCalls", "artifacts"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	const authoritative = `{"status":"done","value":"authoritative"}`
	if err := db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(authoritative),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(env.ctx, "pending-owner", time.Minute, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var deadlineBefore time.Time
	var pendingBefore []byte
	var leaseOwnerBefore string
	var leaseExpiresBefore time.Time
	if err := conn.QueryRow(env.ctx, `SELECT harvest_deadline_at, pending_settlement,
harvest_lease_owner, harvest_lease_expires_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&deadlineBefore, &pendingBefore, &leaseOwnerBefore, &leaseExpiresBefore); err != nil {
		t.Fatal(err)
	}
	// A normal suspend claim cannot win after the pending row commits. Force
	// the inactive state to exercise the defensive ownership fence as well.
	env.exec(t, `UPDATE vela.aggregate_bindings
SET state='suspended', suspended_at=clock_timestamp(), lease_owner=NULL, lease_expires_at=NULL
WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agent.Agent.ID, request.AggregateID)
	err = db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"stale"}`),
	}, time.Minute)
	if !errors.Is(err, domain.ErrHarvestPending) {
		t.Fatalf("stale staging with pending owner err=%v, want ErrHarvestPending", err)
	}
	var deadlineAfter time.Time
	var pendingAfter []byte
	var leaseOwnerAfter string
	var leaseExpiresAfter time.Time
	if err := conn.QueryRow(env.ctx, `SELECT harvest_deadline_at, pending_settlement,
harvest_lease_owner, harvest_lease_expires_at FROM vela.agent_requests WHERE id=$1`, request.ID).
		Scan(&deadlineAfter, &pendingAfter, &leaseOwnerAfter, &leaseExpiresAfter); err != nil {
		t.Fatal(err)
	}
	if !deadlineBefore.Equal(deadlineAfter) || canonicalJSON(t, pendingBefore) != canonicalJSON(t, pendingAfter) ||
		leaseOwnerBefore != leaseOwnerAfter || !leaseExpiresBefore.Equal(leaseExpiresAfter) {
		t.Fatalf("stale staging changed pending ownership: deadline=%v/%v pending=%s/%s lease=%q/%q expiry=%v/%v",
			deadlineBefore, deadlineAfter, pendingBefore, pendingAfter,
			leaseOwnerBefore, leaseOwnerAfter, leaseExpiresBefore, leaseExpiresAfter)
	}
	const harvested = `{"artifacts":"complete","toolCalls":"complete"}`
	if ok, err := db.CompleteHarvest(env.ctx, claims[0], json.RawMessage(harvested), false); err != nil || !ok {
		t.Fatalf("original worker completion ok=%v err=%v", ok, err)
	}
	assertHarvestSettlement(t, env.ctx, db, conn, request.ID, "completed",
		authoritative, harvested, "", 0)
}

func assertHarvestSettlement(t *testing.T, ctx context.Context, db *store.Store,
	conn *pgx.Conn, id uuid.UUID, status, result, harvest, lastError string, wantCallbacks int) {
	t.Helper()
	request, err := db.GetRequestByID(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != status {
		t.Fatalf("request %s status = %s, want %s", id, request.Status, status)
	}
	if canonicalJSON(t, request.Result) != canonicalJSON(t, []byte(result)) {
		t.Fatalf("request %s result = %s, want %s", id, request.Result, result)
	}
	if (request.LastError == nil) != (lastError == "") ||
		(request.LastError != nil && *request.LastError != lastError) {
		t.Fatalf("request %s lastError = %v, want %q", id, request.LastError, lastError)
	}
	var storedHarvest []byte
	var pending, lease bool
	var harvestState string
	var callbacks int
	if err := conn.QueryRow(ctx, `SELECT harvest_state, harvest,
pending_settlement IS NOT NULL, harvest_lease_owner IS NOT NULL OR harvest_lease_expires_at IS NOT NULL
FROM vela.agent_requests WHERE id=$1`, id).Scan(&harvestState, &storedHarvest, &pending, &lease); err != nil {
		t.Fatal(err)
	}
	if harvestState != "done" || pending || lease {
		t.Fatalf("request %s harvest state/pending/lease = %s/%v/%v", id, harvestState, pending, lease)
	}
	if canonicalJSON(t, storedHarvest) != canonicalJSON(t, []byte(harvest)) {
		t.Fatalf("request %s harvest = %s, want %s", id, storedHarvest, harvest)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries WHERE request_id=$1`, id).Scan(&callbacks); err != nil {
		t.Fatal(err)
	}
	if callbacks != wantCallbacks {
		t.Fatalf("request %s callback deliveries = %d, want %d", id, callbacks, wantCallbacks)
	}
}

func TestPendingHarvestActorLossAndResetPreserveStagedInput(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-harvest-forced")
	lost := env.createRequest(t, agent, "harvest-actor-lost", "agg-harvest-lost")
	reset := env.createRequest(t, agent, "harvest-aggregate-reset", "agg-harvest-reset")
	for _, id := range []uuid.UUID{lost.ID, reset.ID} {
		env.exec(t, `UPDATE vela.agent_requests
SET status='admitted', actor_submission_id=42 WHERE id=$1`, id)
	}
	db, err := store.Open(env.ctx, testDatabaseURL,
		store.WithHarvestStepNames([]string{"toolCalls", "artifacts"}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	endpoint := createStoreCallbackEndpoint(t, env.ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/harvest-forced", "secret", 1000,
		[]string{"request.completed", "request.failed"})
	env.exec(t, `UPDATE vela.agent_requests SET callback_endpoint_id=$2 WHERE id IN ($1::uuid, $3::uuid)`,
		lost.ID, endpoint.ID, reset.ID)
	const authoritative = `{"status":"done","value":"authoritative"}`
	for _, id := range []uuid.UUID{lost.ID, reset.ID} {
		if err := db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
			ID: id, Status: "completed", Result: json.RawMessage(authoritative),
		}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	claims, err := db.ClaimPendingHarvests(env.ctx, "forced-worker", time.Minute, 8)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	claimByRequest := make(map[uuid.UUID]domain.HarvestClaim, len(claims))
	for _, claim := range claims {
		claimByRequest[claim.Request.ID] = claim
	}

	lostRecord := env.aggregateRecord(t, agent.Agent.ID, lost.AggregateID)
	if lostRecord.ActiveBindingID == nil {
		t.Fatal("lost aggregate has no active binding")
	}
	if count, err := db.MarkAggregateBindingLost(env.ctx, "integration", agent.Agent.ID,
		lost.AggregateID, *lostRecord.ActiveBindingID,
		"actor_not_found", "actor lost", time.Second, time.Minute); err != nil || count != 1 {
		t.Fatalf("mark aggregate lost count=%d err=%v", count, err)
	}
	if _, err := db.ResetAggregateBinding(env.ctx, "integration", agent.Agent.ID, reset.AggregateID); err != nil {
		t.Fatalf("reset aggregate: %v", err)
	}
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	const unavailable = `{"artifacts":"unavailable","toolCalls":"unavailable"}`
	assertHarvestSettlement(t, env.ctx, db, conn, lost.ID, "completed", authoritative, unavailable, "", 1)
	assertHarvestSettlement(t, env.ctx, db, conn, reset.ID, "completed", authoritative, unavailable, "", 1)
	for _, id := range []uuid.UUID{lost.ID, reset.ID} {
		if ok, err := db.CompleteHarvest(env.ctx, claimByRequest[id],
			json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || ok {
			t.Fatalf("stale worker completion for %s ok=%v err=%v", id, ok, err)
		}
	}
}

func TestPendingHarvestCancelUnconfirmedPreservesStagedInput(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t,
		store.WithHarvestStepNames([]string{"toolCalls", "artifacts"}))
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/harvest-cancel", "secret", 1000,
		[]string{"request.completed", "request.failed"})
	preserved := createHarvestRequest(t, ctx, db, conn, "harvest-cancel-preserved", endpoint.URL)
	deliveryFailed := createHarvestRequest(t, ctx, db, conn, "harvest-cancel-delivery-failed", endpoint.URL)
	const authoritative = `{"status":"done","value":"authoritative"}`
	for _, item := range []struct {
		id     uuid.UUID
		reason string
		gen    int64
	}{
		{id: preserved.ID, reason: "tenant", gen: 7},
		{id: deliveryFailed.ID, reason: "wait_delivery_failed", gen: 8},
	} {
		if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET cancel_requested_at=clock_timestamp(), cancel_reason=$2, cancel_claim_gen=$3
WHERE id=$1`, item.id, item.reason, item.gen); err != nil {
			t.Fatal(err)
		}
		if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
			ID: item.id, Status: "completed", Result: json.RawMessage(authoritative),
		}, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	claims, err := db.ClaimPendingHarvests(ctx, "cancel-worker", time.Minute, 8)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	claimByRequest := make(map[uuid.UUID]domain.HarvestClaim, len(claims))
	for _, claim := range claims {
		claimByRequest[claim.Request.ID] = claim
	}

	settled, err := db.SettleCancelUnconfirmed(ctx, preserved.ID, 7, "cancel_unconfirmed")
	if err != nil || settled {
		t.Fatalf("cancel replaced pending payload settled=%v err=%v", settled, err)
	}
	var status, harvestState, leaseOwner string
	var pendingSettlement []byte
	var leaseExpiresAt time.Time
	if err := conn.QueryRow(ctx, `SELECT status, harvest_state, pending_settlement,
harvest_lease_owner, harvest_lease_expires_at FROM vela.agent_requests WHERE id=$1`, preserved.ID).
		Scan(&status, &harvestState, &pendingSettlement, &leaseOwner, &leaseExpiresAt); err != nil {
		t.Fatal(err)
	}
	expectedPending, err := json.Marshal(domain.SettleRequestInput{
		ID: preserved.ID, Status: "completed", Result: json.RawMessage(authoritative),
	})
	if err != nil {
		t.Fatal(err)
	}
	if status != "admitted" || harvestState != "pending" || leaseOwner != claimByRequest[preserved.ID].LeaseOwner ||
		!leaseExpiresAt.Equal(claimByRequest[preserved.ID].LeaseExpiresAt) ||
		canonicalJSON(t, pendingSettlement) != canonicalJSON(t, expectedPending) {
		t.Fatalf("pending cancel ownership changed: status=%s state=%s lease=%q pending=%s",
			status, harvestState, leaseOwner, pendingSettlement)
	}
	var callbacks int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries WHERE request_id=$1`, preserved.ID).Scan(&callbacks); err != nil {
		t.Fatal(err)
	}
	if callbacks != 0 {
		t.Fatalf("deferred cancel callbacks = %d, want 0", callbacks)
	}
	if ok, err := db.CompleteHarvest(ctx, claimByRequest[preserved.ID],
		json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || !ok {
		t.Fatalf("worker completion after deferred cancel ok=%v err=%v", ok, err)
	}
	assertHarvestSettlement(t, ctx, db, conn, preserved.ID, "completed", authoritative,
		`{"artifacts":"complete","toolCalls":"complete"}`, "", 1)

	// Q7 does not bypass harvest. The worker finishes its steps, then
	// settleRequestTx applies the required wait_delivery_failed result.
	settled, err = db.SettleCancelUnconfirmed(ctx, deliveryFailed.ID, 8, "cancel_unconfirmed")
	if err != nil || settled {
		t.Fatalf("Q7 cancel replaced pending payload settled=%v err=%v", settled, err)
	}
	if ok, err := db.CompleteHarvest(ctx, claimByRequest[deliveryFailed.ID],
		json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || !ok {
		t.Fatalf("Q7 worker completion ok=%v err=%v", ok, err)
	}
	assertHarvestSettlement(t, ctx, db, conn, deliveryFailed.ID, "failed",
		`{"reason":"wait_delivery_failed","status":"actor_failed"}`,
		`{"artifacts":"complete","toolCalls":"complete"}`, "wait_delivery_failed", 1)
	settled, err = db.SettleCancelUnconfirmed(ctx, deliveryFailed.ID, 8, "cancel_unconfirmed")
	if err != nil || settled {
		t.Fatalf("cancel after worker settlement settled=%v err=%v", settled, err)
	}
	if ok, err := db.CompleteHarvest(ctx, claimByRequest[deliveryFailed.ID],
		json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || ok {
		t.Fatalf("duplicate Q7 worker completion ok=%v err=%v", ok, err)
	}
}
