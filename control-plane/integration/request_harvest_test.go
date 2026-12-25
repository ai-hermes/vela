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
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func compactJSON(t *testing.T, raw []byte) string {
	t.Helper()
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		t.Fatal(err)
	}
	return compact.String()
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
	if reclaimed[0].LeaseOwner != "same-owner" ||
		!reclaimed[0].LeaseExpiresAt.After(claims[0].LeaseExpiresAt) {
		t.Fatalf("reclaimed lease = %+v, old = %+v", reclaimed[0], claims[0])
	}
	// A stale claim from before the reclaim has the same owner string but a
	// different lease expiry; it must not settle over the new owner.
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

func assertForcedHarvestSettlement(t *testing.T, ctx context.Context, db *store.Store,
	conn *pgx.Conn, id uuid.UUID, reason string, wantCallbacks int) {
	t.Helper()
	request, err := db.GetRequestByID(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != "failed" {
		t.Fatalf("request %s status = %s, want failed", id, request.Status)
	}
	var result struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(request.Result, &result); err != nil {
		t.Fatalf("decode result for request %s: %v", id, err)
	}
	if result.Reason != reason {
		t.Fatalf("request %s result = %s, want reason %q", id, request.Result, reason)
	}
	var harvest []byte
	var pending, lease bool
	var harvestState string
	var callbacks int
	if err := conn.QueryRow(ctx, `SELECT harvest_state, harvest,
	pending_settlement IS NOT NULL, harvest_lease_owner IS NOT NULL OR harvest_lease_expires_at IS NOT NULL
	FROM vela.agent_requests WHERE id=$1`, id).Scan(
		&harvestState, &harvest, &pending, &lease); err != nil {
		t.Fatal(err)
	}
	if harvestState != "done" || pending || lease {
		t.Fatalf("request %s harvest state/pending/lease = %s/%v/%v", id, harvestState, pending, lease)
	}
	if compactJSON(t, harvest) != `{"artifacts":"unavailable","toolCalls":"unavailable"}` {
		t.Fatalf("request %s forced harvest = %s", id, harvest)
	}
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM vela.callback_deliveries WHERE request_id=$1`, id).Scan(&callbacks); err != nil {
		t.Fatal(err)
	}
	if callbacks != wantCallbacks {
		t.Fatalf("request %s callback deliveries = %d, want %d", id, callbacks, wantCallbacks)
	}
}

func TestPendingHarvestActorLossAndResetRecordUnavailable(t *testing.T) {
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
	for _, id := range []uuid.UUID{lost.ID, reset.ID} {
		if err := db.StageRequestSettlement(env.ctx, domain.SettleRequestInput{
			ID: id, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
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
	assertForcedHarvestSettlement(t, env.ctx, db, conn, lost.ID, "actor_not_found", 0)
	assertForcedHarvestSettlement(t, env.ctx, db, conn, reset.ID, "aggregate_reset", 0)
	for _, id := range []uuid.UUID{lost.ID, reset.ID} {
		if ok, err := db.CompleteHarvest(env.ctx, claimByRequest[id],
			json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || ok {
			t.Fatalf("stale worker completion for %s ok=%v err=%v", id, ok, err)
		}
	}
}

func TestPendingHarvestCancelUnconfirmedRecordsUnavailable(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t,
		store.WithHarvestStepNames([]string{"toolCalls", "artifacts"}))
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/harvest-cancel", "secret", 1000,
		[]string{"request.completed", "request.failed"})
	cancelled := createHarvestRequest(t, ctx, db, conn, "harvest-cancel-unconfirmed", endpoint.URL)
	deliveryFailed := createHarvestRequest(t, ctx, db, conn, "harvest-cancel-delivery-failed", endpoint.URL)
	for _, item := range []struct {
		id     uuid.UUID
		reason string
		gen    int64
	}{
		{id: cancelled.ID, reason: "tenant", gen: 7},
		{id: deliveryFailed.ID, reason: "wait_delivery_failed", gen: 8},
	} {
		if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET cancel_requested_at=clock_timestamp(), cancel_reason=$2, cancel_claim_gen=$3
WHERE id=$1`, item.id, item.reason, item.gen); err != nil {
			t.Fatal(err)
		}
		if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
			ID: item.id, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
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
	for _, item := range []struct {
		id     uuid.UUID
		reason string
		gen    int64
	}{
		{id: cancelled.ID, reason: "cancel_unconfirmed", gen: 7},
		{id: deliveryFailed.ID, reason: "wait_delivery_failed", gen: 8},
	} {
		settled, err := db.SettleCancelUnconfirmed(ctx, item.id, item.gen, "cancel_unconfirmed")
		if err != nil || !settled {
			t.Fatalf("settle cancel %s settled=%v err=%v", item.id, settled, err)
		}
		assertForcedHarvestSettlement(t, ctx, db, conn, item.id, item.reason, 1)
		if ok, err := db.CompleteHarvest(ctx, claimByRequest[item.id],
			json.RawMessage(`{"artifacts":"complete","toolCalls":"complete"}`), false); err != nil || ok {
			t.Fatalf("stale cancel worker completion for %s ok=%v err=%v", item.id, ok, err)
		}
	}
}
