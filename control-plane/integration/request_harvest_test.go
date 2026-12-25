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

	ok, err := db.CompleteHarvest(ctx, claims[0], json.RawMessage(`{"toolCalls":"complete"}`))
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

func TestCompleteHarvestFencesLeaseOwnerAndRecoversExpiredLease(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	request := createHarvestRequest(t, ctx, db, conn, "harvest-lease", "")
	if err := db.StageRequestSettlement(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
	}, time.Minute); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimPendingHarvests(ctx, "worker-a", 30*time.Second, 8)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims = %d err=%v", len(claims), err)
	}
	forged := claims[0]
	forged.LeaseOwner = "worker-b"
	ok, err := db.CompleteHarvest(ctx, forged, json.RawMessage(`{"toolCalls":"complete"}`))
	if err != nil || ok {
		t.Fatalf("forged completion ok=%v err=%v", ok, err)
	}
	var status string
	if err := conn.QueryRow(ctx, `SELECT status FROM vela.agent_requests WHERE id=$1`, request.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "admitted" {
		t.Fatalf("forged completion settled request: %s", status)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
		SET harvest_lease_expires_at = clock_timestamp() - interval '1 second'
		WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	recovered, err := db.ClaimPendingHarvests(ctx, "worker-b", 30*time.Second, 8)
	if err != nil || len(recovered) != 1 {
		t.Fatalf("recovered claims = %d err=%v", len(recovered), err)
	}
	if recovered[0].LeaseOwner != "worker-b" {
		t.Fatalf("recovered owner = %q", recovered[0].LeaseOwner)
	}
	ok, err = db.CompleteHarvest(ctx, recovered[0], json.RawMessage(`{"toolCalls":"unavailable"}`))
	if err != nil || !ok {
		t.Fatalf("recovered completion ok=%v err=%v", ok, err)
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
