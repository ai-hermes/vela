//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/callback"
	dbquery "github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
)

func openQuotaAccountingStore(t *testing.T, ctx context.Context) (*store.Store, *pgx.Conn) {
	t.Helper()
	resetInfrastructure(t, ctx)
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.MigrateWithBootstrap(ctx, testBootstrap()); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	return db, conn
}

func tenantTokenUsage(t *testing.T, ctx context.Context, conn *pgx.Conn, tenantID string, day time.Time) (int64, bool) {
	t.Helper()
	var used int64
	err := conn.QueryRow(ctx, `SELECT used_tokens FROM vela.tenant_token_usage
		WHERE tenant_id=$1 AND day=$2::date`, tenantID, day).Scan(&used)
	if err == pgx.ErrNoRows {
		return 0, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return used, true
}

func observeQuotaUsage(t *testing.T, ctx context.Context, db *store.Store, request domain.Request,
	submissionID int64, issued time.Time, tokens int64) {
	t.Helper()
	result, err := db.ObserveRequest(ctx, domain.RequestObservation{
		RequestID: request.ID, SubmissionID: submissionID, IssuedAt: issued, UsageTokens: tokens,
	})
	if err != nil {
		t.Fatalf("observe request %s: %v", request.ID, err)
	}
	if !result.Applied {
		t.Fatalf("observation for %s was discarded", request.ID)
	}
}

func TestTenantTokenUsageObservationAndSettlement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, conn := openQuotaAccountingStore(t, ctx)

	first := createAdmittedRequest(t, ctx, db, conn, "quota-observe-1", 9101)
	second := createAdmittedRequest(t, ctx, db, conn, "quota-observe-2", 9102)
	now := dbClock(t, ctx, conn)
	today := now.UTC().Truncate(24 * time.Hour)

	// Live usage is charged as a delta on every observation, including roots
	// without a subagent call tree.
	observeQuotaUsage(t, ctx, db, first, 9101, now.Add(time.Second), 100)
	if used, ok := tenantTokenUsage(t, ctx, conn, "integration", today); !ok || used != 100 {
		t.Fatalf("ledger after first observation = %d present=%v, want 100", used, ok)
	}
	observeQuotaUsage(t, ctx, db, first, 9101, now.Add(2*time.Second), 150)
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 150 {
		t.Fatalf("ledger after second observation = %d, want 150", used)
	}
	// A lower cumulative total never refunds the ledger.
	observeQuotaUsage(t, ctx, db, first, 9101, now.Add(3*time.Second), 120)
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 150 {
		t.Fatalf("ledger after lower observation = %d, want 150", used)
	}
	// A different request on the same day accumulates on the same ledger row.
	observeQuotaUsage(t, ctx, db, second, 9102, now.Add(4*time.Second), 30)
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 180 {
		t.Fatalf("ledger after second request = %d, want 180", used)
	}

	// Terminal settlement charges only the remaining delta.
	// Settling a request whose final usage equals its last observation adds
	// nothing: the per-request high-water mark is idempotent.
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: second.ID, Status: "completed",
		Result: json.RawMessage(`{"status":"done","usage":[{"model":"m","inputTokens":20,"outputTokens":10}]}`),
	}); err != nil {
		t.Fatalf("settle request with unchanged usage: %v", err)
	}
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 180 {
		t.Fatalf("ledger after idempotent settlement = %d, want 180", used)
	}
	// Terminal settlement charges only the remaining delta.
	result := json.RawMessage(`{"status":"done","usage":[{"model":"m","inputTokens":120,"outputTokens":80}]}`)
	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: first.ID, Status: "completed", Result: result,
	}); err != nil {
		t.Fatalf("settle request: %v", err)
	}
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 230 {
		t.Fatalf("ledger after settlement = %d, want 230", used)
	}
	var charged int64
	if err := conn.QueryRow(ctx, `SELECT quota_charged_tokens FROM vela.agent_requests WHERE id=$1`, first.ID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	if charged != 200 {
		t.Fatalf("quota_charged_tokens = %d, want 200", charged)
	}
}

func TestTenantTokenUsageUTCDayBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn := openQuotaAccountingStore(t, ctx)
	queries := dbquery.New(conn)

	// The ledger write converts the caller-supplied DB clock to a UTC date.
	// Settlement accounting passes its observation clock through this path, so
	// a harvest lease that finishes after midnight cannot shift the day.
	beforeMidnight := time.Date(2026, 12, 26, 23, 59, 59, 999_000_000, time.UTC)
	afterMidnight := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	for _, charge := range []struct {
		at    time.Time
		delta int64
	}{{beforeMidnight, 100}, {afterMidnight, 50}} {
		if err := queries.AddTenantTokenUsage(ctx, dbquery.AddTenantTokenUsageParams{
			TenantID: "integration", ObservedAt: charge.at, Delta: charge.delta,
		}); err != nil {
			t.Fatalf("add tenant token usage at %s: %v", charge.at, err)
		}
	}
	dayBefore := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	dayAfter := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	if used, ok := tenantTokenUsage(t, ctx, conn, "integration", dayBefore); !ok || used != 100 {
		t.Fatalf("ledger for %s = %d present=%v, want 100", dayBefore.Format(time.DateOnly), used, ok)
	}
	if used, ok := tenantTokenUsage(t, ctx, conn, "integration", dayAfter); !ok || used != 50 {
		t.Fatalf("ledger for %s = %d present=%v, want 50", dayAfter.Format(time.DateOnly), used, ok)
	}
}

func TestTenantTokenUsageCleanupKeepsNinetyDays(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, conn := openQuotaAccountingStore(t, ctx)

	var today time.Time
	if err := conn.QueryRow(ctx, `SELECT (now() AT TIME ZONE 'UTC')::date`).Scan(&today); err != nil {
		t.Fatal(err)
	}
	insert := func(daysAgo int, tokens int64) {
		t.Helper()
		day := today.AddDate(0, 0, -daysAgo)
		if _, err := conn.Exec(ctx, `INSERT INTO vela.tenant_token_usage (tenant_id, day, used_tokens)
			VALUES ('integration', $1::date, $2)`, day, tokens); err != nil {
			t.Fatal(err)
		}
	}
	insert(91, 11)
	insert(90, 22)
	insert(0, 33)

	removed, err := db.CleanupTenantTokenUsage(ctx)
	if err != nil {
		t.Fatalf("cleanup tenant token usage: %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed ledger days = %d, want 1", removed)
	}
	if _, ok := tenantTokenUsage(t, ctx, conn, "integration", today.AddDate(0, 0, -91)); ok {
		t.Fatal("ledger day older than 90 days was kept")
	}
	if used, ok := tenantTokenUsage(t, ctx, conn, "integration", today.AddDate(0, 0, -90)); !ok || used != 22 {
		t.Fatalf("90-day-old ledger row = %d present=%v, want 22", used, ok)
	}
	if used, ok := tenantTokenUsage(t, ctx, conn, "integration", today); !ok || used != 33 {
		t.Fatalf("current ledger row = %d present=%v, want 33", used, ok)
	}
}

func TestTenantTokenUsageSettlementKeepsReportedUsageUnderQ7Failure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, conn := openQuotaAccountingStore(t, ctx)
	now := dbClock(t, ctx, conn)
	today := now.UTC().Truncate(24 * time.Hour)
	endpoint := createStoreCallbackEndpoint(t, ctx, db, testPolicyKeyRing(t, 1, 0, 1),
		"https://hooks.example.com/quota-q7", "Q7_SECRET", 2000, nil)
	// The runtime reports 18 tokens on a terminal that arrives after a wait
	// delivery failure cancelled the request (Q7).
	terminal := json.RawMessage(`{"status":"done","usage":[{"model":"m","inputTokens":12,"outputTokens":6}]}`)

	markWaitDeliveryFailed := func(request domain.Request) {
		t.Helper()
		if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
			SET cancel_requested_at=clock_timestamp(), cancel_reason='wait_delivery_failed',
			    callback_endpoint_id=$2 WHERE id=$1`, request.ID, endpoint.ID); err != nil {
			t.Fatal(err)
		}
	}
	settle := func(request domain.Request) {
		t.Helper()
		if err := db.SettleRequest(ctx, domain.SettleRequestInput{
			ID: request.ID, Status: "completed", Result: terminal,
		}); err != nil {
			t.Fatalf("settle request %s: %v", request.ID, err)
		}
	}
	// Q7 still owns the externally visible terminal: status, reason, stored
	// result and callback payload all describe wait_delivery_failed.
	assertQ7FailureVisible := func(request domain.Request) {
		t.Helper()
		current, err := db.GetRequestByID(ctx, request.ID)
		if err != nil {
			t.Fatal(err)
		}
		var visible struct {
			Status string `json:"status"`
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(current.Result, &visible); err != nil ||
			current.Status != "failed" || current.LastError == nil || *current.LastError != "wait_delivery_failed" ||
			visible.Status != "actor_failed" || visible.Reason != "wait_delivery_failed" {
			t.Fatalf("Q7 terminal = status:%s lastError:%v result:%s", current.Status, current.LastError, current.Result)
		}
		rows := listCallbackDeliveryRows(t, ctx, conn, request.ID)
		if len(rows) != 1 || rows[0].Event != callback.EventFailed {
			t.Fatalf("Q7 callback rows = %+v, want one %s", rows, callback.EventFailed)
		}
		var payload callback.EventPayload
		if err := json.Unmarshal(rows[0].Payload, &payload); err != nil {
			t.Fatalf("decode Q7 callback payload: %v", err)
		}
		if payload.Event != callback.EventFailed || payload.Request.Status != "failed" ||
			payload.Request.LastError == nil || *payload.Request.LastError != "wait_delivery_failed" ||
			strings.Contains(string(rows[0].Payload), `"inputTokens"`) {
			t.Fatalf("Q7 callback payload = %s", rows[0].Payload)
		}
	}

	// The first terminal observation is charged in full.
	first := createAdmittedRequest(t, ctx, db, conn, "quota-q7-first", 9201)
	if _, err := conn.Exec(ctx, `INSERT INTO vela.subagent_call_trees
		(root_request_id, tenant_id, limit_tokens, deadline_at)
		VALUES ($1, $2, 10, clock_timestamp() + interval '10 minutes')`, first.ID, first.TenantID); err != nil {
		t.Fatal(err)
	}
	markWaitDeliveryFailed(first)
	settle(first)
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 18 {
		t.Fatalf("ledger after Q7 settlement = %d, want 18", used)
	}
	var treeUsed, rootCharged int64
	if err := conn.QueryRow(ctx, `SELECT used_tokens, root_charged_tokens
		FROM vela.subagent_call_trees WHERE root_request_id=$1`, first.ID).Scan(&treeUsed, &rootCharged); err != nil {
		t.Fatal(err)
	}
	if treeUsed != 18 || rootCharged != 18 {
		t.Fatalf("call-tree usage after Q7 settlement = used %d root charged %d, want 18/18", treeUsed, rootCharged)
	}
	assertQ7FailureVisible(first)

	// Usage already charged by an observation is not charged again: only the
	// delta between the last observation and the reported terminal is added.
	second := createAdmittedRequest(t, ctx, db, conn, "quota-q7-delta", 9202)
	observeQuotaUsage(t, ctx, db, second, 9202, now.Add(time.Second), 5)
	markWaitDeliveryFailed(second)
	settle(second)
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 36 {
		t.Fatalf("ledger after Q7 delta settlement = %d, want 36", used)
	}
	var charged int64
	if err := conn.QueryRow(ctx, `SELECT quota_charged_tokens FROM vela.agent_requests WHERE id=$1`, second.ID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	if charged != 18 {
		t.Fatalf("quota_charged_tokens = %d, want 18", charged)
	}
	assertQ7FailureVisible(second)

	// Replaying the terminal is rejected before accounting and leaves the
	// ledger unchanged.
	replay := domain.SettleRequestInput{ID: first.ID, Status: "completed", Result: terminal}
	if err := db.SettleRequest(ctx, replay); err == nil {
		t.Fatal("repeated settlement of a Q7 terminal unexpectedly succeeded")
	}
	if used, _ := tenantTokenUsage(t, ctx, conn, "integration", today); used != 36 {
		t.Fatalf("ledger after repeated Q7 settlement = %d, want 36", used)
	}
}
