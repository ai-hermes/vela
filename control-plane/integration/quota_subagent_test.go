//go:build integration

package integration

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestTenantQuotaWaitingRequestReleasesConcurrencySlot(t *testing.T) {
	ctx, db, _ := newRegistry(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	first, created, err := quotaDB.CreateRequest(ctx, "integration", agentID, "waiting-first", "default", "hello")
	if err != nil || !created {
		t.Fatalf("first request created=%v err=%v", created, err)
	}
	_, _, err = quotaDB.CreateRequest(ctx, "integration", agentID, "waiting-blocked", "default", "hello")
	requireQuotaRejection(t, err, "concurrent", 5, 5)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET status='admitted', runtime_state='interrupted' WHERE id=$1`, first.ID); err != nil {
		t.Fatal(err)
	}
	if _, created, err := quotaDB.CreateRequest(ctx, "integration", agentID, "waiting-admitted", "default", "hello"); err != nil || !created {
		t.Fatalf("request after waiting created=%v err=%v", created, err)
	}
}

func TestSubagentQuotaLockPrecedesLiveUsageTreeLedger(t *testing.T) {
	ctx, db, server := newRegistry(t)
	parentAgent := register(t, server.URL, "integration", "quota-lock-parent")
	target := register(t, server.URL, "integration", "quota-lock-target")
	activateSubagentAliases(t, server.URL, parentAgent.Agent.ID, "quota-lock-revision",
		map[string]uuid.UUID{"worker": target.Agent.ID})
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	parent := createSubagentParent(t, ctx, db, conn, parentAgent.Agent.ID, "quota-lock-request", "default", 1801)
	observePending(t, ctx, db, conn, parent.ID, 1801,
		subagentPending("quota-lock-first", "worker", "first child"))
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET runtime_state='running' WHERE id=$1`, parent.ID); err != nil {
		t.Fatal(err)
	}

	lockConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close(ctx)
	tx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:integration"); err != nil {
		t.Fatal(err)
	}
	issued := dbClock(t, ctx, conn)
	observationErr := make(chan error, 1)
	go func() {
		_, err := db.ObserveRequest(ctx, domain.RequestObservation{
			RequestID: parent.ID, SubmissionID: 1801, IssuedAt: issued,
			RuntimeState: "running", UsageTokens: 7,
			PendingInputs: []domain.PendingInput{
				subagentPending("quota-lock-first", "worker", "first child"),
				subagentPending("quota-lock-second", "worker", "second child"),
			},
		})
		observationErr <- err
	}()

	monitor, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close(ctx)
	waitErr := func() error {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var waiting int
			err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE wait_event_type='Lock' AND application_name='vela-control-plane'
  AND query LIKE '%pg_advisory_xact_lock%'`).Scan(&waiting)
			if err == nil && waiting >= 1 {
				return nil
			}
			time.Sleep(20 * time.Millisecond)
		}
		return errors.New("root observation did not wait for the tenant quota lock")
	}()
	var requestID uuid.UUID
	requestProbeErr := conn.QueryRow(ctx, `SELECT id FROM vela.agent_requests
WHERE id=$1 FOR UPDATE NOWAIT`, parent.ID).Scan(&requestID)
	var ledgerID uuid.UUID
	probeErr := conn.QueryRow(ctx, `SELECT root_request_id FROM vela.subagent_call_trees
WHERE root_request_id=$1 FOR UPDATE NOWAIT`, parent.ID).Scan(&ledgerID)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if waitErr != nil {
		t.Fatal(waitErr)
	}
	if requestProbeErr != nil || requestID != parent.ID {
		t.Fatalf("request row was locked before tenant quota: request=%s err=%v", requestID, requestProbeErr)
	}
	select {
	case err := <-observationErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("root observation did not finish after releasing quota lock")
	}
	if probeErr != nil || ledgerID != parent.ID {
		t.Fatalf("tree ledger was locked before tenant quota: ledger=%s err=%v", ledgerID, probeErr)
	}
	var charged int64
	if err := conn.QueryRow(ctx, `SELECT root_charged_tokens FROM vela.subagent_call_trees
WHERE root_request_id=$1`, parent.ID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	if charged != 7 {
		t.Fatalf("root live usage charged = %d, want 7", charged)
	}
}

func TestSubagentQuotaFollowsTargetResolutionAndReleasesParentSlot(t *testing.T) {
	ctx, _, server := newRegistry(t)
	parentAgent := register(t, server.URL, "integration", "quota-parent")
	sharedTarget := register(t, server.URL, "integration", "quota-shared-target")
	dedicatedTarget := registerAgentWithPolicy(t, server.URL, "integration", "quota-dedicated-target", "dedicated")
	activateSubagentAliases(t, server.URL, parentAgent.Agent.ID, "quota-revision", map[string]uuid.UUID{
		"shared": sharedTarget.Agent.ID, "dedicated": dedicatedTarget.Agent.ID,
	})
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	parent := createSubagentParent(t, ctx, quotaDB, conn, parentAgent.Agent.ID, "quota-parent-request", "default", 1701)

	// The parent becomes interrupted before quota is checked, so its single
	// concurrency slot is available to the child.
	dispatched := observePending(t, ctx, quotaDB, conn, parent.ID, 1701,
		subagentPending("quota-shared", "shared", "shared child"))
	if len(dispatched.Dispatched) != 1 || len(dispatched.Rejected) != 0 {
		t.Fatalf("initial subagent dispatch = %+v", dispatched)
	}
	var runtimeState string
	if err := conn.QueryRow(ctx, `SELECT runtime_state FROM vela.agent_requests WHERE id=$1`, parent.ID).Scan(&runtimeState); err != nil {
		t.Fatal(err)
	} else if runtimeState != "interrupted" {
		t.Fatalf("parent runtime state = %q, want interrupted", runtimeState)
	}

	// The active child now owns the only slot. A sibling is rejected, while
	// alias and dedicated-target handling still run before quota evaluation.
	rejectionMetric := metrics.Default().TenantQuotaRejections.WithLabelValues("concurrent", "subagent")
	rejectionsBefore := testutil.ToFloat64(rejectionMetric)
	observed := observePending(t, ctx, quotaDB, conn, parent.ID, 1701,
		subagentPending("quota-shared", "shared", "shared child"),
		subagentPending("quota-sibling", "shared", "blocked sibling"),
		subagentPending("quota-invalid", "unknown", "invalid target"),
		subagentPending("quota-dedicated", "dedicated", "unavailable dedicated target"))
	if len(observed.Dispatched) != 0 || len(observed.Rejected) != 2 {
		t.Fatalf("mixed subagent observation = %+v", observed)
	}
	if got := testutil.ToFloat64(rejectionMetric); got != rejectionsBefore+1 {
		t.Fatalf("subagent quota rejection metric = %v, want %v", got, rejectionsBefore+1)
	}
	sibling := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "quota-sibling")
	if code := waitErrorCode(t, sibling); code != "quota_exceeded" {
		t.Fatalf("sibling error code = %q, want quota_exceeded", code)
	}
	if !strings.Contains(string(sibling.Resolution), "concurrent") {
		t.Fatalf("sibling rejection does not name dimension: %s", sibling.Resolution)
	}
	if first := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "quota-shared"); first.State != "open" || !first.ChildRequestID.Valid {
		t.Fatalf("quota rejection changed the existing sibling wait: %+v", first)
	}
	if code := waitErrorCode(t, loadSubagentWaitByPending(t, ctx, conn, parent.ID, "quota-invalid")); code != "forbidden" {
		t.Fatalf("invalid alias code = %q, want forbidden", code)
	}
	unavailable := loadSubagentWaitByPending(t, ctx, conn, parent.ID, "quota-dedicated")
	if unavailable.State != "open" || unavailable.ChildRequestID.Valid {
		t.Fatalf("unavailable dedicated target wait = %+v", unavailable)
	}
	if count := countSubagentChildren(t, ctx, conn, parent.ID); count != 1 {
		t.Fatalf("subagent children = %d, want only the first child", count)
	}
}
