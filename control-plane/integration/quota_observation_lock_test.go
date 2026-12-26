//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func observeWhileQuotaLocked(t *testing.T, ctx context.Context, db *store.Store, observation domain.RequestObservation) domain.ObservationResult {
	t.Helper()
	type outcome struct {
		result domain.ObservationResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := db.ObserveRequest(ctx, observation)
		done <- outcome{result: result, err: err}
	}()
	select {
	case output := <-done:
		if output.err != nil {
			t.Fatal(output.err)
		}
		return output.result
	case <-time.After(3 * time.Second):
		t.Fatal("observation without possible dispatch waited for the tenant quota lock")
		return domain.ObservationResult{}
	}
}

func TestSubagentQuotaObservationSkipsLockWithoutDispatch(t *testing.T) {
	ctx, _, server := newRegistry(t)
	parentAgent := register(t, server.URL, "integration", "quota-observation-parent")
	target := register(t, server.URL, "integration", "quota-observation-target")
	activateSubagentAliases(t, server.URL, parentAgent.Agent.ID, "quota-observation-revision",
		map[string]uuid.UUID{"worker": target.Agent.ID})
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	parent := createSubagentParent(t, ctx, quotaDB, conn, parentAgent.Agent.ID,
		"quota-observation-request", "default", 1901)
	available := subagentPending("quota-observation-child", "worker", "child")
	rejected := subagentPending("quota-observation-resolved", "missing", "resolved")
	initial := observePending(t, ctx, quotaDB, conn, parent.ID, 1901, available, rejected)
	if len(initial.Dispatched) != 1 || len(initial.Rejected) != 1 {
		t.Fatalf("initial observation = %+v", initial)
	}

	lockConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close(ctx)
	lockTx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	if _, err := lockTx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:integration"); err != nil {
		t.Fatal(err)
	}

	// One wait has a child and the other is resolved. A fresh repeated
	// observation must update runtime bookkeeping without taking quota locks.
	repeated := observeWhileQuotaLocked(t, ctx, quotaDB, domain.RequestObservation{
		RequestID: parent.ID, SubmissionID: 1901, IssuedAt: dbClock(t, ctx, conn),
		RuntimeState: "interrupted", PendingInputs: []domain.PendingInput{available, rejected},
	})
	if !repeated.Applied || len(repeated.Dispatched) != 0 || len(repeated.Rejected) != 0 {
		t.Fatalf("repeated observation = %+v", repeated)
	}
}

func TestSubagentQuotaStaleAndExpiredObservationsSkipLock(t *testing.T) {
	ctx, _, server := newRegistry(t)
	parentAgent := register(t, server.URL, "integration", "quota-stale-parent")
	target := registerAgentWithPolicy(t, server.URL, "integration", "quota-stale-target", "dedicated")
	activateSubagentAliases(t, server.URL, parentAgent.Agent.ID, "quota-stale-revision",
		map[string]uuid.UUID{"worker": target.Agent.ID})
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	parent := createSubagentParent(t, ctx, quotaDB, conn, parentAgent.Agent.ID,
		"quota-stale-request", "default", 1902)
	pending := subagentPending("quota-stale-child", "worker", "child")
	issued := dbClock(t, ctx, conn)
	// The unavailable dedicated target leaves an open wait without a child.
	observeAt(t, ctx, quotaDB, conn, parent.ID, 1902, issued, pending)
	wait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, pending.ID)
	if wait.State != "open" || wait.ChildRequestID.Valid {
		t.Fatalf("target-unavailable wait = %+v", wait)
	}

	lockConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer lockConn.Close(ctx)
	lockTx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	if _, err := lockTx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:integration"); err != nil {
		t.Fatal(err)
	}
	stale := observeWhileQuotaLocked(t, ctx, quotaDB, domain.RequestObservation{
		RequestID: parent.ID, SubmissionID: 1902, IssuedAt: issued,
		RuntimeState: "interrupted", PendingInputs: []domain.PendingInput{pending},
	})
	if stale.Applied {
		t.Fatal("stale observation was applied")
	}

	if _, err := conn.Exec(ctx, `UPDATE vela.request_waits
SET deadline_at=clock_timestamp() - interval '1 second' WHERE id=$1`, wait.ID); err != nil {
		t.Fatal(err)
	}
	expired := observeWhileQuotaLocked(t, ctx, quotaDB, domain.RequestObservation{
		RequestID: parent.ID, SubmissionID: 1902, IssuedAt: dbClock(t, ctx, conn),
		RuntimeState: "interrupted", PendingInputs: []domain.PendingInput{pending},
	})
	if !expired.Applied || len(expired.Dispatched) != 0 {
		t.Fatalf("expired-wait observation = %+v", expired)
	}
}

func TestSubagentQuotaObservationRetriesToPreserveLockOrder(t *testing.T) {
	ctx, _, server := newRegistry(t)
	parentAgent := register(t, server.URL, "integration", "quota-retry-parent")
	target := register(t, server.URL, "integration", "quota-retry-target")
	activateSubagentAliases(t, server.URL, parentAgent.Agent.ID, "quota-retry-revision",
		map[string]uuid.UUID{"worker": target.Agent.ID})
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	parent := createSubagentParent(t, ctx, quotaDB, conn, parentAgent.Agent.ID,
		"quota-retry-request", "default", 1903)
	pending := subagentPending("quota-retry-child", "worker", "child")
	unavailable := subagentPending(pending.ID, "missing", "child")
	initial := observePending(t, ctx, quotaDB, conn, parent.ID, 1903, unavailable)
	if len(initial.Rejected) != 1 {
		t.Fatalf("initial rejected observation = %+v", initial)
	}
	wait := loadSubagentWaitByPending(t, ctx, conn, parent.ID, pending.ID)
	if wait.State != "resolved" || wait.ChildRequestID.Valid {
		t.Fatalf("initial resolved wait = %+v", wait)
	}
	issued := dbClock(t, ctx, conn)

	// Hold the request row first. The observation pre-reads a resolved wait,
	// skips quota, and then waits here without holding any quota or tree locks.
	requestConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer requestConn.Close(ctx)
	requestTx, err := requestConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = requestTx.Rollback(ctx) }()
	var lockedID uuid.UUID
	if err := requestTx.QueryRow(ctx, `SELECT id FROM vela.agent_requests WHERE id=$1 FOR UPDATE`, parent.ID).
		Scan(&lockedID); err != nil {
		t.Fatal(err)
	}
	quotaConn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer quotaConn.Close(ctx)
	quotaTx, err := quotaConn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = quotaTx.Rollback(ctx) }()
	if _, err := quotaTx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:integration"); err != nil {
		t.Fatal(err)
	}

	observationResult := make(chan domain.ObservationResult, 1)
	observationErr := make(chan error, 1)
	go func() {
		result, err := quotaDB.ObserveRequest(ctx, domain.RequestObservation{
			RequestID: parent.ID, SubmissionID: 1903, IssuedAt: issued,
			RuntimeState: "interrupted", PendingInputs: []domain.PendingInput{pending},
		})
		if err != nil {
			observationErr <- err
			return
		}
		observationResult <- result
	}()
	monitor, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close(ctx)
	select {
	case err := <-observationErr:
		t.Fatalf("observation returned before the request-row wait: %v", err)
	case result := <-observationResult:
		t.Fatalf("observation completed before the request-row wait: %+v", result)
	default:
	}
	eventually(t, 5*time.Second, func() bool {
		var waiting int
		err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE application_name='vela-control-plane' AND wait_event_type='Lock' AND query LIKE '%FOR UPDATE%'`).
			Scan(&waiting)
		return err == nil && waiting >= 1
	})

	// Make dispatch possible while the request row is locked. The observation
	// must roll back its row lock and restart before acquiring tenant quota.
	if _, err := requestTx.Exec(ctx, `UPDATE vela.request_waits
SET state='open', resolution_kind=NULL, resolution_source=NULL, resolution=NULL,
    resolved_at=NULL, next_attempt_at=NULL, lease_owner=NULL, lease_expires_at=NULL
WHERE id=$1`, wait.ID); err != nil {
		t.Fatal(err)
	}
	if err := requestTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, func() bool {
		var waiting int
		err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE application_name='vela-control-plane' AND wait_event_type='Lock' AND query LIKE '%pg_advisory_xact_lock%'`).
			Scan(&waiting)
		return err == nil && waiting >= 1
	})
	if err := monitor.QueryRow(ctx, `SELECT id FROM vela.agent_requests WHERE id=$1 FOR UPDATE NOWAIT`, parent.ID).
		Scan(&lockedID); err != nil {
		t.Fatalf("observation held the request row while waiting for quota: %v", err)
	}

	// The retried observation holds the shared transition gate while it waits
	// for quota, so a concurrent override mutation must also wait.
	adminResult := make(chan error, 1)
	two := int64(2)
	go func() {
		_, err := quotaDB.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
			MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: &two},
		}, "test")
		adminResult <- err
	}()
	eventually(t, 5*time.Second, func() bool {
		var waiting int
		err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE application_name='vela-control-plane' AND wait_event_type='Lock' AND query LIKE '%pg_advisory_xact_lock%'`).
			Scan(&waiting)
		return err == nil && waiting >= 2
	})
	select {
	case err := <-adminResult:
		t.Fatalf("admin bypassed the observing admission: %v", err)
	default:
	}
	if err := quotaTx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-observationErr:
		t.Fatal(err)
	case result := <-observationResult:
		if len(result.Dispatched) != 1 {
			t.Fatalf("retried observation dispatch = %+v", result)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retried observation did not finish after quota was released")
	}
	if err := <-adminResult; err != nil {
		t.Fatal(err)
	}
}
