//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	dbquery "github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type quotaTransitionCreateResult struct {
	request domain.Request
	created bool
	err     error
}

func TestTenantQuotaTransitionWaitsForUnlimitedAdmission(t *testing.T) {
	ctx, registry, _ := newRegistry(t)
	agentID, err := registry.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	quotaDB := openQuotaStore(t, ctx, domain.TenantQuotaLimits{MaxConcurrent: 1})
	zero := int64(0)
	if _, err := quotaDB.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: &zero},
	}, "test"); err != nil {
		t.Fatal(err)
	}

	// Hold an uncommitted row with the first submission's natural key. Its
	// initial replay lookup cannot see the row, but its later INSERT must wait.
	// This deterministically keeps the unlimited admission in flight after it
	// has read the disabled configuration and taken the shared transition gate.
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	blocker, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(ctx) }()
	q := dbquery.New(blocker)
	binding, err := q.GetAgentBinding(ctx, dbquery.GetAgentBindingParams{
		TenantID: "integration", AgentID: agentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	const firstRequestID = "transition-unlimited"
	if _, err := q.InsertRequest(ctx, dbquery.InsertRequestParams{
		ID: uuid.New(), TenantID: "integration", HarnessID: binding.HarnessID,
		RequestID: firstRequestID, AggregateID: "default", Prompt: "first", PromptHash: domain.HashPrompt("first"),
		AgentID: agentID, BindingID: binding.ID,
		BudgetTokens:       pgtype.Int8{Int64: 1000, Valid: true},
		BudgetDeadlineAt:   pgtype.Timestamptz{Time: time.Now().Add(time.Hour), Valid: true},
		CallbackEndpointID: uuid.NullUUID{},
	}); err != nil {
		t.Fatal(err)
	}

	firstResult := make(chan quotaTransitionCreateResult, 1)
	go func() {
		request, created, err := quotaDB.CreateRequest(ctx, "integration", agentID,
			firstRequestID, "default", "first")
		firstResult <- quotaTransitionCreateResult{request: request, created: created, err: err}
	}()
	monitor, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer monitor.Close(ctx)
	waitForLock := func(pattern string) error {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var waiting int
			err := monitor.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
WHERE wait_event_type='Lock' AND query LIKE $1`, pattern).Scan(&waiting)
			if err == nil && waiting >= 1 {
				return nil
			}
			time.Sleep(20 * time.Millisecond)
		}
		return context.DeadlineExceeded
	}
	if err := waitForLock("%INSERT INTO vela.agent_requests%"); err != nil {
		select {
		case result := <-firstResult:
			t.Fatalf("first unlimited admission returned before its expected insert wait: created:%v err:%v",
				result.created, result.err)
		default:
		}
		t.Fatal("unlimited admission did not pause before its insert")
	}

	// Another unlimited admission can hold the same shared transition gate and
	// finish while the first admission is blocked. It is terminal before the
	// admin enables concurrency so it does not affect the subsequent check.
	parallelResult := make(chan quotaTransitionCreateResult, 1)
	go func() {
		request, created, err := quotaDB.CreateRequest(ctx, "integration", agentID,
			"transition-parallel", "default", "parallel")
		parallelResult <- quotaTransitionCreateResult{request: request, created: created, err: err}
	}()
	select {
	case result := <-parallelResult:
		if result.err != nil || !result.created {
			t.Fatalf("parallel unlimited admission = created:%v err:%v", result.created, result.err)
		}
		if _, err := monitor.Exec(ctx, `UPDATE vela.agent_requests SET status='completed' WHERE id=$1`, result.request.ID); err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unlimited admissions were serialized by the transition gate")
	}

	one := int64(1)
	adminResult := make(chan error, 1)
	go func() {
		_, err := quotaDB.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
			MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: &one},
		}, "test")
		adminResult <- err
	}()
	if err := waitForLock("%pg_advisory_xact_lock%"); err != nil {
		t.Fatal("admin did not wait for the in-flight unlimited admission")
	}
	select {
	case err := <-adminResult:
		t.Fatalf("admin changed the limit before the unlimited admission committed: %v", err)
	default:
	}

	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-firstResult:
		if result.err != nil || !result.created {
			t.Fatalf("first unlimited admission = created:%v err:%v", result.created, result.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first unlimited admission did not finish after releasing its insert")
	}
	select {
	case err := <-adminResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("admin did not finish after the unlimited admission committed")
	}

	// The enabled limit now observes the request that was still in flight when
	// the admin began its update. A later submission cannot miss that request.
	_, _, err = quotaDB.CreateRequest(ctx, "integration", agentID, "transition-blocked", "default", "blocked")
	requireQuotaRejection(t, err, "concurrent", 5, 5)
}
