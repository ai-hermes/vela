//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func aggregateIsIdle(t *testing.T, ctx context.Context, db *store.Store, agentID uuid.UUID, aggregateID string, cutoff time.Time) bool {
	t.Helper()
	rows, err := db.ListIdleActive(ctx, cutoff, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.AgentID == agentID && row.AggregateID == aggregateID {
			return true
		}
	}
	return false
}

func TestIdlePredicateAndSuspendFence(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-idle-predicate")
	seed := env.createRequest(t, agent, "idle-seed", "agg-idle")
	env.completeRequest(t, seed.ID)
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-idle")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	bindingID := *record.ActiveBindingID
	aggregateID := "agg-idle"

	insertReq := func(key, status string, runtimeState *string, cancel bool) uuid.UUID {
		t.Helper()
		id := uuid.New()
		var state any
		if runtimeState != nil {
			state = *runtimeState
		}
		env.exec(t, `INSERT INTO vela.agent_requests
			(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status,
			 agent_id, binding_id, aggregate_id, runtime_state, cancel_requested_at, cancel_reason)
			VALUES ($1, 'integration', $2, $3, 'p', 'h', $4, $5, $6, $7, $8,
			 CASE WHEN $9 THEN clock_timestamp() ELSE NULL END,
			 CASE WHEN $9 THEN 'test' ELSE NULL END)`,
			id, seed.HarnessID, key, status, agent.Agent.ID, bindingID, aggregateID, state, cancel)
		return id
	}
	insertWait := func(requestID uuid.UUID, state string) {
		t.Helper()
		env.exec(t, `INSERT INTO vela.request_waits
			(tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
			 kind, state, deadline_at, resolution_kind)
			VALUES ('integration', $1, 'submission_input', $2, 1, $3, 'tool_approval', $4,
			 clock_timestamp() + interval '1 hour',
			 CASE WHEN $4 IN ('resolved', 'delivering') THEN 'approve' ELSE NULL END)`,
			agent.Agent.ID, requestID, "pi-"+uuid.NewString(), state)
	}
	cleanup := func(id uuid.UUID) {
		env.exec(t, `DELETE FROM vela.agent_requests WHERE id=$1`, id)
	}

	check := func(name string, wantIdle bool) {
		t.Helper()
		env.ageAggregate(t, agent.Agent.ID, aggregateID, time.Hour)
		record := env.aggregateRecord(t, agent.Agent.ID, aggregateID)
		idle := aggregateIsIdle(t, env.ctx, env.db, agent.Agent.ID, aggregateID, time.Now())
		if idle != wantIdle {
			t.Fatalf("%s: ListIdleActive idle=%v, want %v", name, idle, wantIdle)
		}
		claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, aggregateID,
			bindingID, "test-owner", time.Minute, record.LastActivityAt)
		if err != nil {
			t.Fatalf("%s: claim fence: %v", name, err)
		}
		if claimed != wantIdle {
			t.Fatalf("%s: claim fence claimed=%v, want %v", name, claimed, wantIdle)
		}
		if claimed {
			restored, err := env.db.RestoreAggregateSuspending(env.ctx, domain.AggregateLease{TenantID: "integration", AgentID: agent.Agent.ID,
				AggregateID: aggregateID, BindingID: &bindingID, State: "suspending", Owner: "test-owner"})
			if err != nil || !restored {
				t.Fatalf("%s: restore after claim: restored=%v err=%v", name, restored, err)
			}
		}
	}

	// queued request blocks idle/suspend.
	queued := insertReq("idle-queued", "queued", nil, false)
	check("queued", false)
	cleanup(queued)

	// admitted running or unknown runtime_state blocks idle/suspend.
	unknown := insertReq("idle-unknown", "admitted", nil, false)
	check("admitted-unknown-state", false)
	cleanup(unknown)
	running := "running"
	runningReq := insertReq("idle-running", "admitted", &running, false)
	check("admitted-running", false)
	cleanup(runningReq)

	// admitted interrupted with no pending delivery is idle.
	interrupted := "interrupted"
	admitted := insertReq("idle-interrupted", "admitted", &interrupted, false)
	check("admitted-interrupted", true)

	// an open wait is still idle (run is quiescent); resolved/delivering waits
	// are pending delivery and block idle/suspend.
	insertWait(admitted, "open")
	check("open-wait", true)
	env.exec(t, `DELETE FROM vela.request_waits WHERE request_uuid=$1`, admitted)
	insertWait(admitted, "resolved")
	check("resolved-wait", false)
	env.exec(t, `DELETE FROM vela.request_waits WHERE request_uuid=$1`, admitted)
	insertWait(admitted, "delivering")
	check("delivering-wait", false)
	env.exec(t, `DELETE FROM vela.request_waits WHERE request_uuid=$1`, admitted)
	insertWait(admitted, "void")
	check("void-wait", true)
	cleanup(admitted)

	// cancel intent blocks idle/suspend.
	cancelled := insertReq("idle-cancel", "admitted", &interrupted, true)
	check("cancel-intent", false)
	cleanup(cancelled)

	// suspended/suspending aggregates are not active idle candidates and the
	// fence cannot claim them.
	env.exec(t, `UPDATE vela.aggregate_bindings SET state='suspended', suspended_at=clock_timestamp()
		WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agent.Agent.ID, aggregateID)
	env.ageAggregate(t, agent.Agent.ID, aggregateID, time.Hour)
	record = env.aggregateRecord(t, agent.Agent.ID, aggregateID)
	if aggregateIsIdle(t, env.ctx, env.db, agent.Agent.ID, aggregateID, time.Now()) {
		t.Fatal("suspended aggregate listed as idle active")
	}
	if claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, aggregateID,
		bindingID, "test-owner", time.Minute, record.LastActivityAt); err != nil || claimed {
		t.Fatalf("claim on suspended aggregate = %v err=%v, want false", claimed, err)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET state='active', suspended_at=NULL
		WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agent.Agent.ID, aggregateID)

	// The fence also requires last_activity_at to match the observed candidate.
	env.ageAggregate(t, agent.Agent.ID, aggregateID, time.Hour)
	record = env.aggregateRecord(t, agent.Agent.ID, aggregateID)
	if touched, err := env.db.TouchAggregateActivity(env.ctx, "integration", agent.Agent.ID, aggregateID, bindingID); err != nil || !touched {
		t.Fatalf("touch active aggregate = %v err=%v", touched, err)
	}
	if claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, aggregateID,
		bindingID, "test-owner", time.Minute, record.LastActivityAt); err != nil || claimed {
		t.Fatalf("claim after concurrent touch = %v err=%v, want false", claimed, err)
	}

	// Concurrent claim vs touch: exactly one side wins.
	for i := 0; i < 20; i++ {
		env.ageAggregate(t, agent.Agent.ID, aggregateID, time.Hour)
		record = env.aggregateRecord(t, agent.Agent.ID, aggregateID)
		seen := record.LastActivityAt
		var wg sync.WaitGroup
		var claimWon, touchWon bool
		var claimErr, touchErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			claimWon, claimErr = env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, aggregateID,
				bindingID, "race-owner", time.Minute, seen)
		}()
		go func() {
			defer wg.Done()
			touchWon, touchErr = env.db.TouchAggregateActivity(env.ctx, "integration", agent.Agent.ID, aggregateID, bindingID)
		}()
		wg.Wait()
		if claimErr != nil || touchErr != nil {
			t.Fatalf("race %d: claimErr=%v touchErr=%v", i, claimErr, touchErr)
		}
		if claimWon == touchWon {
			t.Fatalf("race %d: claimWon=%v touchWon=%v, want exactly one winner", i, claimWon, touchWon)
		}
		env.exec(t, `UPDATE vela.aggregate_bindings
			SET state='active', lease_owner=NULL, lease_expires_at=NULL, suspended_at=NULL
			WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id=$2`, agent.Agent.ID, aggregateID)
	}
}

func TestSuspendingFailureRestoreAndLeaseReclaim(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-suspending-reclaim")
	req := env.createRequest(t, agent, "suspending-seed", "agg-reclaim")
	env.completeRequest(t, req.ID)
	maintainer := env.maintainer(10 * time.Minute)

	// prepare-sleep busy restores active and refreshes last_activity_at so the
	// candidate is not immediately retried.
	env.ageAggregate(t, agent.Agent.ID, "agg-reclaim", 20*time.Minute)
	oldRecord := env.aggregateRecord(t, agent.Agent.ID, "agg-reclaim")
	env.actorStub.setPrepareStatus(http.StatusConflict)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 0 {
		t.Fatalf("busy suspend count=%d err=%v", count, err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-reclaim")
	if record.State != "active" || record.LeaseOwner != nil || record.LeaseExpiresAt != nil {
		t.Fatalf("busy suspend left state=%s lease=%+v/%+v", record.State, record.LeaseOwner, record.LeaseExpiresAt)
	}
	if record.LastActivityAt == nil || oldRecord.LastActivityAt == nil || !record.LastActivityAt.After(*oldRecord.LastActivityAt) {
		t.Fatalf("busy suspend did not refresh last_activity_at: before=%v after=%v", oldRecord.LastActivityAt, record.LastActivityAt)
	}
	env.actorStub.setPrepareStatus(http.StatusOK)

	// Success commits suspending -> suspended and clears the lease.
	env.ageAggregate(t, agent.Agent.ID, "agg-reclaim", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("suspend count=%d err=%v", count, err)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "agg-reclaim")
	if record.State != "suspended" || record.SuspendedAt == nil || record.LeaseOwner != nil || record.LeaseExpiresAt != nil {
		t.Fatalf("suspended record = %+v", record)
	}

	// Expired suspending lease (crash recovery) returns to active; a live lease
	// is left untouched.
	env.exec(t, `UPDATE vela.aggregate_bindings
		SET state='suspending', suspended_at=NULL, lease_owner='dead-owner',
		    lease_expires_at=clock_timestamp() - interval '1 minute',
		    last_activity_at=clock_timestamp() - interval '1 hour'
		WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-reclaim'`, agent.Agent.ID)
	reclaimed, err := maintainer.ReclaimExpiredSuspending(env.ctx)
	if err != nil || reclaimed != 1 {
		t.Fatalf("reclaim suspending count=%d err=%v", reclaimed, err)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "agg-reclaim")
	if record.State != "active" || record.LeaseOwner != nil || record.LeaseExpiresAt != nil {
		t.Fatalf("reclaimed suspending record = %+v", record)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings
		SET state='suspending', lease_owner='live-owner',
		    lease_expires_at=clock_timestamp() + interval '1 minute'
		WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-reclaim'`, agent.Agent.ID)
	reclaimed, err = maintainer.ReclaimExpiredSuspending(env.ctx)
	if err != nil || reclaimed != 0 {
		t.Fatalf("live suspending lease reclaimed count=%d err=%v", reclaimed, err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-reclaim"); record.State != "suspending" {
		t.Fatalf("live suspending lease state = %+v", record)
	}
}

func startPhase2Workers(t *testing.T, env *phase2Env, withReconciler bool) context.CancelFunc {
	t.Helper()
	redisStream, err := stream.Open(env.ctx, testRedisAddr, "", 0,
		"test:phase2:requests", "test-phase2-dispatchers", "phase2-worker-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = redisStream.Close() })
	runCtx, stop := context.WithCancel(env.ctx)
	t.Cleanup(stop)
	go (&worker.Relay{Store: env.db, Stream: redisStream, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(runCtx)
	go (&worker.Dispatcher{
		Store: env.db, Stream: redisStream, Resolver: env.resolver, Resumer: env.provisioner,
		MinIdle: 100 * time.Millisecond, Logger: env.logger,
	}).Run(runCtx)
	if withReconciler {
		go (&worker.Reconciler{
			Store: env.db, Resolver: env.resolver,
			Interval: 10 * time.Millisecond, Logger: env.logger,
		}).Run(runCtx)
		go (&worker.Harvester{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(runCtx)
	}
	return stop
}

func TestDedicatedSuspendApprovalWakeComplete(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-approval-e2e")
	env.actorStub.setRequestBehavior("approval-e2e", stubRequestBehavior{
		status: "placed", state: "interrupted",
		pending: []map[string]any{{
			"id": "pi_1", "kind": "tool_approval", "name": "bash",
			"arguments": map[string]any{"command": "ls"},
		}},
		afterStatus: "done",
	})
	startPhase2Workers(t, env, true)
	req := env.createRequest(t, agent, "approval-e2e", "agg-approval")

	eventually(t, 10*time.Second, func() bool {
		view, err := env.db.GetRequestWaitView(env.ctx, "integration", req.ID)
		return err == nil && len(view.PendingInputs) == 1 && view.PendingInputs[0].ID == "pi_1"
	})
	current, err := env.db.GetRequestByID(env.ctx, req.ID)
	if err != nil || current.Status != "admitted" || current.RuntimeState != "interrupted" {
		t.Fatalf("request before suspend = %+v err=%v", current, err)
	}

	maintainer := env.maintainer(10 * time.Minute)
	env.ageAggregate(t, agent.Agent.ID, "agg-approval", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("idle suspend with pending approval count=%d err=%v", count, err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-approval")
	if record.State != "suspended" || record.SuspendedAt == nil {
		t.Fatalf("aggregate after suspend = %+v", record)
	}

	// R1: reconciler must not poll/Ready the suspended interrupted request.
	readyBefore := env.actorStub.readyCallCount()
	time.Sleep(80 * time.Millisecond)
	if env.actorStub.readyCallCount() != readyBefore {
		t.Fatalf("reconciler woke suspended aggregate: ready calls %d -> %d", readyBefore, env.actorStub.readyCallCount())
	}
	if current, err := env.db.GetRequestByID(env.ctx, req.ID); err != nil || current.Status != "admitted" {
		t.Fatalf("suspended request changed status: %+v err=%v", current, err)
	}

	// Tenant decision persists as resolved but does not synchronously wake the
	// suspended aggregate; the wait worker resumes and delivers it later.
	status, body := doInputHTTP(t, env.server.URL, req.ID, testAPIToken, map[string]any{
		"idempotencyKey": "approval-key-1", "target": "pi_1", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted {
		t.Fatalf("tenant input status=%d body=%s", status, body)
	}
	response := decodeInputResponse(t, body)
	if response.Accepted || response.Delivery != "queued" {
		t.Fatalf("suspended input response = %+v, want queued", response)
	}
	if env.actorStub.inputCallCount() != 0 {
		t.Fatal("immediate tenant input bypassed suspend fence and called runtime")
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-approval"); record.State != "suspended" {
		t.Fatalf("immediate input changed aggregate state: %+v", record)
	}

	deliverer := &worker.WaitDeliverer{
		Store: env.db, Handlers: worker.NewResolutionHandlers(env.db, env.resolver, env.provisioner),
		Logger: env.logger, Batch: 10, Lease: time.Minute, MaxAttempts: 5,
	}
	if err := deliverer.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if env.actorStub.inputCallCount() != 1 {
		t.Fatalf("runtime input calls=%d, want 1", env.actorStub.inputCallCount())
	}
	inputs := env.actorStub.submissionInputs("approval-e2e")
	if len(inputs) != 1 || inputs[0].Target != "pi_1" || inputs[0].Kind != "approve" {
		t.Fatalf("runtime input = %+v", inputs)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "agg-approval")
	if record.State != "active" || record.SuspendedAt != nil {
		t.Fatalf("aggregate after wake = %+v", record)
	}
	eventually(t, 10*time.Second, func() bool {
		current, err := env.db.GetRequestByID(env.ctx, req.ID)
		return err == nil && current.Status == "completed"
	})
}

func TestSuspendDeliveryRaceIntegration(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "dedicated-suspend-race")
	env.actorStub.setRequestBehavior("race-req", stubRequestBehavior{
		status: "placed", state: "interrupted",
		pending:     []map[string]any{{"id": "pi_race", "kind": "tool_approval", "name": "bash"}},
		afterStatus: "done",
	})
	startPhase2Workers(t, env, true)
	req := env.createRequest(t, agent, "race-req", "agg-suspend-race")
	eventually(t, 10*time.Second, func() bool {
		view, err := env.db.GetRequestWaitView(env.ctx, "integration", req.ID)
		return err == nil && len(view.PendingInputs) == 1
	})
	deliverer := &worker.WaitDeliverer{
		Store: env.db, Handlers: worker.NewResolutionHandlers(env.db, env.resolver, env.provisioner),
		Logger: env.logger, Batch: 10, Lease: time.Minute, MaxAttempts: 5,
	}

	// Delivery wins: the idle candidate is observed while the wait is still
	// open, then the decision resolves before the fence claim. The fence must
	// miss because a resolved wait is pending delivery.
	env.ageAggregate(t, agent.Agent.ID, "agg-suspend-race", 20*time.Minute)
	record := env.aggregateRecord(t, agent.Agent.ID, "agg-suspend-race")
	if record.ActiveBindingID == nil {
		t.Fatal("missing active binding")
	}
	bindingID := *record.ActiveBindingID
	if !aggregateIsIdle(t, env.ctx, env.db, agent.Agent.ID, "agg-suspend-race", time.Now()) {
		t.Fatal("candidate not idle before delivery")
	}
	view, err := env.db.GetRequestWaitView(env.ctx, "integration", req.ID)
	if err != nil || len(view.PendingInputs) != 1 {
		t.Fatalf("wait view = %+v err=%v", view, err)
	}
	// Resolve via store first to simulate a decision landing between listing
	// the candidate and the sleep claim.
	waitID, err := waitIDForPending(t, env, req.ID, "pi_race")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := env.db.ResolveWait(env.ctx, domain.ResolveWaitParams{
		ID: waitID, RequestUUID: req.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil || !ok {
		t.Fatalf("resolve wait = %v err=%v", ok, err)
	}
	if claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, "agg-suspend-race",
		bindingID, "race-owner", time.Minute, record.LastActivityAt); err != nil || claimed {
		t.Fatalf("sleep claim after delivery landed = %v err=%v, want false", claimed, err)
	}
	if record := env.aggregateRecord(t, agent.Agent.ID, "agg-suspend-race"); record.State != "active" {
		t.Fatalf("aggregate changed despite fence miss: %+v", record)
	}
	if err := deliverer.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if env.actorStub.inputCallCount() != 1 {
		t.Fatalf("delivery-won input calls=%d, want 1", env.actorStub.inputCallCount())
	}

	// Sleep wins: a second request's aggregate is fenced into suspending while
	// its decision is still pending; delivery must defer without a runtime
	// call, then succeed after the aggregate is restored.
	env.actorStub.setRequestBehavior("race-req-2", stubRequestBehavior{
		status: "placed", state: "interrupted",
		pending:     []map[string]any{{"id": "pi_race_2", "kind": "tool_approval", "name": "bash"}},
		afterStatus: "done",
	})
	req2 := env.createRequest(t, agent, "race-req-2", "agg-suspend-race-2")
	eventually(t, 10*time.Second, func() bool {
		view, err := env.db.GetRequestWaitView(env.ctx, "integration", req2.ID)
		return err == nil && len(view.PendingInputs) == 1
	})
	env.ageAggregate(t, agent.Agent.ID, "agg-suspend-race-2", 20*time.Minute)
	record2 := env.aggregateRecord(t, agent.Agent.ID, "agg-suspend-race-2")
	binding2 := *record2.ActiveBindingID
	if claimed, err := env.db.ClaimAggregateSuspending(env.ctx, "integration", agent.Agent.ID, "agg-suspend-race-2",
		binding2, "sleep-owner", time.Minute, record2.LastActivityAt); err != nil || !claimed {
		t.Fatalf("sleep claim = %v err=%v, want true", claimed, err)
	}
	wait2, err := waitIDForPending(t, env, req2.ID, "pi_race_2")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := env.db.ResolveWait(env.ctx, domain.ResolveWaitParams{
		ID: wait2, RequestUUID: req2.ID, ResolutionKind: "approve", ResolutionSource: "user",
		Resolution: json.RawMessage(`{}`),
	}); err != nil || !ok {
		t.Fatalf("resolve wait2 = %v err=%v", ok, err)
	}
	beforeInputs := env.actorStub.inputCallCount()
	if err := deliverer.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if env.actorStub.inputCallCount() != beforeInputs {
		t.Fatal("deliverer called runtime while aggregate was suspending")
	}
	var waitState string
	var attempts int
	var lastError pgtype.Text
	if err := env.execQueryRow(t, `SELECT state, delivery_attempts, last_error FROM vela.request_waits WHERE id=$1`, wait2).
		Scan(&waitState, &attempts, &lastError); err != nil {
		t.Fatal(err)
	}
	if waitState != "resolved" || attempts != 0 || !lastError.Valid {
		t.Fatalf("deferred wait = state:%s attempts:%d err:%+v", waitState, attempts, lastError)
	}
	if restored, err := env.db.RestoreAggregateSuspending(env.ctx, domain.AggregateLease{TenantID: "integration", AgentID: agent.Agent.ID,
		AggregateID: "agg-suspend-race-2", BindingID: &binding2, State: "suspending", Owner: "sleep-owner"}); err != nil || !restored {
		t.Fatalf("restore suspending = %v err=%v", restored, err)
	}
	env.exec(t, `UPDATE vela.request_waits SET next_attempt_at=clock_timestamp() - interval '1 second' WHERE id=$1`, wait2)
	if err := deliverer.Once(env.ctx); err != nil {
		t.Fatal(err)
	}
	if env.actorStub.inputCallCount() != beforeInputs+1 {
		t.Fatalf("delivery after restore input calls=%d, want %d", env.actorStub.inputCallCount(), beforeInputs+1)
	}
}

func waitIDForPending(t *testing.T, env *phase2Env, requestID uuid.UUID, pendingID string) (uuid.UUID, error) {
	t.Helper()
	conn, err := pgx.Connect(env.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(env.ctx)
	var id uuid.UUID
	err = conn.QueryRow(env.ctx, `SELECT id FROM vela.request_waits
		WHERE request_uuid=$1 AND pending_id=$2 AND subject_type='submission_input'`, requestID, pendingID).Scan(&id)
	return id, err
}

func (e *phase2Env) execQueryRow(t *testing.T, sql string, args ...any) pgx.Row {
	t.Helper()
	conn, err := pgx.Connect(e.ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn.QueryRow(e.ctx, sql, args...)
}

func TestPreDeleteCancelConvergesAndDeletes(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		agent := env.registerDedicated(t, "dedicated-predeletes-queued")
		req := env.createRequest(t, agent, "predelete-queued", "agg-predelete-q")
		record := env.aggregateRecord(t, agent.Agent.ID, "agg-predelete-q")
		actorName := env.actorName(agent.Agent.ID, "agg-predelete-q")
		env.exec(t, `UPDATE vela.aggregate_bindings
			SET state='suspended', suspended_at=clock_timestamp() - interval '2 hours',
			    last_activity_at=clock_timestamp() - interval '2 hours'
			WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-predelete-q'`, agent.Agent.ID)
		maintainer := env.maintainer(10 * time.Minute)
		maintainer.AggregateDeleteAfter = time.Hour
		if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 0 {
			t.Fatalf("pre-cancel delete count=%d err=%v", count, err)
		}
		if _, _, ok := env.ate.actorState(actorName); !ok {
			t.Fatal("actor deleted before queued request converged")
		}
		var cancelReason pgtype.Text
		if err := env.execQueryRow(t, `SELECT cancel_reason FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&cancelReason); err != nil ||
			!cancelReason.Valid || cancelReason.String != "aggregate_deleted" {
			t.Fatalf("cancel reason = %+v err=%v", cancelReason, err)
		}
		canceler := &worker.Canceler{Store: env.db, Logger: env.logger, Batch: 10}
		if err := canceler.Once(env.ctx); err != nil {
			t.Fatal(err)
		}
		current, err := env.db.GetRequestByID(env.ctx, req.ID)
		if err != nil || current.Status != "failed" {
			t.Fatalf("queued request after canceler = %+v err=%v", current, err)
		}
		if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 1 {
			t.Fatalf("delete after convergence count=%d err=%v", count, err)
		}
		record = env.aggregateRecord(t, agent.Agent.ID, "agg-predelete-q")
		if record.State != "retired" {
			t.Fatalf("aggregate after delete = %+v", record)
		}
		if _, _, ok := env.ate.actorState(actorName); ok {
			t.Fatal("deleted aggregate left an orphan actor")
		}
	})

	t.Run("admitted", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		agent := env.registerDedicated(t, "dedicated-predeletes-admitted")
		env.actorStub.setRequestBehavior("predelete-admitted", stubRequestBehavior{
			status: "placed", state: "running",
		})
		startPhase2Workers(t, env, false)
		req := env.createRequest(t, agent, "predelete-admitted", "agg-predelete-a")
		eventually(t, 10*time.Second, func() bool {
			current, err := env.db.GetRequestByID(env.ctx, req.ID)
			return err == nil && current.Status == "admitted"
		})
		actorName := env.actorName(agent.Agent.ID, "agg-predelete-a")
		env.exec(t, `UPDATE vela.aggregate_bindings
			SET state='suspended', suspended_at=clock_timestamp() - interval '2 hours',
			    last_activity_at=clock_timestamp() - interval '2 hours'
			WHERE tenant_id='integration' AND agent_id=$1 AND aggregate_id='agg-predelete-a'`, agent.Agent.ID)
		maintainer := env.maintainer(10 * time.Minute)
		maintainer.AggregateDeleteAfter = time.Hour
		if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 0 {
			t.Fatalf("pre-cancel delete count=%d err=%v", count, err)
		}
		if _, _, ok := env.ate.actorState(actorName); !ok {
			t.Fatal("actor deleted before admitted request converged")
		}
		var cancelReason pgtype.Text
		if err := env.execQueryRow(t, `SELECT cancel_reason FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&cancelReason); err != nil ||
			!cancelReason.Valid || cancelReason.String != "aggregate_deleted" {
			t.Fatalf("admitted cancel reason = %+v err=%v", cancelReason, err)
		}
		canceler := &worker.Canceler{
			Store: env.db, Resolver: env.resolver, Resumer: env.provisioner,
			Logger: env.logger, Batch: 10, MaxAttempts: 5, Lease: time.Minute,
		}
		if err := canceler.Once(env.ctx); err != nil {
			t.Fatal(err)
		}
		current, err := env.db.GetRequestByID(env.ctx, req.ID)
		if err != nil || current.CancelAcceptedAt == nil || current.Status != "admitted" {
			t.Fatalf("admitted request after canceler = %+v err=%v", current, err)
		}
		// Canceler resumed the aggregate; reconciler observes the runtime
		// terminal state and settles the request.
		reconciler := &worker.Reconciler{
			Store: env.db, Resolver: env.resolver,
			Interval: 10 * time.Millisecond, Logger: env.logger,
		}
		reconcilerOnce(t, env, reconciler)
		eventually(t, 5*time.Second, func() bool {
			current, err := env.db.GetRequestByID(env.ctx, req.ID)
			return err == nil && current.Status == "failed"
		})
		env.ageAggregate(t, agent.Agent.ID, "agg-predelete-a", 20*time.Minute)
		if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
			t.Fatalf("resuspend after cancel count=%d err=%v", count, err)
		}
		env.ageAggregate(t, agent.Agent.ID, "agg-predelete-a", 2*time.Hour)
		if count, err := maintainer.DeleteIdle(env.ctx, 10); err != nil || count != 1 {
			t.Fatalf("delete after admitted convergence count=%d err=%v", count, err)
		}
		record := env.aggregateRecord(t, agent.Agent.ID, "agg-predelete-a")
		if record.State != "retired" {
			t.Fatalf("aggregate after delete = %+v", record)
		}
		if _, _, ok := env.ate.actorState(actorName); ok {
			t.Fatal("deleted aggregate left an orphan actor")
		}
	})

	t.Run("admin retire preserves 409 without side effects", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		agent := env.registerDedicated(t, "dedicated-predeletes-admin")
		req := env.createRequest(t, agent, "predelete-admin", "agg-predelete-admin")
		if _, err := env.provisioner.RetireAggregate(env.ctx, "integration", agent.Agent.ID, "agg-predelete-admin"); !errors.Is(err, domain.ErrAggregateInFlight) {
			t.Fatalf("retire in-flight error = %v, want ErrAggregateInFlight", err)
		}
		var cancelAt pgtype.Timestamptz
		if err := env.execQueryRow(t, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&cancelAt); err != nil || cancelAt.Valid {
			t.Fatalf("admin retire must not write cancel intent: %+v err=%v", cancelAt, err)
		}
		if current, err := env.db.GetRequestByID(env.ctx, req.ID); err != nil || current.Status != "queued" {
			t.Fatalf("admin retire changed request: %+v err=%v", current, err)
		}
		if record := env.aggregateRecord(t, agent.Agent.ID, "agg-predelete-admin"); record.State != "active" {
			t.Fatalf("admin retire changed state despite in-flight: %+v", record)
		}
		if _, err := env.provisioner.ResetAggregate(env.ctx, "integration", agent.Agent.ID, "agg-predelete-admin"); !errors.Is(err, domain.ErrAggregateInFlight) {
			t.Fatalf("reset in-flight error = %v, want ErrAggregateInFlight", err)
		}
		if err := env.execQueryRow(t, `SELECT cancel_requested_at FROM vela.agent_requests WHERE id=$1`, req.ID).Scan(&cancelAt); err != nil || cancelAt.Valid {
			t.Fatalf("admin reset must not write cancel intent: %+v err=%v", cancelAt, err)
		}
	})
}

func reconcilerOnce(t *testing.T, env *phase2Env, r *worker.Reconciler) {
	t.Helper()
	// Reconciler has no exported Once; run a short loop and stop after the
	// admitted request settles.
	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	go r.Run(ctx)
	go (&worker.Harvester{Store: env.db, Resolver: env.resolver, Interval: 10 * time.Millisecond, Logger: env.logger}).Run(ctx)
	eventually(t, 5*time.Second, func() bool {
		var admitted int
		if err := env.execQueryRow(t, `SELECT count(*) FROM vela.agent_requests WHERE status='admitted'`).Scan(&admitted); err != nil {
			return false
		}
		return admitted == 0
	})
	cancel()
}
