//go:build integration

package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestSuspendWorkerRecordRequiresActiveLeaseAndUID(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "suspend-worker-store")
	req := env.createRequest(t, agent, "seed", "default")
	env.completeRequest(t, req.ID)
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	bindingID := *record.ActiveBindingID
	binding, err := db.GetBinding(ctx, bindingID)
	must(err)
	claimed, err := db.ClaimAggregateSuspending(ctx, "integration", agent.Agent.ID, "default",
		bindingID, "owner-1", time.Minute, record.LastActivityAt)
	must(err)
	if !claimed {
		t.Fatal("suspending claim missed")
	}
	lease := domain.AggregateLease{TenantID: "integration", AgentID: agent.Agent.ID, AggregateID: "default",
		BindingID: &bindingID, State: "suspending", Owner: "owner-1"}
	lease.Epoch, err = db.ReadAggregateLease(ctx, lease)
	must(err)
	must(db.SetSuspendWorker(ctx, lease, bindingID, binding.ActorUID, "worker-A"))
	got, err := db.SuspendWorker(ctx, bindingID)
	must(err)
	if got.Worker != "worker-A" || got.ActorUID != binding.ActorUID ||
		got.LeaseOwner != "owner-1" || got.LeaseEpoch != lease.Epoch {
		t.Fatalf("suspend worker record = %+v", got)
	}
	stale := lease
	stale.Epoch++
	if err := db.SetSuspendWorker(ctx, stale, bindingID, binding.ActorUID, "worker-stale"); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("stale lease write error = %v, want ErrAggregateStateChanged", err)
	}
	other := uuid.New()
	wrongBinding := lease
	wrongBinding.BindingID = &other
	if err := db.SetSuspendWorker(ctx, wrongBinding, bindingID, binding.ActorUID, "worker-other"); err == nil {
		t.Fatal("suspend worker accepted a different lease binding")
	}
	must(db.SetSuspendWorker(ctx, lease, bindingID, "", ""))
	got, err = db.SuspendWorker(ctx, bindingID)
	must(err)
	if got.Worker != "" || got.ActorUID != "" || got.LeaseOwner != "" {
		t.Fatalf("cleared suspend worker record = %+v", got)
	}
	if _, err := db.RestoreAggregateSuspending(ctx, lease); err != nil {
		t.Fatal(err)
	}
}

func TestConsecutiveSuspendsReplaceWorkerRecord(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "consecutive-suspend")
	actorName := env.actorName(agent.Agent.ID, "default")
	seed := env.createRequest(t, agent, "seed", "default")
	env.completeRequest(t, seed.ID)
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	bindingID := *record.ActiveBindingID
	binding, err := env.db.GetBinding(env.ctx, bindingID)
	if err != nil {
		t.Fatal(err)
	}
	maintainer := env.maintainer(10 * time.Minute)

	env.ate.setActorWorker(actorName, "worker-A")
	env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("first suspend count=%d err=%v", count, err)
	}
	got, err := env.db.SuspendWorker(env.ctx, bindingID)
	if err != nil || got.Worker != "worker-A" || got.ActorUID != binding.ActorUID || got.LeaseOwner == "" {
		t.Fatalf("first suspend worker record = %+v, %v", got, err)
	}

	resumed := env.createRequest(t, agent, "resume", "default")
	env.completeRequest(t, resumed.ID)
	if record := env.aggregateRecord(t, agent.Agent.ID, "default"); record.State != "active" {
		t.Fatalf("aggregate after resume = %+v", record)
	}
	env.ate.setActorWorker(actorName, "worker-B")
	env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
		t.Fatalf("second suspend count=%d err=%v", count, err)
	}
	got, err = env.db.SuspendWorker(env.ctx, bindingID)
	if err != nil || got.Worker != "worker-B" || got.ActorUID != binding.ActorUID || got.LeaseOwner == "" {
		t.Fatalf("second suspend worker record = %+v, %v", got, err)
	}
	if got.Worker == "worker-A" {
		t.Fatal("second suspend reused the previous worker")
	}
}

func TestSuspendWorkerFailuresDoNotReuseStaleRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*phase2Env, string)
	}{
		{"read failure", func(env *phase2Env, _ string) { env.ate.setGetActorErr(errors.New("actor read failed")) }},
		{"empty worker", func(env *phase2Env, actorName string) { env.ate.setActorWorker(actorName, "") }},
		{"uid mismatch", func(env *phase2Env, actorName string) { env.ate.setActorUID(actorName, "uid-other") }},
		{"write failure", func(env *phase2Env, actorName string) {
			env.exec(t, `CREATE OR REPLACE FUNCTION vela.reject_suspend_worker() RETURNS trigger AS $$
BEGIN
  IF NEW.suspend_worker = 'worker-fail' THEN
    RAISE EXCEPTION 'injected suspend worker write failure';
  END IF;
  RETURN NEW;
END $$ LANGUAGE plpgsql`)
			env.exec(t, `CREATE TRIGGER reject_suspend_worker BEFORE INSERT OR UPDATE ON vela.binding_rollback_states
FOR EACH ROW EXECUTE FUNCTION vela.reject_suspend_worker()`)
			env.ate.setActorWorker(actorName, "worker-fail")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newPhase2Env(t, 0)
			agent := env.registerDedicated(t, "suspend-worker-failure")
			actorName := env.actorName(agent.Agent.ID, "default")
			seed := env.createRequest(t, agent, "seed", "default")
			env.completeRequest(t, seed.ID)
			record := env.aggregateRecord(t, agent.Agent.ID, "default")
			bindingID := *record.ActiveBindingID
			binding, err := env.db.GetBinding(env.ctx, bindingID)
			if err != nil {
				t.Fatal(err)
			}
			maintainer := env.maintainer(10 * time.Minute)

			env.ate.setActorWorker(actorName, "worker-A")
			env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
			if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 1 {
				t.Fatalf("first suspend count=%d err=%v", count, err)
			}
			got, err := env.db.SuspendWorker(env.ctx, bindingID)
			if err != nil || got.Worker != "worker-A" || got.ActorUID != binding.ActorUID {
				t.Fatalf("first suspend worker record = %+v, %v", got, err)
			}
			resumed := env.createRequest(t, agent, "resume", "default")
			env.completeRequest(t, resumed.ID)
			if record := env.aggregateRecord(t, agent.Agent.ID, "default"); record.State != "active" {
				t.Fatalf("aggregate after resume = %+v", record)
			}
			tc.setup(env, actorName)
			beforeSuspend, _ := env.ate.phase2Counts()
			env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
			if count, err := maintainer.SuspendIdle(env.ctx, 10); err != nil || count != 0 {
				t.Fatalf("failed suspend count=%d err=%v", count, err)
			}
			afterSuspend, _ := env.ate.phase2Counts()
			if afterSuspend != beforeSuspend {
				t.Fatalf("SuspendActor called after worker capture failure: before=%d after=%d", beforeSuspend, afterSuspend)
			}
			if record := env.aggregateRecord(t, agent.Agent.ID, "default"); record.State != "active" || record.LeaseOwner != nil {
				t.Fatalf("aggregate after failed suspend = %+v", record)
			}
			got, err = env.db.SuspendWorker(env.ctx, bindingID)
			if err != nil || got.Worker != "" || got.ActorUID != "" || got.LeaseOwner != "" {
				t.Fatalf("stale worker record retained after failure: %+v, %v", got, err)
			}
		})
	}
}
