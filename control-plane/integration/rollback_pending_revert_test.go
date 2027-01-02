//go:build integration

package integration

import (
	"errors"
	"net/http"
	"testing"
)

// TestRollbackTakeoverAfterEpochPersistDoesNotAdvanceTwice verifies that a
// takeover after the rollback epoch was persisted reuses that epoch and checks
// its pending references instead of reverting and advancing again.
func TestRollbackTakeoverAfterEpochPersistDoesNotAdvanceTwice(t *testing.T) {
	for _, tc := range []struct {
		name         string
		suspended    bool
		submissionID int64
	}{
		{name: "active", suspended: false, submissionID: 61},
		{name: "suspended", suspended: true, submissionID: 62},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, agent, request, binding := setupRollbackInterrupt(t, "takeover-"+tc.name, tc.submissionID)
			ctx, db := env.ctx, env.db
			addStubSubmission(env, agent, request, tc.submissionID)
			if tc.suspended {
				rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
				mustNoErr(t, err)
				if rows != 1 {
					t.Fatalf("suspend rows = %d", rows)
				}
			}
			setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
			env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

			ate := newFaultRevertAte(env)
			ate.resumeHook = func(call int) error {
				switch call {
				case 1:
					return errors.New("resume crashed")
				case 2:
					return errors.New("post-revert resume interrupted")
				default:
					return nil
				}
			}
			env.provisioner.Ate = ate
			var err error
			if tc.suspended {
				err = env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default")
			} else {
				err = env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default")
			}
			if err == nil {
				t.Fatal("expected post-epoch interruption to fail")
			}
			if got := rollbackEpoch(t, env, binding.ID); got != 1 {
				t.Fatalf("epoch before takeover = %d, want 1", got)
			}
			if revertPendingFlag(t, env, binding.ID) {
				t.Fatal("revert pending marker after epoch persist = true, want cleared")
			}

			expireAggregateLease(t, env, binding.ID)
			ate.revertHook = rejectRevert
			mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))

			assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
			record := env.aggregateRecord(t, agent.Agent.ID, "default")
			if record.State != "active" || record.LeaseOwner != nil {
				t.Fatalf("aggregate after takeover = %+v, want active without lease", record)
			}
		})
	}
}

// TestRollbackRecoveryKeepsFenceUntilOldReferencesChecked verifies that a
// rollback GET transport error keeps the recovery fence (no dispatch, no POST)
// and only reopens dispatch after the old references are GET-checked.
func TestRollbackRecoveryKeepsFenceUntilOldReferencesChecked(t *testing.T) {
	const submissionID = 64
	env, agent, request, binding := setupRollbackInterrupt(t, "get-fence", submissionID)
	ctx := env.ctx
	addStubSubmission(env, agent, request, submissionID)
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

	env.actorStub.setQueryStatus(http.StatusInternalServerError)
	ate := newFaultRevertAte(env)
	ate.resumeHook = func(call int) error {
		if call == 1 {
			return errors.New("resume crashed")
		}
		return nil
	}
	env.provisioner.Ate = ate
	if err := env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
		t.Fatal("expected rollback GET failure to abort recovery")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "config_switching" || record.LeaseOwner == nil {
		t.Fatalf("aggregate after failed rollback GET = %+v, want fenced config_switching", record)
	}
	if submits := submitCallCount(env); submits != 0 {
		t.Fatalf("sent %d POST /submissions while old references were unverified", submits)
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 1 {
		t.Fatalf("epoch after failed rollback GET = %d, want 1", got)
	}

	env.actorStub.setQueryStatus(0)
	expireAggregateLease(t, env, binding.ID)
	mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if calls := env.actorStub.queryCallCount(); calls < 2 {
		t.Fatalf("rollback GET calls = %d, want at least 2 (failed then verified)", calls)
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 1 {
		t.Fatalf("recovered epoch = %d, want 1", got)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after verified recovery = %+v, want active without lease", record)
	}
}

// TestSuspendedResumeCompletesPendingRevertBeforeDispatch covers the suspended
// takeover checking the pending-revert marker before ResumeActor: the Revert
// already applied (Actor SUSPENDED) but the epoch was never persisted, so the
// resume converts the lease into a recovery fence, advances the epoch,
// GET-checks the old references and only then reopens dispatch.
func TestSuspendedResumeCompletesPendingRevertBeforeDispatch(t *testing.T) {
	const submissionID = 71
	env, agent, request, binding := setupRollbackInterrupt(t, "pending-suspended", submissionID)
	ctx, db := env.ctx, env.db
	rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
	mustNoErr(t, err)
	if rows != 1 {
		t.Fatalf("suspend rows = %d", rows)
	}
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_SUSPENDED")
	env.actorStub.setActorSuspended(true)
	// Simulate a Revert that applied remotely but whose epoch write was
	// interrupted before it committed.
	env.exec(t, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = true, updated_at = clock_timestamp()`, binding.ID)

	ate := newFaultRevertAte(env)
	ate.revertHook = rejectRevert
	env.provisioner.Ate = ate
	mustNoErr(t, env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"))
	assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
	if revertPendingFlag(t, env, binding.ID) {
		t.Fatal("revert pending marker after pending resume = true, want cleared")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after pending revert = %+v, want active without lease", record)
	}
}

// TestRecoveryRetriesPendingGuardedRevertWhenActorStillCrashed covers the
// recovery takeover finding the pending-revert marker with the Actor still
// CRASHED (the RPC never applied): it retries the guarded Revert, advances the
// epoch, GET-checks the old references and only then reopens dispatch.
func TestRecoveryRetriesPendingGuardedRevertWhenActorStillCrashed(t *testing.T) {
	const submissionID = 72
	env, agent, request, binding := setupRollbackInterrupt(t, "pending-crashed", submissionID)
	ctx := env.ctx
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")
	// Simulate a crash between the pending-revert marker write and the Revert
	// RPC: the Actor never reverted and the next recovery must retry it.
	env.exec(t, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = true, updated_at = clock_timestamp()`, binding.ID)

	env.provisioner.Ate = newFaultRevertAte(env)
	mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
	if revertPendingFlag(t, env, binding.ID) {
		t.Fatal("revert pending marker after retry = true, want cleared")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after pending revert retry = %+v, want active without lease", record)
	}
}
