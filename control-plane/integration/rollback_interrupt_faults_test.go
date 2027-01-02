//go:build integration

package integration

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
)

// TestRevertUnknownOutcomeKeepsMarkerAndFence covers a Revert RPC whose result
// is unknown (successful RPC with an unverifiable response, or a timeout). The
// pending marker and recovery fence must survive so a takeover reconciles
// instead of reopening dispatch, and the takeover resumes the suspended Actor
// before GET-checking the old references.
func TestRevertUnknownOutcomeKeepsMarkerAndFence(t *testing.T) {
	for _, tc := range []struct {
		name         string
		submissionID int64
		mode         string // response-invalid | timeout
	}{
		{name: "response-invalid", submissionID: 81, mode: "response-invalid"},
		{name: "timeout", submissionID: 82, mode: "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, agent, request, binding := setupRollbackInterrupt(t, "unknown-"+tc.name, tc.submissionID)
			ctx, db := env.ctx, env.db
			addStubSubmission(env, agent, request, tc.submissionID)
			rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
			mustNoErr(t, err)
			if rows != 1 {
				t.Fatalf("suspend rows = %d", rows)
			}
			setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
			env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

			ate := newFaultRevertAte(env)
			ate.resumeHook = func(call int) error {
				if call == 1 {
					return errors.New("resume crashed")
				}
				return nil
			}
			ate.revertHook = func(atespace, actorName string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
				if err := guard.CheckLease(ctx); err != nil {
					return ateapi.Actor{}, "", err
				}
				ate.fakeDedicatedAte.forceActorState(actorName, "ACTOR_STATE_SUSPENDED")
				if tc.mode == "response-invalid" {
					return ateapi.Actor{Atespace: atespace, Name: actorName, UID: guard.UID, State: "ACTOR_STATE_SUSPENDED"},
						"", fmt.Errorf("%w: restored snapshot uuid/generation mismatch", ateapi.ErrRevertResultUnknown)
				}
				return ateapi.Actor{}, "", fmt.Errorf("%w: revert deadline exceeded", ateapi.ErrUnavailable)
			}
			env.provisioner.Ate = ate
			if err := env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
				t.Fatal("expected unknown revert outcome to abort the resume")
			}
			if got := rollbackEpoch(t, env, binding.ID); got != 0 {
				t.Fatalf("epoch after unknown revert = %d, want 0", got)
			}
			if !revertPendingFlag(t, env, binding.ID) {
				t.Fatal("revert pending marker after unknown revert = false, want true")
			}
			record := env.aggregateRecord(t, agent.Agent.ID, "default")
			if record.State != "config_switching" || record.LeaseOwner == nil {
				t.Fatalf("aggregate after unknown revert = %+v, want fenced config_switching", record)
			}
			if submits := submitCallCount(env); submits != 0 {
				t.Fatalf("sent %d POST /submissions after unknown revert", submits)
			}

			expireAggregateLease(t, env, binding.ID)
			ate.revertHook = rejectRevert
			mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
			assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
			if revertPendingFlag(t, env, binding.ID) {
				t.Fatal("revert pending marker after takeover = true, want cleared")
			}
			record = env.aggregateRecord(t, agent.Agent.ID, "default")
			if record.State != "active" || record.LeaseOwner != nil {
				t.Fatalf("aggregate after takeover = %+v, want active without lease", record)
			}
		})
	}
}

// TestRetryGuardRejectionKeepsUnknownRevertMarker verifies that a guard
// rejection on retry cannot erase an earlier unknown Revert result held under
// the same marker.
func TestRetryGuardRejectionKeepsUnknownRevertMarker(t *testing.T) {
	const submissionID = 83
	env, agent, request, binding := setupRollbackInterrupt(t, "retry-reject", submissionID)
	ctx := env.ctx
	addStubSubmission(env, agent, request, submissionID)
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")
	env.exec(t, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = true, updated_at = clock_timestamp()`, binding.ID)

	ate := newFaultRevertAte(env)
	ate.revertHook = rejectRevert
	env.provisioner.Ate = ate
	if err := env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
		t.Fatal("expected retry guard rejection to fail while prior result is unknown")
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 0 {
		t.Fatalf("epoch after rejected retry = %d, want 0", got)
	}
	if !revertPendingFlag(t, env, binding.ID) {
		t.Fatal("rejected retry erased the previous unknown revert marker")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "config_switching" || record.LeaseOwner == nil {
		t.Fatalf("aggregate after rejected retry = %+v, want fenced config_switching", record)
	}
	if submits := submitCallCount(env); submits != 0 {
		t.Fatalf("sent %d POST /submissions after rejected retry", submits)
	}

	expireAggregateLease(t, env, binding.ID)
	ate.revertHook = nil
	mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
	if revertPendingFlag(t, env, binding.ID) {
		t.Fatal("revert pending marker after retry success = true, want cleared")
	}
}

// TestConfirmedRevertRejectionClearsFreshMarker verifies that a Revert guard
// that definitely did not execute clears a fresh marker (no prior unknown
// attempt) and hands control back to normal failure recovery.
func TestConfirmedRevertRejectionClearsFreshMarker(t *testing.T) {
	const submissionID = 84
	env, agent, _, binding := setupRollbackInterrupt(t, "confirmed-reject", submissionID)
	ctx, db := env.ctx, env.db
	rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
	mustNoErr(t, err)
	if rows != 1 {
		t.Fatalf("suspend rows = %d", rows)
	}
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

	ate := newFaultRevertAte(env)
	ate.resumeHook = func(call int) error {
		if call == 1 {
			return errors.New("resume crashed")
		}
		return nil
	}
	ate.revertHook = rejectRevert
	env.provisioner.Ate = ate
	if err := env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
		t.Fatal("expected confirmed revert rejection to fail the abnormal resume")
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 0 {
		t.Fatalf("epoch after confirmed revert rejection = %d, want 0", got)
	}
	if revertPendingFlag(t, env, binding.ID) {
		t.Fatal("confirmed not-executed revert left the pending marker set")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State == "active" {
		t.Fatalf("aggregate reopened dispatch after confirmed revert rejection: %+v", record)
	}
	if submits := submitCallCount(env); submits != 0 {
		t.Fatalf("sent %d POST /submissions after confirmed revert rejection", submits)
	}

	expireAggregateLease(t, env, binding.ID)
	ate.revertHook = rejectRevert
	mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	record = env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after normal recovery = %+v, want active without lease", record)
	}
}

// TestPendingRevertUnexpectedActorStateKeepsFence covers a takeover finding a
// pending Revert where the Actor is neither SUSPENDED nor CRASHED: the fence and
// marker stay intact and no POST is sent.
func TestPendingRevertUnexpectedActorStateKeepsFence(t *testing.T) {
	const submissionID = 85
	env, agent, _, binding := setupRollbackInterrupt(t, "pending-unexpected", submissionID)
	ctx := env.ctx
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_RUNNING")
	env.exec(t, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true) ON CONFLICT (binding_id) DO UPDATE
SET revert_pending = true, updated_at = clock_timestamp()`, binding.ID)

	env.provisioner.Ate = newFaultRevertAte(env)
	if err := env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
		t.Fatal("expected unexpected pending-revert actor state to abort recovery")
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 0 {
		t.Fatalf("epoch after unexpected actor state = %d, want 0", got)
	}
	if !revertPendingFlag(t, env, binding.ID) {
		t.Fatal("unexpected actor state cleared the revert pending marker")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "config_switching" || record.LeaseOwner == nil {
		t.Fatalf("aggregate after unexpected actor state = %+v, want fenced config_switching", record)
	}
	if submits := submitCallCount(env); submits != 0 {
		t.Fatalf("sent %d POST /submissions with pending revert", submits)
	}
}
