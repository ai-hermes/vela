//go:build integration

package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

// TestRecoveryExitsRejectPendingOrUnreconciledRollback verifies that all three
// recovery exit paths refuse to release the fence/lease while a Revert is still
// pending or its epoch has not been reconciled, atomically with the exit write.
func TestRecoveryExitsRejectPendingOrUnreconciledRollback(t *testing.T) {
	t.Run("finish recovery switch", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		ctx, db := env.ctx, env.db
		agent := env.registerDedicated(t, "exit-recovery")
		_, binding := dispatchClaimRequest(t, env, agent, "exit-recovery")
		lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
		mustNoErr(t, err)
		if _, err := db.BeginRollbackEpoch(ctx, lease, binding.ID); err != nil {
			t.Fatal(err)
		}
		if err := db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("finish with unreconciled epoch = %v, want aggregate state changed", err)
		}
		record := env.aggregateRecord(t, agent.Agent.ID, "default")
		if record.State != "config_switching" || record.LeaseOwner == nil {
			t.Fatalf("aggregate after rejected finish = %+v, want fenced config_switching", record)
		}
		if _, err := db.CompleteRollbackReconciliation(ctx, lease, 1); err != nil {
			t.Fatal(err)
		}
		mustNoErr(t, db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))

		// A pending marker blocks the exit even before any epoch exists.
		lease, err = db.ClaimRecoverySwitch(ctx, binding, "recovery-2", time.Minute, nil)
		mustNoErr(t, err)
		mustNoErr(t, db.SetRevertPending(ctx, lease, binding.ID, true))
		if err := db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("finish with revert pending = %v, want aggregate state changed", err)
		}
		mustNoErr(t, db.SetRevertPending(ctx, lease, binding.ID, false))
		mustNoErr(t, db.FinishRecoverySwitch(ctx, lease, store.DispatchClaim{}))
	})

	t.Run("finish suspended recovery", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		ctx, db := env.ctx, env.db
		agent := env.registerDedicated(t, "exit-suspended")
		_, binding := dispatchClaimRequest(t, env, agent, "exit-suspended")
		env.exec(t, `UPDATE vela.aggregate_bindings
SET state = 'suspended', lease_owner = 'recovery', lease_expires_at = clock_timestamp() + interval '1 minute'
WHERE active_binding_id = $1`, binding.ID)
		lease, err := db.ClaimSuspendedRecovery(ctx, binding, "recovery", time.Minute)
		mustNoErr(t, err)
		mustNoErr(t, db.SetRevertPending(ctx, lease, binding.ID, true))
		if err := db.FinishSuspendedRecovery(ctx, lease); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("finish suspended recovery with revert pending = %v, want aggregate state changed", err)
		}
		record := env.aggregateRecord(t, agent.Agent.ID, "default")
		if record.State != "config_switching" || record.LeaseOwner == nil {
			t.Fatalf("aggregate after rejected suspended finish = %+v, want fenced config_switching", record)
		}
		mustNoErr(t, db.SetRevertPending(ctx, lease, binding.ID, false))
		if _, err := db.BeginRollbackEpoch(ctx, lease, binding.ID); err != nil {
			t.Fatal(err)
		}
		if err := db.FinishSuspendedRecovery(ctx, lease); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("finish suspended recovery with unreconciled epoch = %v, want aggregate state changed", err)
		}
		if _, err := db.CompleteRollbackReconciliation(ctx, lease, 1); err != nil {
			t.Fatal(err)
		}
		mustNoErr(t, db.FinishSuspendedRecovery(ctx, lease))
	})

	t.Run("commit aggregate resume", func(t *testing.T) {
		env := newPhase2Env(t, 0)
		ctx, db := env.ctx, env.db
		agent := env.registerDedicated(t, "exit-resume")
		_, binding := dispatchClaimRequest(t, env, agent, "exit-resume")
		env.exec(t, `UPDATE vela.aggregate_bindings
SET state = 'suspended', lease_owner = 'resumer', lease_expires_at = clock_timestamp() + interval '1 minute'
WHERE active_binding_id = $1`, binding.ID)
		env.exec(t, `INSERT INTO vela.binding_rollback_states (binding_id, revert_pending)
VALUES ($1, true)`, binding.ID)
		if err := db.CommitAggregateResume(ctx, "integration", agent.Agent.ID, "default", "resumer", binding.ID, 0); err == nil {
			t.Fatal("commit aggregate resume accepted a pending revert")
		}
		record := env.aggregateRecord(t, agent.Agent.ID, "default")
		if record.State != "suspended" || record.LeaseOwner == nil {
			t.Fatalf("aggregate after rejected resume commit = %+v, want suspended with lease", record)
		}
		// An unreconciled epoch also blocks the exit.
		env.exec(t, `UPDATE vela.binding_rollback_states
SET revert_pending = false, revert_epoch = 1 WHERE binding_id = $1`, binding.ID)
		if err := db.CommitAggregateResume(ctx, "integration", agent.Agent.ID, "default", "resumer", binding.ID, 0); err == nil {
			t.Fatal("commit aggregate resume accepted an unreconciled rollback epoch")
		}
		// Reconciling the epoch (zero references) allows the normal exit.
		env.exec(t, `UPDATE vela.binding_rollback_states
SET reconciled_epoch = 1 WHERE binding_id = $1`, binding.ID)
		mustNoErr(t, db.CommitAggregateResume(ctx, "integration", agent.Agent.ID, "default", "resumer", binding.ID, 0))
		record = env.aggregateRecord(t, agent.Agent.ID, "default")
		if record.State != "active" || record.LeaseOwner != nil {
			t.Fatalf("aggregate after reconciled resume commit = %+v, want active without lease", record)
		}
	})
}
