//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type revertTestAte struct {
	*fakeDedicatedAte
	resumeFail bool
	snapshots  string
	guards     []ateapi.RevertGuard
}

func (a *revertTestAte) ResumeActor(ctx context.Context, space, name string) (ateapi.Actor, bool, error) {
	if a.resumeFail {
		a.resumeFail = false
		return ateapi.Actor{}, false, errors.New("resume crashed")
	}
	return a.fakeDedicatedAte.ResumeActor(ctx, space, name)
}

func (a *revertTestAte) RevertActor(_ context.Context, space, name string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
	a.guards = append(a.guards, guard)
	a.fakeDedicatedAte.forceActorState(name, "ACTOR_STATE_SUSPENDED")
	return ateapi.Actor{Atespace: space, Name: name, UID: guard.UID, State: "ACTOR_STATE_SUSPENDED"}, a.snapshots, nil
}

func enableRevertProfile(env *phase2Env) {
	profile := env.profiles["substrate"]
	profile.SubstrateVersion = "v1.1.0"
	env.profiles["substrate"] = profile
	env.provisioner.Profiles = env.profiles
}

func setSuspendWorkerFixture(t *testing.T, env *phase2Env, bindingID uuid.UUID,
	actorUID, worker, leaseOwner string) {
	t.Helper()
	var uid, workerArg, owner any
	if actorUID != "" {
		uid = actorUID
	}
	if worker != "" {
		workerArg = worker
	}
	if leaseOwner != "" {
		owner = leaseOwner
	}
	env.exec(t, `INSERT INTO vela.binding_rollback_states
(binding_id, suspend_worker, suspend_worker_uid, suspend_lease_owner, suspend_lease_epoch)
VALUES ($1, $2, $3, $4, 0) ON CONFLICT (binding_id) DO UPDATE
SET suspend_worker = EXCLUDED.suspend_worker, suspend_worker_uid = EXCLUDED.suspend_worker_uid,
    suspend_lease_owner = EXCLUDED.suspend_lease_owner, suspend_lease_epoch = EXCLUDED.suspend_lease_epoch,
    updated_at = clock_timestamp()`, bindingID, workerArg, uid, owner)
}

func TestAbnormalSuspendedResumeRevertsAndReconciles(t *testing.T) {
	env := newPhase2EnvWithAudit(t, 0, true)
	enableRevertProfile(env)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "revert-resume")
	request, binding := dispatchClaimRequest(t, env, agent, "revert-resume")
	must(db.MarkAdmitted(ctx, request.ID, 41))
	receiptID := uuid.New()
	env.exec(t, `INSERT INTO vela.request_input_receipts
(id, tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload, state, input_id, accepted_at)
VALUES ($1, $2, $3, $4, 'message', 'message', 'message', '{"text":"hello"}'::jsonb, 'accepted', 'input-1', clock_timestamp())`,
		receiptID, request.TenantID, request.AgentID, request.ID)
	env.actorStub.mu.Lock()
	env.actorStub.submissions[41] = &stubSubmission{
		requestID: request.RequestID, tenantID: request.TenantID, agentID: agent.Agent.ID.String(), status: "done",
	}
	env.actorStub.mu.Unlock()
	rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
	must(err)
	if rows != 1 {
		t.Fatalf("suspend rows = %d", rows)
	}
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")
	ate := &revertTestAte{fakeDedicatedAte: env.ate, resumeFail: true, snapshots: "snap-1"}
	env.provisioner.Ate = ate
	must(env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if len(ate.guards) != 1 || ate.guards[0].UID != binding.ActorUID ||
		ate.guards[0].OriginalWorker != "worker-old" || !ate.guards[0].Supported {
		t.Fatalf("revert guards = %+v", ate.guards)
	}
	if env.actorStub.inputCallCount() != 0 {
		t.Fatal("rollback recovery sent POST /input")
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after recover = %+v", record)
	}
	var epoch int64
	must(env.execQueryRow(t, `SELECT revert_epoch FROM vela.binding_rollback_states WHERE binding_id=$1`, binding.ID).Scan(&epoch))
	if epoch != 1 {
		t.Fatalf("revert epoch = %d, want 1", epoch)
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	must(err)
	var snapshot, workspace bool
	for _, notice := range notices {
		if notice.Reason == domain.RollbackReasonWorkspace {
			workspace = true
		}
		if notice.Reason == domain.RollbackReasonSnapshot && notice.ReceiptID != nil && *notice.ReceiptID == receiptID {
			snapshot = true
		}
	}
	if !snapshot || !workspace {
		t.Fatalf("rollback notices = %+v", notices)
	}
	replay, found, err := db.LookupInputReceipt(ctx, request.TenantID, request.ID, "message", "message")
	must(err)
	if !found || replay.Receipt.State != "accepted" || replay.Receipt.InputID == nil || *replay.Receipt.InputID != "input-1" {
		t.Fatalf("original receipt changed: %+v found=%v", replay.Receipt, found)
	}
}

func TestAbnormalActiveRecoveryReverts(t *testing.T) {
	env := newPhase2Env(t, 0)
	enableRevertProfile(env)
	ctx, db := env.ctx, env.db
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	agent := env.registerDedicated(t, "revert-recover")
	request, binding := dispatchClaimRequest(t, env, agent, "revert-recover")
	must(db.MarkAdmitted(ctx, request.ID, 61))
	env.actorStub.mu.Lock()
	env.actorStub.submissions[61] = &stubSubmission{
		requestID: request.RequestID, tenantID: request.TenantID, agentID: agent.Agent.ID.String(), status: "done",
	}
	env.actorStub.mu.Unlock()
	setSuspendWorkerFixture(t, env, binding.ID, binding.ActorUID, "worker-old", "suspend")
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")
	ate := &revertTestAte{fakeDedicatedAte: env.ate, resumeFail: true, snapshots: "snap-2"}
	env.provisioner.Ate = ate
	must(env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if len(ate.guards) != 1 || ate.guards[0].OriginalWorker != "worker-old" {
		t.Fatalf("revert guards = %+v", ate.guards)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.LeaseOwner != nil {
		t.Fatalf("aggregate after recover = %+v", record)
	}
	var epoch int64
	must(env.execQueryRow(t, `SELECT revert_epoch FROM vela.binding_rollback_states WHERE binding_id=$1`, binding.ID).Scan(&epoch))
	if epoch != 1 {
		t.Fatalf("revert epoch = %d, want 1", epoch)
	}
}

func TestRecoveryAfterLastReferenceCommitStillNotifies(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	agent := env.registerDedicated(t, "recover-notice")
	request, binding := dispatchClaimRequest(t, env, agent, "recover-notice")
	mustTestErr(t, db.MarkAdmitted(ctx, request.ID, 41))
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	mustTestErr(t, err)
	epoch, err := db.BeginRollbackEpoch(ctx, lease, binding.ID)
	mustTestErr(t, err)
	refs, err := db.ListRollbackReferences(ctx, lease, epoch)
	mustTestErr(t, err)
	if len(refs) != 1 || refs[0].Kind != domain.RollbackRefRequest {
		t.Fatalf("captured refs = %+v", refs)
	}
	mustTestErr(t, db.MarkRollbackReference(ctx, lease, refs[0].ID, domain.RollbackOutcomeAlive, "", ""))
	env.exec(t, `UPDATE vela.aggregate_bindings
SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE active_binding_id=$1`, binding.ID)
	if _, pending, err := db.CurrentRollbackEpoch(ctx, binding.ID); err != nil || !pending {
		t.Fatalf("unreconciled epoch pending=%v err=%v", pending, err)
	}
	mustTestErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if current, pending, err := db.CurrentRollbackEpoch(ctx, binding.ID); err != nil || current != epoch || pending {
		t.Fatalf("rollback epoch current=%d pending=%v err=%v", current, pending, err)
	}
	after, err := db.GetRequestByID(ctx, request.ID)
	mustTestErr(t, err)
	if after.Status != "admitted" {
		t.Fatalf("non-pending reference was re-GET or recompensated: %+v", after)
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	mustTestErr(t, err)
	if len(notices) != 1 || notices[0].Reason != domain.RollbackReasonWorkspace {
		t.Fatalf("workspace notices after recovery = %+v", notices)
	}
	mustTestErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	repeat, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	mustTestErr(t, err)
	if len(repeat) != 1 {
		t.Fatalf("repeated recovery duplicated notices: %+v", repeat)
	}
}

func TestRecoveryZeroReferencesNotifiesQueuedAndIsIdempotent(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	agent := env.registerDedicated(t, "recover-zero")
	request, binding := dispatchClaimRequest(t, env, agent, "recover-zero")
	lease, err := db.ClaimRecoverySwitch(ctx, binding, "recovery", time.Minute, nil)
	mustTestErr(t, err)
	epoch, err := db.BeginRollbackEpoch(ctx, lease, binding.ID)
	mustTestErr(t, err)
	refs, err := db.ListRollbackReferences(ctx, lease, epoch)
	mustTestErr(t, err)
	if len(refs) != 0 {
		t.Fatalf("zero-reference epoch captured %+v", refs)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings
SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE active_binding_id=$1`, binding.ID)
	mustTestErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if current, pending, err := db.CurrentRollbackEpoch(ctx, binding.ID); err != nil || current != epoch || pending {
		t.Fatalf("rollback epoch current=%d pending=%v err=%v", current, pending, err)
	}
	notices, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	mustTestErr(t, err)
	if len(notices) != 1 || notices[0].Reason != domain.RollbackReasonWorkspace {
		t.Fatalf("queued request notices = %+v", notices)
	}
	mustTestErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
	repeat, err := db.ListRollbackNotices(ctx, request.TenantID, request.ID)
	mustTestErr(t, err)
	if len(repeat) != 1 {
		t.Fatalf("repeated recovery duplicated queued notices: %+v", repeat)
	}
}

func TestGuardedRevertRequiresVerifiedWorkerRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record func(string) (string, string, string)
	}{
		{"uid mismatch", func(string) (string, string, string) { return "other-uid", "worker-old", "suspend" }},
		{"missing worker", func(uid string) (string, string, string) { return uid, "", "suspend" }},
		{"missing lease", func(uid string) (string, string, string) { return uid, "worker-old", "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newPhase2Env(t, 0)
			enableRevertProfile(env)
			ctx := env.ctx
			agent := env.registerDedicated(t, "revert-record")
			request, binding := dispatchClaimRequest(t, env, agent, "revert-record")
			mustTestErr(t, env.db.MarkAdmitted(ctx, request.ID, 61))
			env.actorStub.mu.Lock()
			env.actorStub.submissions[61] = &stubSubmission{
				requestID: request.RequestID, tenantID: request.TenantID, agentID: agent.Agent.ID.String(), status: "done",
			}
			env.actorStub.mu.Unlock()
			uid, worker, owner := tc.record(binding.ActorUID)
			setSuspendWorkerFixture(t, env, binding.ID, uid, worker, owner)
			env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")
			ate := &revertTestAte{fakeDedicatedAte: env.ate, resumeFail: true, snapshots: "snap-1"}
			env.provisioner.Ate = ate
			if err := env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"); err == nil {
				t.Fatal("recovery succeeded without a verified worker record")
			}
			if len(ate.guards) != 0 {
				t.Fatalf("guarded revert called with unverified record: %+v", ate.guards)
			}
			var epoch int64
			mustTestErr(t, env.execQueryRow(t, `SELECT COALESCE((SELECT revert_epoch FROM vela.binding_rollback_states
WHERE binding_id=$1), 0)`, binding.ID).Scan(&epoch))
			if epoch != 0 {
				t.Fatalf("revert epoch advanced without a verified worker: %d", epoch)
			}
		})
	}
}

func TestGuardedRevertUsesLatestSuspendedWorker(t *testing.T) {
	env := newPhase2Env(t, 0)
	enableRevertProfile(env)
	ctx := env.ctx
	agent := env.registerDedicated(t, "revert-consecutive")
	seed := env.createRequest(t, agent, "seed", "default")
	env.completeRequest(t, seed.ID)
	actorName := env.actorName(agent.Agent.ID, "default")
	maintainer := env.maintainer(10 * time.Minute)

	env.ate.setActorWorker(actorName, "worker-A")
	env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(ctx, 10); err != nil || count != 1 {
		t.Fatalf("first suspend count=%d err=%v", count, err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	binding, err := env.db.GetBinding(ctx, *record.ActiveBindingID)
	if err != nil {
		t.Fatal(err)
	}
	resumed := env.createRequest(t, agent, "resume", "default")
	env.completeRequest(t, resumed.ID)
	if record := env.aggregateRecord(t, agent.Agent.ID, "default"); record.State != "active" {
		t.Fatalf("aggregate after resume = %+v", record)
	}
	env.ate.setActorWorker(actorName, "worker-B")
	env.ageAggregate(t, agent.Agent.ID, "default", 20*time.Minute)
	if count, err := maintainer.SuspendIdle(ctx, 10); err != nil || count != 1 {
		t.Fatalf("second suspend count=%d err=%v", count, err)
	}
	got, err := env.db.SuspendWorker(ctx, binding.ID)
	if err != nil || got.Worker != "worker-B" || got.ActorUID != binding.ActorUID || got.LeaseOwner == "" {
		t.Fatalf("second suspend worker record = %+v, %v", got, err)
	}
	env.ate.forceActorState(actorName, "ACTOR_STATE_CRASHED")
	ate := &revertTestAte{fakeDedicatedAte: env.ate, resumeFail: true, snapshots: "snap-B"}
	env.provisioner.Ate = ate
	mustTestErr(t, env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"))
	if len(ate.guards) != 1 || ate.guards[0].OriginalWorker != "worker-B" ||
		ate.guards[0].UID != binding.ActorUID || !ate.guards[0].Supported {
		t.Fatalf("revert guards = %+v", ate.guards)
	}
}
