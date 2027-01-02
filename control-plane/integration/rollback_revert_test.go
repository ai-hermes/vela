//go:build integration

package integration

import (
	"context"
	"errors"
	"testing"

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
	must(db.SetSuspendWorker(ctx, binding.ID, "worker-old"))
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
	must(db.SetSuspendWorker(ctx, binding.ID, "worker-old"))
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
