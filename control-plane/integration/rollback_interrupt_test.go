//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

// faultRevertAte wraps the local fake Actor with deterministic hooks so tests
// can interrupt recovery at precise points: Revert RPC success vs epoch DB
// write, response loss, and expired-lease takeover.
type faultRevertAte struct {
	*fakeDedicatedAte
	mu          sync.Mutex
	resumeHook  func(call int) error
	revertHook  func(atespace, name string, guard ateapi.RevertGuard) (ateapi.Actor, string, error)
	resumeCalls int
	revertCalls int
	guards      []ateapi.RevertGuard
}

func (a *faultRevertAte) RevertActor(ctx context.Context, atespace, name string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
	a.mu.Lock()
	a.revertCalls++
	hook := a.revertHook
	a.guards = append(a.guards, guard)
	a.mu.Unlock()
	if hook != nil {
		return hook(atespace, name, guard)
	}
	return a.platformRevert(ctx, atespace, name, guard)
}

// platformRevert mirrors the guarded platform revert: revalidate the recovery
// lease, require the Actor to be CRASHED with the bound UID, and leave the
// Actor SUSPENDED on the restored snapshot.
func (a *faultRevertAte) platformRevert(ctx context.Context, atespace, name string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
	if err := guard.CheckLease(ctx); err != nil {
		return ateapi.Actor{}, "", err
	}
	uid, state, ok := a.fakeDedicatedAte.actorState(name)
	if !ok || uid != guard.UID || state != "ACTOR_STATE_CRASHED" {
		return ateapi.Actor{}, "", fmt.Errorf("%w: actor is not crashed with bound uid", ateapi.ErrActorPrecondition)
	}
	a.fakeDedicatedAte.forceActorState(name, "ACTOR_STATE_SUSPENDED")
	return ateapi.Actor{Atespace: atespace, Name: name, UID: guard.UID, State: "ACTOR_STATE_SUSPENDED"}, "snap-1", nil
}

func (a *faultRevertAte) ResumeActor(ctx context.Context, atespace, name string) (ateapi.Actor, bool, error) {
	a.mu.Lock()
	a.resumeCalls++
	call := a.resumeCalls
	hook := a.resumeHook
	a.mu.Unlock()
	if hook != nil {
		if err := hook(call); err != nil {
			return ateapi.Actor{}, false, err
		}
	}
	return a.fakeDedicatedAte.ResumeActor(ctx, atespace, name)
}

func rejectRevert(atespace, name string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
	return ateapi.Actor{}, "", fmt.Errorf("%w: unexpected revert", ateapi.ErrActorPrecondition)
}

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func rollbackEpoch(t *testing.T, env *phase2Env, bindingID uuid.UUID) int64 {
	t.Helper()
	var epoch int64
	mustNoErr(t, env.execQueryRow(t, `SELECT COALESCE((SELECT revert_epoch FROM vela.binding_rollback_states
WHERE binding_id=$1), 0)`, bindingID).Scan(&epoch))
	return epoch
}

func expireAggregateLease(t *testing.T, env *phase2Env, bindingID uuid.UUID) {
	t.Helper()
	env.exec(t, `UPDATE vela.aggregate_bindings
SET lease_expires_at = clock_timestamp() - interval '1 minute'
WHERE active_binding_id = $1`, bindingID)
}

func addStubSubmission(env *phase2Env, agent domain.RegisteredAgent, request domain.Request, submissionID int64) {
	env.actorStub.mu.Lock()
	env.actorStub.submissions[submissionID] = &stubSubmission{
		requestID: request.RequestID, tenantID: request.TenantID, agentID: agent.Agent.ID.String(), status: "done",
	}
	env.actorStub.mu.Unlock()
}

func submitCallCount(env *phase2Env) int {
	env.actorStub.mu.Lock()
	defer env.actorStub.mu.Unlock()
	return env.actorStub.submitCalls
}

func setupRollbackInterrupt(t *testing.T, name string, submissionID int64) (*phase2Env, domain.RegisteredAgent, domain.Request, domain.Binding) {
	t.Helper()
	env := newPhase2Env(t, 0)
	enableRevertProfile(env)
	agent := env.registerDedicated(t, name)
	request, binding := dispatchClaimRequest(t, env, agent, name)
	mustNoErr(t, env.db.MarkAdmitted(env.ctx, request.ID, submissionID))
	return env, agent, request, binding
}

func assertTakeoverCheckedOldReferences(t *testing.T, env *phase2Env, agent domain.RegisteredAgent, request domain.Request, binding domain.Binding) {
	t.Helper()
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	after, err := env.db.GetRequestByID(env.ctx, request.ID)
	mustNoErr(t, err)
	if calls := env.actorStub.queryCallCount(); calls == 0 {
		t.Fatalf("takeover reopened dispatch (state=%s epoch=%d request_status=%s) without GET-checking old references",
			record.State, rollbackEpoch(t, env, binding.ID), after.Status)
	}
	if got := rollbackEpoch(t, env, binding.ID); got != 1 {
		t.Fatalf("revert epoch after takeover = %d, want 1", got)
	}
	if submits := submitCallCount(env); submits != 0 {
		t.Fatalf("takeover sent %d POST /submissions before rollback verification", submits)
	}
}

// TestRevertInterruptionBeforeEpochPersistMissesOldReferences covers the window
// where the guarded Revert RPC applied remotely but the rollback epoch was not
// persisted, across process interruption, response loss, and an expired resume
// lease. On takeover docs/actor-delivery.md §3.4 still requires advancing the
// epoch and GET-checking old references before reopening POST dispatch.
func TestRevertInterruptionBeforeEpochPersistMissesOldReferences(t *testing.T) {
	for _, tc := range []struct {
		name         string
		submissionID int64
		mode         string // crash | response-lost | lease-expired
	}{
		{name: "process-interrupted-suspended", submissionID: 41, mode: "crash"},
		{name: "response-lost-suspended", submissionID: 42, mode: "response-lost"},
		{name: "lease-expired-suspended", submissionID: 43, mode: "lease-expired"},
		{name: "process-interrupted-active", submissionID: 44, mode: "crash-active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, agent, request, binding := setupRollbackInterrupt(t, tc.name, tc.submissionID)
			ctx, db := env.ctx, env.db
			suspended := tc.mode != "crash-active"
			if suspended {
				rows, err := db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", binding.ID)
				mustNoErr(t, err)
				if rows != 1 {
					t.Fatalf("suspend rows = %d", rows)
				}
			}
			mustNoErr(t, db.SetSuspendWorker(ctx, binding.ID, "worker-old"))
			env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

			opCtx, cancelOp := context.WithCancel(ctx)
			defer cancelOp()
			ate := &faultRevertAte{fakeDedicatedAte: env.ate}
			ate.resumeHook = func(call int) error {
				if call == 1 {
					return errors.New("resume crashed")
				}
				return nil
			}
			ate.revertHook = func(atespace, actorName string, guard ateapi.RevertGuard) (ateapi.Actor, string, error) {
				if err := guard.CheckLease(opCtx); err != nil {
					return ateapi.Actor{}, "", err
				}
				// Remote Revert applies; the epoch write never runs.
				ate.fakeDedicatedAte.forceActorState(actorName, "ACTOR_STATE_SUSPENDED")
				switch tc.mode {
				case "response-lost":
					return ateapi.Actor{}, "", errors.New("ateapi: revert response lost")
				case "lease-expired":
					env.exec(t, `UPDATE vela.aggregate_bindings
SET lease_expires_at = clock_timestamp() - interval '1 minute'
WHERE active_binding_id = $1`, binding.ID)
				default:
					cancelOp()
				}
				return ateapi.Actor{Atespace: atespace, Name: actorName, UID: guard.UID, State: "ACTOR_STATE_SUSPENDED"}, "snap-1", nil
			}
			env.provisioner.Ate = ate
			var err error
			if suspended {
				err = env.provisioner.ResumeAggregate(opCtx, "integration", agent.Agent.ID, "default")
			} else {
				err = env.provisioner.RecoverAggregate(opCtx, "integration", agent.Agent.ID, "default")
			}
			if err == nil {
				t.Fatal("expected interrupted recovery to fail before epoch persistence")
			}
			if got := rollbackEpoch(t, env, binding.ID); got != 0 {
				t.Fatalf("epoch after interrupted revert = %d, want 0", got)
			}
			if tc.mode != "lease-expired" {
				expireAggregateLease(t, env, binding.ID)
			}
			ate.revertHook = rejectRevert
			if suspended {
				mustNoErr(t, env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"))
			} else {
				mustNoErr(t, env.provisioner.RecoverAggregate(ctx, "integration", agent.Agent.ID, "default"))
			}
			assertTakeoverCheckedOldReferences(t, env, agent, request, binding)
		})
	}
}

// TestRollbackTakeoverAfterEpochPersistDoesNotAdvanceTwice verifies that a
// takeover after the epoch was persisted reuses the current epoch and checks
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
			mustNoErr(t, db.SetSuspendWorker(ctx, binding.ID, "worker-old"))
			env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

			ate := &faultRevertAte{fakeDedicatedAte: env.ate}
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
	ctx, db := env.ctx, env.db
	addStubSubmission(env, agent, request, submissionID)
	mustNoErr(t, db.SetSuspendWorker(ctx, binding.ID, "worker-old"))
	env.ate.forceActorState(binding.ActorName, "ACTOR_STATE_CRASHED")

	env.actorStub.setQueryStatus(http.StatusInternalServerError)
	ate := &faultRevertAte{fakeDedicatedAte: env.ate}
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
