//go:build integration

package integration

import (
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestDispatchClaimChecksPinnedConfigBeforeWake(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	const fork = "v1.2.0-imgvol.1"
	agent := env.registerDedicated(t, "dispatch-config-gate")
	rev, err := env.db.CreateConfigRevision(ctx, "integration", agent.Agent.ID, "r1", []byte(`{}`), "test", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, rev.RevisionID, "test", nil); err != nil {
		t.Fatal(err)
	}
	request, binding := dispatchClaimRequest(t, env, agent, "pinned")
	env.exec(t, "UPDATE vela.aggregate_bindings SET state = 'suspended', suspended_at = clock_timestamp() WHERE active_binding_id = $1", binding.ID)
	ready := env.actorStub.readyCallCount()
	_, _, resumesBefore := env.ate.counts()
	for _, tc := range []struct {
		name, mode, observedVersion, deployedVersion string
		block                                        bool
	}{
		{name: "missing", deployedVersion: fork},
		{name: "false", mode: "false", observedVersion: fork, deployedVersion: fork},
		{name: "echo", mode: "echo", observedVersion: fork, deployedVersion: fork},
		{name: "version drift", mode: "verify", observedVersion: fork, deployedVersion: "v1.1.0"},
		{name: "unsupported version", mode: "verify", observedVersion: "v1.1.0", deployedVersion: "v1.1.0"},
		{name: "verify missing mount", mode: "verify", observedVersion: fork, deployedVersion: fork, block: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode != "" {
				gate := domain.BindingConfigGate{Mode: tc.mode, SubstrateVersion: tc.observedVersion, MeasuredAt: time.Now()}
				if err := env.db.ObserveBindingConfigGate(ctx, binding, gate); err != nil {
					t.Fatal(err)
				}
			}
			claim, err := env.db.ClaimDispatch(ctx, request, binding, tc.deployedVersion, time.Minute)
			if tc.block {
				if !errors.Is(err, store.ErrDispatchConfigNotMounted) {
					t.Fatalf("claim without mount: %v", err)
				}
				return
			}
			if err != nil || claim.Config == nil || claim.Config.Digest != rev.Digest {
				t.Fatalf("claim = %+v, %v, want pinned digest %q", claim, err, rev.Digest)
			}
			if ok, err := env.db.ReleaseDispatchClaim(ctx, claim); err != nil || !ok {
				t.Fatalf("release = %t, %v", ok, err)
			}
		})
	}
	env.exec(t, `INSERT INTO vela.actor_config_assignments (binding_id, actor_uid, mounted_digests)
VALUES ($1, $2, ARRAY[$3::text])`, binding.ID, binding.ActorUID, rev.Digest)
	claim, err := env.db.ClaimDispatch(ctx, request, binding, fork, time.Minute)
	if err != nil || claim.Config == nil || claim.Config.Digest != rev.Digest || claim.Owner == uuid.Nil {
		t.Fatalf("claim with mount = %+v, %v", claim, err)
	}
	if _, _, resumes := env.ate.counts(); resumes != resumesBefore || env.actorStub.readyCallCount() != ready {
		t.Fatalf("claim woke the suspended Actor: %d resumes before, %d after", resumesBefore, resumes)
	}
}

func TestDispatchClaimSerializesWithConfigFence(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "dispatch-claim-race")
	first, binding := dispatchClaimRequest(t, env, agent, "claim-first")
	second, _ := dispatchClaimRequest(t, env, agent, "fence-first")

	claim, err := env.db.ClaimDispatch(ctx, first, binding, "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.db.ClaimDispatch(ctx, first, binding, "", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("competing dispatch claim: %v", err)
	}
	releaseFence := switchAggregate(t, env, first)
	if _, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("claim after fence: %v", err)
	}
	for _, wrong := range []store.DispatchClaim{
		{RequestID: first.ID, BindingID: binding.ID, Owner: uuid.New(), Epoch: claim.Epoch},
		{RequestID: first.ID, BindingID: binding.ID, Owner: claim.Owner, Epoch: claim.Epoch + 1},
	} {
		if ok, err := env.db.ReleaseDispatchClaim(ctx, wrong); err != nil || ok {
			t.Fatalf("foreign owner or epoch released claim: %t, %v", ok, err)
		}
	}
	if ok, err := env.db.ReleaseDispatchClaim(ctx, claim); err != nil || !ok {
		t.Fatalf("pre-fence claim release: %t, %v", ok, err)
	}
	releaseFence()
	next, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute)
	if err != nil || next.Epoch != claim.Epoch+1 {
		t.Fatalf("claim after switch = %+v, %v", next, err)
	}

	env.exec(t, `UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1`, next.RequestID)
	if ok, err := env.db.ReleaseDispatchClaim(ctx, next); err != nil || ok {
		t.Fatalf("expired owner released claim: %t, %v", ok, err)
	}
	if _, err := env.db.ClaimDispatch(ctx, second, binding, "", time.Minute); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expired claim became available for normal dispatch: %v", err)
	}
}

func dispatchClaimRequest(t *testing.T, env *phase2Env, agent domain.RegisteredAgent, key string) (domain.Request, domain.Binding) {
	t.Helper()
	created := env.createRequest(t, agent, key, "default")
	request, err := env.db.GetRequestByID(env.ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := env.db.GetBinding(env.ctx, request.BindingID)
	if err != nil {
		t.Fatal(err)
	}
	return request, binding
}
