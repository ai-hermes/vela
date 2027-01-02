//go:build integration

package integration

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func TestConfigSwitchPublishesMountedSetWithFenceRelease(t *testing.T) {
	for _, origin := range []string{"active", "suspended"} {
		t.Run(origin, func(t *testing.T) { testConfigSwitch(t, origin) })
	}
}

func testConfigSwitch(t *testing.T, origin string) {
	ctx, state, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const tenant, name, uid = "integration", "first-config-switch", "first-switch-uid"
	agentID, err := state.DefaultAgent(ctx, tenant)
	check(err)
	rev, err := state.CreateConfigRevision(ctx, tenant, agentID, "first-mount", []byte("{}"), "test", false)
	check(err)
	_, err = state.ActivateConfigRevision(ctx, tenant, agentID, rev.RevisionID, "test", nil)
	check(err)
	insertDedicatedBinding(t, ctx, conn, agentID, name, uid, origin)
	aggregate, err := state.GetAggregateBinding(ctx, tenant, agentID, "mem-"+name)
	check(err)
	binding, err := state.GetBinding(ctx, *aggregate.ActiveBindingID)
	check(err)
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}
	check(state.ObserveBindingConfigGate(ctx, binding, gate))
	key := store.AssignmentKey{BindingID: binding.ID, ActorUID: uid}
	_, err = state.EnsureActorConfigAssignment(ctx, key)
	check(err)
	assignment, err := state.ClaimActorConfigAssignment(ctx, key, "switch-owner", time.Minute)
	check(err)
	plan := store.AssignmentLease{AssignmentKey: key, Owner: "switch-owner", Epoch: assignment.FenceEpoch}
	desired := []string{rev.Digest}
	check(state.SaveConfigPlan(ctx, plan, rev.Digest, desired, store.AssignmentPending, "", gate.SubstrateVersion, 0))
	assertState := func(wantAggregate string, wantAssignment store.AssignmentStatus, mounted []string) {
		t.Helper()
		aggregate, err := state.GetAggregateBinding(ctx, tenant, agentID, binding.AggregateID)
		check(err)
		assignment, err := state.EnsureActorConfigAssignment(ctx, key)
		check(err)
		if aggregate.State != wantAggregate || assignment.Status != wantAssignment || !slices.Equal(assignment.MountedDigests, mounted) {
			t.Fatalf("aggregate=%s assignment=%s mounted=%v, want %s/%s/%v",
				aggregate.State, assignment.Status, assignment.MountedDigests, wantAggregate, wantAssignment, mounted)
		}
	}
	composite := "sha256:" + strings.Repeat("a", 64)
	proof := store.VerifiedConfigMount{ActorUID: uid, HarnessID: binding.HarnessID, Digests: desired,
		ImageReference: "registry.example/vela/config-bundles@" + composite, TemplateName: "vela-config-next",
		BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 7}
	if origin == "suspended" {
		if _, err := state.ClaimConfigSwitch(ctx, binding, plan, 0, time.Minute, proof); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("idle suspended binding was eligible: %v", err)
		}
		assertState(origin, store.AssignmentPending, nil)
	}
	request, created, err := state.CreateRequestWithBinding(ctx, tenant, agentID, binding.ID, "wake-first-switch", binding.AggregateID, "hello")
	check(err)
	if !created || request.Status != "queued" {
		t.Fatalf("wake demand was not queued: created=%v status=%s", created, request.Status)
	}
	stalePlan := plan
	stalePlan.Epoch--
	if _, err := state.ClaimConfigSwitch(ctx, binding, stalePlan, 0, time.Minute, proof); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("stale plan was eligible: %v", err)
	}
	assertState(origin, store.AssignmentPending, nil)
	lease, err := state.ClaimConfigSwitch(ctx, binding, plan, 0, time.Minute, proof)
	check(err)
	if lease.Epoch != 1 {
		t.Fatalf("successful claim fence epoch = %d, want 1", lease.Epoch)
	}
	assertState("config_switching", store.AssignmentApplying, nil)

	wantTakeovers := 0
	takeover := func(wantPhase string) {
		t.Helper()
		old := lease
		_, err := conn.Exec(ctx, "UPDATE vela.aggregate_bindings SET lease_expires_at = clock_timestamp() WHERE active_binding_id = $1", binding.ID)
		check(err)
		expiredIDs, err := state.ExpiredConfigSwitches(ctx, 4)
		check(err)
		if len(expiredIDs) != 1 || expiredIDs[0] != binding.ID {
			t.Fatalf("expired switches = %v", expiredIDs)
		}
		var takeovers int
		lease, takeovers, err = state.TakeOverConfigSwitch(ctx, binding, "recovery-"+wantPhase, time.Minute)
		check(err)
		wantTakeovers++
		if takeovers != wantTakeovers {
			t.Fatalf("takeovers = %d, want %d", takeovers, wantTakeovers)
		}
		phase, err := state.ConfigSwitchPhase(ctx, lease, true)
		check(err)
		if phase != wantPhase || lease.Epoch != old.Epoch+1 {
			t.Fatalf("takeover got phase=%s epoch=%d, want %s/%d", phase, lease.Epoch, wantPhase, old.Epoch+1)
		}
		if err := state.FinishConfigSwitch(ctx, old, proof); !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("superseded owner could finish: %v", err)
		}
	}
	if origin == "active" {
		phase, err := state.ConfigSwitchPhase(ctx, lease, false)
		check(err)
		if phase != "claimed" {
			t.Fatalf("initial phase = %s, want claimed", phase)
		}
		drain, err := state.ClaimConfigDrain(ctx, request, time.Minute)
		check(err)
		check(state.SetConfigDrainPhase(ctx, lease, "preparing"))
		if err := state.CheckConfigDrainClosed(ctx, lease); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
			t.Fatalf("drain closed with an outstanding reader: %v", err)
		}
		state.ReleaseConfigDrain(ctx, drain)
		takeover("preparing")
		check(state.CheckConfigDrainClosed(ctx, lease))
		check(state.SetConfigDrainPhase(ctx, lease, "prepared"))
		takeover("prepared")
	} else {
		takeover("suspended")
	}
	if err := state.FinishConfigSwitch(ctx, lease, proof); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("finish before the swap was recorded: %v", err)
	}
	expired := lease
	expired.Epoch--
	if err := state.SetConfigSwitchVolumePhase(ctx, expired, "updating"); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("record the swap with a superseded fence epoch: %v", err)
	}
	check(state.SetConfigSwitchVolumePhase(ctx, lease, "updating"))
	for _, template := range []string{"", proof.TemplateName} {
		err := state.ExitConfigSwitch(ctx, lease, store.ConfigSwitchExit{Phase: "updating", ActorUID: uid, State: "active",
			Reason: "retry update", PreviousTemplate: template, Retry: true, PreserveMount: true})
		if !errors.Is(err, domain.ErrAggregateStateChanged) {
			t.Fatalf("retry exit with unproven previous template %q: %v", template, err)
		}
		assertState("config_switching", store.AssignmentApplying, nil)
	}
	check(state.SetConfigSwitchVolumePhase(ctx, lease, "updated"))
	takeover("updated")
	for _, tc := range []struct {
		name  string
		alter func(*store.ConfigSwitchLease, *store.VerifiedConfigMount)
	}{
		{"old epoch", func(l *store.ConfigSwitchLease, _ *store.VerifiedConfigMount) { l.Epoch-- }},
		{"wrong harness", func(_ *store.ConfigSwitchLease, p *store.VerifiedConfigMount) { p.HarnessID = "replacement" }},
		{"different desired set", func(_ *store.ConfigSwitchLease, p *store.VerifiedConfigMount) { p.Digests = []string{"other"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, p := lease, proof
			tc.alter(&l, &p)
			if err := state.FinishConfigSwitch(ctx, l, p); !errors.Is(err, domain.ErrAggregateStateChanged) {
				t.Fatalf("stale switch publication: %v", err)
			}
			assertState("config_switching", store.AssignmentApplying, nil)
		})
	}
	check(state.FinishConfigSwitch(ctx, lease, proof))
	assertState("active", store.AssignmentReady, desired)
	assignment, err = state.EnsureActorConfigAssignment(ctx, key)
	check(err)
	if assignment.CompositeDigest == nil || *assignment.CompositeDigest != composite ||
		assignment.DerivedTemplate == nil || *assignment.DerivedTemplate != proof.TemplateName ||
		assignment.SwitchPhase != nil || assignment.LeaseOwner != nil {
		t.Fatalf("unexpected committed assignment: %+v", assignment)
	}
	var released bool
	check(conn.QueryRow(ctx, `SELECT lease_owner IS NULL AND lease_expires_at IS NULL AND switch_kind IS NULL AND switch_phase IS NULL
FROM vela.aggregate_bindings WHERE active_binding_id = $1`, binding.ID).Scan(&released))
	if !released {
		t.Fatal("mounted set was published with a live switch fence")
	}
}
