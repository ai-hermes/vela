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

func TestSharedConfigSwitchDrainsAndRestores(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	wantErr := func(err, want error) {
		t.Helper()
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	const tenant, version = "integration", domain.ConfigImageVolumeVersion
	register := func(name string, optIn bool) domain.Binding {
		t.Helper()
		reg := domain.Registration{Name: name, ClusterID: "substrate", Atespace: "vela-runtime",
			ActorName: name, CredentialRef: "vela", ConfigSwitchOptIn: optIn}
		probed, err := (fakeProber{}).Probe(ctx, reg)
		check(err)
		result, err := db.RegisterAgent(ctx, tenant, reg, probed)
		check(err)
		return result.Binding
	}
	b := register("shared-config-switch", true)
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	takeLease := func(owner string) store.AssignmentLease {
		t.Helper()
		a, err := db.ClaimActorConfigAssignment(ctx, key, owner, time.Minute)
		check(err)
		return store.AssignmentLease{AssignmentKey: key, Owner: owner, Epoch: a.FenceEpoch}
	}
	request := func(b domain.Binding, id string) domain.Request {
		t.Helper()
		row, _, err := db.CreateRequest(ctx, tenant, b.AgentID, id, id+"-aggregate", "hello")
		check(err)
		return row
	}
	activate := func(name string) domain.ConfigRevision {
		t.Helper()
		rev := createPinTestRevision(t, ctx, db, b.AgentID, name)
		_, err := db.ActivateConfigRevision(ctx, tenant, b.AgentID, rev.RevisionID, "test", nil)
		check(err)
		return rev
	}
	_, err := conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, b.ID, version)
	check(err)
	old := activate("old-switch-digest")
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET status = 'ready',
  mounted_digests = ARRAY[$2::text], derived_template = 'mounted-template'
WHERE binding_id = $1`, b.ID, old.Digest)
	check(err)
	first := request(b, "preexisting")
	claim, err := db.ClaimOptedInSharedDispatch(ctx, first, b, version, time.Minute)
	check(err)
	if claim.Epoch != -1 || claim.Config == nil || claim.Config.Digest != old.Digest {
		t.Fatalf("preexisting claim = %+v", claim)
	}
	oldQueued := request(b, "old-queued")
	next := activate("next-switch-digest")
	newQueued := request(b, "new-queued")
	composite := "sha256:" + strings.Repeat("c", 64)
	target := store.SharedConfigSwitchTarget{PreviousAtespace: b.Atespace, PreviousTemplate: "mounted-template",
		Mount: store.VerifiedConfigMount{Digests: []string{old.Digest, next.Digest}, TemplateName: "next-template",
			BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 1,
			ImageReference: "registry.example/vela/config-bundles@" + composite}}
	plan := takeLease("first-switch-owner")
	_, err = db.ClaimSharedConfigSwitch(ctx, b, plan, time.Minute, old.Digest, target, false)
	wantErr(err, domain.ErrAggregateStateChanged)
	incomplete := target
	incomplete.Mount.Digests = []string{next.Digest}
	_, err = db.ClaimSharedConfigSwitch(ctx, b, plan, time.Minute, next.Digest, incomplete, false)
	wantErr(err, domain.ErrAggregateStateChanged)
	original, err := db.ClaimSharedConfigSwitch(ctx, b, plan, time.Minute, next.Digest, target, false)
	check(err)
	if original.Epoch != plan.Epoch+1 {
		t.Fatalf("switch fence epoch = %d, want %d", original.Epoch, plan.Epoch+1)
	}
	wantErr(db.AdvanceSharedConfigSwitch(ctx, original, "claimed", "preparing"), domain.ErrAggregateStateChanged)
	for _, row := range []domain.Request{oldQueued, newQueued} {
		_, err := db.ClaimOptedInSharedDispatch(ctx, row, b, version, time.Minute)
		wantErr(err, domain.ErrAggregateConfigSwitching)
		queued, err := db.GetRequestByID(ctx, row.ID)
		check(err)
		if queued.Status != "queued" || queued.DispatchAttempts != 0 {
			t.Fatalf("fence changed queued request %s: status=%s attempts=%d", row.RequestID, queued.Status, queued.DispatchAttempts)
		}
	}
	echo := register("shared-config-switch-echo", false)
	_, err = db.ClaimOptedInSharedDispatch(ctx, request(echo, "echo"), echo, version, time.Minute)
	wantErr(err, store.ErrSharedConfigNotOptedIn)
	echoLease := store.AssignmentLease{AssignmentKey: store.AssignmentKey{BindingID: echo.ID, ActorUID: echo.ActorUID},
		Owner: original.Owner, Epoch: original.Epoch}
	_, err = db.ClaimSharedConfigSwitch(ctx, echo, echoLease, time.Minute, next.Digest, target, false)
	wantErr(err, domain.ErrAggregateStateChanged)

	// Expiry alone cannot drain a claim that may have sent Submit.
	if ok, err := db.UpdateClaimedDispatch(ctx, claim, 0); err != nil || !ok {
		t.Fatalf("record possible Submit: %t, %v", ok, err)
	}
	_, err = conn.Exec(ctx, `UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1`, first.ID)
	check(err)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
	check(err)
	recovery := takeLease("recovery-owner")
	current, err := db.CurrentSharedConfigSwitch(ctx, recovery, false)
	check(err)
	if recovery.Epoch != original.Epoch+1 || current.SwitchPhase == nil || *current.SwitchPhase != "claimed" ||
		current.SharedSwitchTarget == nil || current.SharedSwitchTarget.PreviousTemplate != target.PreviousTemplate ||
		!slices.Equal(current.MountedDigests, []string{old.Digest}) {
		t.Fatalf("takeover did not preserve target, phase and old mount: %+v", current)
	}
	wantErr(db.AdvanceSharedConfigSwitch(ctx, recovery, "claimed", "preparing"), domain.ErrAggregateStateChanged)
	replayed, err := db.ClaimDispatchReplay(ctx, time.Minute)
	check(err)
	if replayed.RequestID != first.ID || replayed.Epoch != -1 {
		t.Fatalf("replayed claim = %+v", replayed)
	}
	if ok, err := db.UpdateClaimedDispatch(ctx, replayed, 41); err != nil || !ok {
		t.Fatalf("drain replayed claim: %t, %v", ok, err)
	}
	assertConfigPin(t, ctx, db, first.ID, old)
	advance := func(lease store.AssignmentLease) {
		t.Helper()
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "claimed", "preparing"))
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "preparing", "draining"))
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "draining", "preparing"))
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "preparing", "prepared"))
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "prepared", "suspended"))
		check(db.AdvanceSharedConfigSwitch(ctx, lease, "suspended", "updating"))
	}
	wantErr(db.AdvanceSharedConfigSwitch(ctx, original, "claimed", "preparing"), domain.ErrAggregateStateChanged)
	advance(recovery)
	probe := store.SharedConfigSwitchProbe{ActorUID: b.ActorUID, HarnessID: b.HarnessID, TemplateAtespace: b.Atespace,
		TemplateName: target.Mount.TemplateName}
	wantErr(db.FinishSharedConfigSwitch(ctx, recovery, probe), domain.ErrAggregateStateChanged)
	wantErr(db.RestoreSharedConfigSwitch(ctx, recovery, "updating", "update failed", true, probe), domain.ErrAggregateStateChanged)
	previous := probe
	previous.TemplateName = target.PreviousTemplate
	check(db.RestoreSharedConfigSwitch(ctx, recovery, "updating", "update failed", true, previous))
	retry, err := db.EnsureActorConfigAssignment(ctx, key)
	check(err)
	if retry.Status != store.AssignmentRetryWait || retry.RetryAt == nil || retry.SwitchPhase != nil ||
		retry.SharedSwitchTarget != nil || retry.LeaseOwner != nil || !slices.Equal(retry.MountedDigests, []string{old.Digest}) {
		t.Fatalf("restore did not retain the previous mount and schedule retry: %+v", retry)
	}
	oldClaim, err := db.ClaimOptedInSharedDispatch(ctx, oldQueued, b, version, time.Minute)
	check(err)
	if ok, err := db.UpdateClaimedDispatch(ctx, oldClaim, 42); err != nil || !ok {
		t.Fatalf("admit old digest request after recovery: %t, %v", ok, err)
	}
	_, err = db.ClaimOptedInSharedDispatch(ctx, newQueued, b, version, time.Minute)
	wantErr(err, store.ErrDispatchConfigNotMounted)
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
	check(err)

	retryPlan := takeLease("retry-owner")
	_, err = db.ClaimSharedConfigSwitch(ctx, b, retryPlan, time.Minute, next.Digest, incomplete, false)
	wantErr(err, domain.ErrAggregateStateChanged)
	recovery, err = db.ClaimSharedConfigSwitch(ctx, b, retryPlan, time.Minute, next.Digest, target, false)
	check(err)
	advance(recovery)
	check(db.AdvanceSharedConfigSwitch(ctx, recovery, "updating", "updated"))
	wantErr(db.RestoreSharedConfigSwitch(ctx, recovery, "updated", "probe failed", true, previous), domain.ErrAggregateStateChanged)
	wrong := probe
	wrong.HarnessID = "replacement"
	wantErr(db.FinishSharedConfigSwitch(ctx, recovery, wrong), domain.ErrAggregateStateChanged)
	check(db.FinishSharedConfigSwitch(ctx, recovery, probe))
	ready, err := db.EnsureActorConfigAssignment(ctx, key)
	check(err)
	if ready.Status != store.AssignmentReady || ready.SwitchPhase != nil || ready.SharedSwitchTarget != nil ||
		ready.LeaseOwner != nil || len(ready.MountedDigests) != 2 ||
		!slices.Contains(ready.MountedDigests, old.Digest) || !slices.Contains(ready.MountedDigests, next.Digest) ||
		ready.CompositeDigest == nil || *ready.CompositeDigest != composite {
		t.Fatalf("mounted set was not published with the fence release: %+v", ready)
	}
	_, err = db.ClaimOptedInSharedDispatch(ctx, newQueued, b, version, time.Minute)
	check(err)
	assertConfigPin(t, ctx, db, newQueued.ID, next)
}
