//go:build integration

package integration

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
)

func TestReconcileSharedConfigSwitchAfterDispatchDrain(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const version = domain.ConfigImageVolumeVersion
	profile := env.profiles["substrate"]
	profile.SubstrateVersion = version
	env.profiles["substrate"] = profile
	probe := configGateProber{stubProber{env.actorStub}, "verify", version}
	register := func(name string, optIn bool) domain.Binding {
		t.Helper()
		reg := domain.Registration{Name: name, ClusterID: "substrate", Atespace: "test", ActorName: name,
			CredentialRef: "vela", ConfigSwitchOptIn: optIn}
		probed, err := probe.Probe(ctx, reg)
		check(err)
		registered, err := db.RegisterAgent(ctx, "integration", reg, probed)
		check(err)
		return registered.Binding
	}
	b := register("shared-switch-reconciler", true)
	untouched := register("shared-switch-opt-in-idle", true)
	echo := register("shared-switch-echo-idle", false)
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	_, err := conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, b.ID, version)
	check(err)
	activate := func(name string) domain.ConfigRevision {
		t.Helper()
		revision := createPinTestRevision(t, ctx, db, b.AgentID, name)
		_, err := db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, revision.RevisionID, "test", nil)
		check(err)
		return revision
	}
	old := activate("mounted")
	_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET status = 'ready', mounted_digests = ARRAY[$2::text]
WHERE binding_id = $1`, b.ID, old.Digest)
	check(err)
	started, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "old", "default", "work")
	check(err)
	dispatch, err := db.ClaimOptedInSharedDispatch(ctx, started, b, version, time.Minute)
	check(err)
	if ok, err := db.UpdateClaimedDispatch(ctx, dispatch, 0); err != nil || !ok {
		t.Fatalf("record possible Submit: %t, %v", ok, err)
	}
	next := activate("next")
	waiting, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "new", "default", "work")
	check(err)
	image := "registry.example/vela/config@sha256:" + strings.Repeat("a", 64)
	plan, err := db.ClaimActorConfigAssignment(ctx, key, "planner", time.Minute)
	check(err)
	lease, err := db.ClaimSharedConfigSwitch(ctx, b,
		store.AssignmentLease{AssignmentKey: key, Owner: "planner", Epoch: plan.FenceEpoch}, time.Minute, next.Digest,
		store.SharedConfigSwitchTarget{PreviousAtespace: b.Atespace, PreviousTemplate: "old",
			Mount: store.VerifiedConfigMount{Digests: []string{old.Digest, next.Digest}, TemplateName: "target",
				BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 1, ImageReference: image}}, false)
	check(err)
	ate := &sharedLifecycleAte{current: ateapi.Actor{UID: b.ActorUID, State: "ACTOR_STATE_RUNNING",
		TemplateAtespace: b.Atespace, TemplateName: "old"}, image: image}
	p := env.provisioner
	p.Ate, p.Prober = ate, probe
	newReconciler := func() *worker.ConfigReconciler {
		return &worker.ConfigReconciler{Store: db, Switch: p, Profiles: env.profiles,
			CheckTemplate: p.ConfigTemplateCompatible, Logger: env.logger}
	}
	reconciler := newReconciler()
	reconcile := func() {
		t.Helper()
		check(reconciler.Reconcile(ctx))
	}
	assignment := func() store.ActorConfigAssignment {
		t.Helper()
		a, err := db.EnsureActorConfigAssignment(ctx, key)
		check(err)
		return a
	}
	expireSwitch := func() {
		t.Helper()
		_, err := conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
		check(err)
	}
	expireSwitch()
	_, err = conn.Exec(ctx, `UPDATE vela.dispatch_claims SET expires_at = clock_timestamp() WHERE request_id = $1`, started.ID)
	check(err)
	reconcile()
	if a := assignment(); a.FenceEpoch != lease.Epoch || ate.reads != 0 {
		t.Fatalf("unresolved Submit did not hold the drain open: epoch=%d reads=%d", a.FenceEpoch, ate.reads)
	}
	if _, err := db.ClaimOptedInSharedDispatch(ctx, waiting, b, version, time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
		t.Fatalf("dispatch crossed the fence: %v", err)
	}
	queued, err := db.GetRequestByID(ctx, waiting.ID)
	check(err)
	if queued.DispatchAttempts != 0 {
		t.Fatalf("fenced request spent %d attempts", queued.DispatchAttempts)
	}
	replay, err := db.ClaimDispatchReplay(ctx, time.Minute)
	check(err)
	if replay.RequestID != started.ID || replay.Epoch != -1 {
		t.Fatalf("unexpected replay: %+v", replay)
	}
	if ok, err := db.UpdateClaimedDispatch(ctx, replay, 31); err != nil || !ok {
		t.Fatalf("resolve old Submit: %t, %v", ok, err)
	}

	env.actorStub.setPrepareStatus(http.StatusConflict)
	other := make(chan error, 1)
	go func() { other <- newReconciler().Reconcile(ctx) }()
	err = reconciler.Reconcile(ctx)
	check(errors.Join(err, <-other))
	busy := assignment()
	if busy.FenceEpoch != lease.Epoch+1 || busy.SwitchPhase == nil || *busy.SwitchPhase != "draining" ||
		env.actorStub.prepareCount() != 1 || ate.suspends != 0 {
		t.Fatalf("first claim after drain: assignment=%+v prepares=%d suspends=%d",
			busy, env.actorStub.prepareCount(), ate.suspends)
	}
	env.actorStub.setPrepareStatus(http.StatusOK)
	reconcile()
	if env.actorStub.prepareCount() != 1 {
		t.Fatal("reconciler took over a live shared switch lease")
	}
	expireSwitch()
	reconcile()
	ready := assignment()
	if ready.Status != store.AssignmentReady || ready.SwitchPhase != nil || ready.LeaseOwner != nil ||
		ready.FenceEpoch != busy.FenceEpoch+1 || len(ready.MountedDigests) != 2 ||
		!slices.Contains(ready.MountedDigests, old.Digest) || !slices.Contains(ready.MountedDigests, next.Digest) ||
		ate.updates != 1 || ate.resumes != 1 {
		t.Fatalf("takeover did not finish the switch: assignment=%+v updates=%d resumes=%d", ready, ate.updates, ate.resumes)
	}
	_, err = db.ClaimOptedInSharedDispatch(ctx, waiting, b, version, time.Minute)
	check(err)
	assertConfigPin(t, ctx, db, waiting.ID, next)
	assertConfigPin(t, ctx, db, started.ID, old)
	idle, err := db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: untouched.ID, ActorUID: untouched.ActorUID})
	check(err)
	if idle.FenceEpoch != 0 || idle.SwitchPhase != nil {
		t.Fatalf("unfenced shared assignment was claimed: %+v", idle)
	}
	if a, err := db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: echo.ID, ActorUID: echo.ActorUID}); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("non-opt-in shared assignment: %+v, %v", a, err)
	}
}
