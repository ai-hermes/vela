//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Only the metadata RPCs are implemented, so unexpected lifecycle calls fail.
type idleConfigAte struct {
	provision.AteAPI
	legacyReads, transientReads, compatibleReads atomic.Int32
}

func (*idleConfigAte) GetActor(_ context.Context, space, name string) (ateapi.Actor, error) {
	return ateapi.Actor{
		Atespace: space, Name: name, UID: "uid-" + name,
		TemplateAtespace: space, TemplateName: "actual-" + name,
	}, nil
}

func (a *idleConfigAte) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	switch space + "/" + name {
	case "vela-runtime/actual-legacy":
		a.legacyReads.Add(1)
		return &pb.ActorTemplate{}, nil
	case "vela-runtime/actual-transient":
		a.transientReads.Add(1)
		return nil, errors.New("temporary template lookup failure")
	case "vela-runtime/actual-compatible":
		a.compatibleReads.Add(1)
		return &pb.ActorTemplate{
			Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: "placeholder"}}},
			Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
				{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
			}}},
		}, nil
	default:
		return nil, fmt.Errorf("unexpected template ref %s/%s", space, name)
	}
}

func TestIdleConfigGateRevalidatesThePinnedTemplateWithoutWake(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "idle-config")
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	fork := domain.ConfigImageVolumeVersion
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: fork, MeasuredAt: time.Now()}
	keys := map[string]store.AssignmentKey{}
	for _, name := range []string{"legacy", "compatible", "transient"} {
		insertDedicatedBinding(t, ctx, conn, agent.Agent.ID, name, "uid-"+name, "suspended")
		record := env.aggregateRecord(t, agent.Agent.ID, "mem-"+name)
		binding, err := env.db.GetBinding(ctx, *record.ActiveBindingID)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.db.ObserveBindingConfigGate(ctx, binding, gate); err != nil {
			t.Fatal(err)
		}
		keys[name] = store.AssignmentKey{BindingID: binding.ID, ActorUID: binding.ActorUID}
	}
	if _, err := env.db.EnsureActorConfigAssignment(ctx, keys["legacy"]); err != nil {
		t.Fatal(err)
	}
	env.exec(t, `UPDATE vela.actor_config_assignments SET mounted_digests = ARRAY['historical'] WHERE binding_id = $1`, keys["legacy"].BindingID)
	ate := &idleConfigAte{}
	env.provisioner.Ate = ate
	planner := worker.ConfigReconciler{
		Store: env.db, Logger: env.logger, Profiles: map[string]actor.Profile{"substrate": {SubstrateVersion: fork}},
		CheckTemplate: env.provisioner.ConfigTemplateCompatible, TemplateRecheckInterval: time.Minute,
	}
	if err := planner.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]store.AssignmentStatus{
		"legacy": store.AssignmentBlocked, "compatible": store.AssignmentReady, "transient": store.AssignmentRetryWait,
	} {
		key := keys[name]
		currentGate, err := env.db.GetBindingConfigGate(ctx, key.BindingID)
		if err != nil || currentGate.AllowsMaterialization(fork) != (name != "legacy") {
			t.Fatalf("%s gate=%+v err=%v", name, currentGate, err)
		}
		assignment, err := env.db.EnsureActorConfigAssignment(ctx, key)
		if err != nil || assignment.Status != want {
			t.Fatalf("%s assignment=%+v err=%v", name, assignment, err)
		}
		if name == "legacy" && (assignment.BlockedReason == nil || *assignment.BlockedReason != "incompatible config volume" ||
			assignment.RetryAt != nil || !slices.Equal(assignment.MountedDigests, []string{"historical"})) {
			t.Fatalf("legacy assignment=%+v", assignment)
		}
		if name == "transient" && (assignment.RetryAt == nil || assignment.Attempts != 1) {
			t.Fatalf("transient assignment=%+v", assignment)
		}
	}
	env.exec(t, `UPDATE vela.actor_config_assignments SET retry_at = clock_timestamp() + interval '1 minute' WHERE binding_id = $1`, keys["transient"].BindingID)
	if err := planner.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if ate.legacyReads.Load() != 1 || ate.transientReads.Load() != 1 || ate.compatibleReads.Load() != 1 {
		t.Fatalf("unexpected template reads: legacy=%d transient=%d compatible=%d",
			ate.legacyReads.Load(), ate.transientReads.Load(), ate.compatibleReads.Load())
	}
}

func TestMarkConfigTemplateIneligibleRequiresCurrentWitnesses(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "config-witness")
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	insertDedicatedBinding(t, ctx, conn, agent.Agent.ID, "witness", "uid-witness", "suspended")
	record := env.aggregateRecord(t, agent.Agent.ID, "mem-witness")
	b, err := env.db.GetBinding(ctx, *record.ActiveBindingID)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(err)
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}
	must(env.db.ObserveBindingConfigGate(ctx, b, gate))
	gate, err = env.db.GetBindingConfigGate(ctx, b.ID)
	must(err)
	epoch, err := env.db.ConfigPlanEpoch(ctx, b)
	must(err)
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	_, err = env.db.EnsureActorConfigAssignment(ctx, key)
	must(err)
	claimed, err := env.db.ClaimActorConfigAssignment(ctx, key, uuid.NewString(), time.Minute)
	must(err)
	lease := store.AssignmentLease{AssignmentKey: key, Owner: *claimed.LeaseOwner, Epoch: claimed.FenceEpoch}

	oldLease := lease
	oldLease.Epoch--
	if err := env.db.MarkConfigTemplateIneligible(ctx, oldLease, gate, epoch); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("invalidation with old assignment lease: %v", err)
	}
	newGate := gate
	newGate.MeasuredAt = gate.MeasuredAt.Add(time.Second)
	must(env.db.ObserveBindingConfigGate(ctx, b, newGate))
	if err := env.db.MarkConfigTemplateIneligible(ctx, lease, gate, epoch); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("invalidation with stale observation: %v", err)
	}
	env.exec(t, `UPDATE vela.aggregate_bindings SET lease_owner = 'resuming',
  lease_expires_at = clock_timestamp() + interval '1 minute' WHERE active_binding_id = $1`, b.ID)
	if err := env.db.MarkConfigTemplateIneligible(ctx, lease, newGate, epoch); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("invalidation during resume lease: %v", err)
	}
	current, err := env.db.GetBindingConfigGate(ctx, b.ID)
	must(err)
	assignment, err := env.db.EnsureActorConfigAssignment(ctx, key)
	must(err)
	if current.Mode != "verify" || !current.MeasuredAt.Equal(newGate.MeasuredAt) || assignment.Status != store.AssignmentPending {
		t.Fatalf("lost current observation or changed assignment: gate=%+v assignment=%+v", current, assignment)
	}
}
