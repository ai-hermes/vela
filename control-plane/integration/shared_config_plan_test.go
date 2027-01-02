//go:build integration

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/jackc/pgx/v5"
)

func TestPlanNewSharedConfigSwitch(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	profile := env.profiles["substrate"]
	profile.SubstrateVersion = domain.ConfigImageVolumeVersion
	profile.ActorTemplate = "" // A shared profile need not specify a dedicated template.
	env.profiles["substrate"] = profile
	env.actorStub.mu.Lock()
	env.actorStub.configModes = map[string]string{"plan-opted": "verify", "plan-legacy": "verify", "plan-echo": "echo", "plan-plain": "verify"}
	env.actorStub.mu.Unlock()
	register := func(name string, optIn bool) domain.Binding {
		t.Helper()
		name = "plan-" + name
		input := domain.Registration{Name: name, ClusterID: "substrate", Atespace: "test",
			ActorName: name, CredentialRef: "vela", ConfigSwitchOptIn: optIn}
		b, err := env.provisioner.Prober.Probe(ctx, input)
		mustTestErr(t, err)
		result, err := db.RegisterAgent(ctx, "integration", input, b)
		mustTestErr(t, err)
		return result.Binding
	}
	bindings := []domain.Binding{register("opted", true), register("legacy", true), register("echo", true), register("plain", false)}
	source := &pb.ActorTemplate{
		Metadata: &pb.ResourceMetadata{Atespace: "test", Name: "current", Uid: "base-uid", Version: 1},
		Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
			{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
		}}},
		Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: "placeholder"}}},
	}
	p := env.provisioner
	p.Prober, p.Ate = env.resolver, &sharedPlanAte{t: t, source: source}
	pusher, _ := newLicenseBundlePusher(t)
	r := &worker.ConfigReconciler{Store: db, Switch: p, Publisher: &registry.Publisher{Store: db, Pusher: pusher},
		Profiles: env.profiles, CheckTemplate: p.ConfigTemplateCompatible, Logger: env.logger}
	mustTestErr(t, r.Reconcile(ctx))
	for i, b := range bindings {
		gate, err := db.GetBindingConfigGate(ctx, b.ID)
		mustTestErr(t, err)
		needed, err := db.AgentNeedsConfigBundle(ctx, b.TenantID, b.AgentID, []string{b.ClusterID})
		mustTestErr(t, err)
		if (gate.Mode == "verify") != (i == 0) || needed != (i == 0) {
			t.Fatalf("%s gate=%+v needs bundle=%t", b.ActorName, gate, needed)
		}
	}
	b := bindings[0]
	rev := createPinTestRevision(t, ctx, db, b.AgentID, "shared-new")
	_, err := db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, rev.RevisionID, "admin", nil)
	mustTestErr(t, err)
	mustTestErr(t, r.Reconcile(ctx))
	a, err := db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID})
	mustTestErr(t, err)
	target := a.SharedSwitchTarget
	if target == nil || a.SwitchPhase == nil || *a.SwitchPhase != "claimed" || a.LeaseOwner != nil ||
		target.PreviousTemplate != "current" || target.Mount.BaseUID != "base-uid" ||
		!slices.Equal(target.Mount.Digests, []string{rev.Digest}) || len(a.MountedDigests) != 0 {
		t.Fatalf("shared plan not fenced and queued: %+v", a)
	}
	plain := bindings[3]
	_, err = db.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: plain.ID, ActorUID: plain.ActorUID})
	if !errors.Is(err, pgx.ErrNoRows) || env.actorStub.readyCallCount() != 0 {
		t.Fatalf("non-opt-in assignment error=%v; unexpected wake calls=%d", err, env.actorStub.readyCallCount())
	}
}

type sharedPlanAte struct {
	provision.AteAPI
	t      *testing.T
	source *pb.ActorTemplate
}

func (*sharedPlanAte) ImageVolumeSwapEnabled() bool { return true }

func (a *sharedPlanAte) GetActor(_ context.Context, space, name string) (ateapi.Actor, error) {
	if name == "plan-plain" {
		a.t.Error("non-opt-in Actor was inspected")
	}
	template := "current"
	if name == "plan-legacy" {
		template = "incompatible"
	}
	return ateapi.Actor{UID: "uid-" + name, State: "ACTOR_STATE_RUNNING", TemplateAtespace: space, TemplateName: template}, nil
}

func (a *sharedPlanAte) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	if name == "incompatible" {
		return &pb.ActorTemplate{Metadata: &pb.ResourceMetadata{Atespace: space, Name: name, Uid: "legacy", Version: 1}}, nil
	}
	return a.source, nil
}

func (*sharedPlanAte) CreateActorTemplate(_ context.Context, template *pb.ActorTemplate) (*pb.ActorTemplate, error) {
	return template, nil
}
