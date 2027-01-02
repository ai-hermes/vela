//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func TestApplySharedConfigSwitch(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx, db := env.ctx, env.db
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	const version = domain.ConfigImageVolumeVersion
	profile := env.profiles["substrate"]
	profile.SubstrateVersion = version
	env.profiles["substrate"] = profile
	latestImage := "registry.example/vela/config@" + "sha256:" + strings.Repeat("a", 64)
	for _, mode := range []string{"busy", "snapshot-pending", "update-failed", "update-rejected", "update-unknown", "probe-mismatch"} {
		t.Run(mode, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			reg := domain.Registration{Name: mode, ClusterID: "substrate", Atespace: "test", ActorName: mode,
				CredentialRef: "vela", ConfigSwitchOptIn: true}
			probe := configGateProber{stubProber{env.actorStub}, "verify", version}
			binding, err := probe.Probe(ctx, reg)
			check(err)
			registered, err := db.RegisterAgent(ctx, "integration", reg, binding)
			check(err)
			b := registered.Binding
			_, err = conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $2, clock_timestamp())`, b.ID, version)
			check(err)
			activate := func(name string) domain.ConfigRevision {
				t.Helper()
				revision := createPinTestRevision(t, ctx, db, b.AgentID, name)
				_, err := db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, revision.RevisionID, "test", nil)
				check(err)
				return revision
			}
			old := activate("old-" + mode)
			_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET status = 'ready',
  mounted_digests = ARRAY[$2::text], derived_template = 'old' WHERE binding_id = $1`, b.ID, old.Digest)
			check(err)
			request, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "old", "default", "work")
			check(err)
			dispatch, err := db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
			check(err)
			next := activate("next-" + mode)
			newRequest, _, err := db.CreateRequest(ctx, b.TenantID, b.AgentID, "new", "default", "work")
			check(err)
			key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
			takeLease := func(owner string) store.AssignmentLease {
				t.Helper()
				a, err := db.ClaimActorConfigAssignment(ctx, key, owner, time.Minute)
				check(err)
				return store.AssignmentLease{AssignmentKey: key, Owner: owner, Epoch: a.FenceEpoch}
			}
			lease, err := db.ClaimSharedConfigSwitch(ctx, b, takeLease("switch"), time.Minute, next.Digest,
				store.SharedConfigSwitchTarget{PreviousAtespace: b.Atespace, PreviousTemplate: "old",
					Mount: store.VerifiedConfigMount{Digests: []string{old.Digest, next.Digest}, TemplateName: "target",
						BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 1, ImageReference: latestImage}})
			check(err)
			ate := &sharedLifecycleAte{current: ateapi.Actor{UID: b.ActorUID, State: "ACTOR_STATE_RUNNING",
				TemplateAtespace: b.Atespace, TemplateName: "old"}, image: latestImage, mode: mode}
			p := env.provisioner
			p.Ate, p.Prober = ate, probe
			if mode == "probe-mismatch" {
				p.Prober = configGateProber{stubProber{env.actorStub}, "echo", version}
			}
			apply := func() error { return p.ApplySharedConfigSwitch(ctx, db, lease) }
			if err := apply(); !errors.Is(err, domain.ErrAggregateStateChanged) || ate.reads != 0 {
				t.Fatalf("Actor contacted before claim drained: reads=%d err=%v", ate.reads, err)
			}
			if ok, err := db.ReleaseDispatchClaim(ctx, dispatch); err != nil || !ok {
				t.Fatalf("release dispatch: %t, %v", ok, err)
			}
			start := env.actorStub.prepareCount()
			if mode == "busy" {
				env.actorStub.setPrepareStatus(http.StatusConflict)
				defer env.actorStub.setPrepareStatus(http.StatusOK)
			}
			err = apply()
			if err == nil {
				t.Fatal("expected first attempt to fail")
			}
			if mode == "busy" && !errors.Is(err, actor.ErrActorBusy) {
				t.Fatalf("busy runtime returned %v", err)
			}
			a, err := db.EnsureActorConfigAssignment(ctx, key)
			check(err)
			if !slices.Equal(a.MountedDigests, []string{old.Digest}) ||
				env.actorStub.prepareCount() != start+1 {
				t.Fatalf("first attempt: mount=%v prepare calls=%d", a.MountedDigests, env.actorStub.prepareCount()-start)
			}
			if mode == "update-failed" || mode == "update-rejected" {
				wantStatus := store.AssignmentBlocked
				if mode == "update-failed" {
					wantStatus = store.AssignmentRetryWait
				}
				if a.Status != wantStatus || (a.RetryAt != nil) != (mode == "update-failed") || a.SwitchPhase != nil ||
					ate.resumes != 1 || ate.current.TemplateName != "old" {
					t.Fatalf("previous template recovery: assignment=%+v Actor=%+v", a, ate.current)
				}
				_, err := db.ClaimOptedInSharedDispatch(ctx, request, b, version, time.Minute)
				check(err)
				return
			}
			wantPhase := map[string]string{"busy": "draining", "snapshot-pending": "prepared",
				"update-unknown": "updating", "probe-mismatch": "updated"}[mode]
			if a.SwitchPhase == nil || *a.SwitchPhase != wantPhase {
				t.Fatalf("phase after first attempt: %+v, want %q", a, wantPhase)
			}
			if _, err := db.ClaimOptedInSharedDispatch(ctx, newRequest, b, version, time.Minute); !errors.Is(err, domain.ErrAggregateConfigSwitching) {
				t.Fatalf("new dispatch before target verification: %v", err)
			}
			switch mode {
			case "busy":
				if ate.suspends != 0 || ate.updates != 0 {
					t.Fatal("busy runtime was suspended or updated")
				}
				env.actorStub.setPrepareStatus(http.StatusOK)
			case "snapshot-pending":
				if ate.updates != 0 {
					t.Fatal("updated Actor before snapshot was durable")
				}
			case "update-unknown":
				_, err = conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET lease_expires_at = clock_timestamp() WHERE binding_id = $1`, b.ID)
				check(err)
				stale := lease
				lease = takeLease("takeover")
				if err := p.ApplySharedConfigSwitch(ctx, db, stale); !errors.Is(err, domain.ErrAggregateStateChanged) {
					t.Fatalf("stale lease continued switching: %v", err)
				}
			}
			ate.mode, p.Prober = "", probe
			check(apply())
			a, err = db.EnsureActorConfigAssignment(ctx, key)
			check(err)
			if a.Status != store.AssignmentReady || a.SwitchPhase != nil || len(a.MountedDigests) != 2 ||
				!slices.Contains(a.MountedDigests, old.Digest) || !slices.Contains(a.MountedDigests, next.Digest) ||
				ate.updates != 1 || ate.resumes != 1 || ate.current.TemplateName != "target" {
				t.Fatalf("switch not verified or replay repeated a mutation: assignment=%+v Actor=%+v updates=%d resumes=%d",
					a, ate.current, ate.updates, ate.resumes)
			}
			_, err = db.ClaimOptedInSharedDispatch(ctx, newRequest, b, version, time.Minute)
			check(err)
			assertConfigPin(t, ctx, db, newRequest.ID, next)
		})
	}
}

type sharedLifecycleAte struct {
	provision.AteAPI
	provision.TemplateAPI
	current                           ateapi.Actor
	image, mode                       string
	reads, suspends, updates, resumes int
}

func (a *sharedLifecycleAte) ImageVolumeSwapEnabled() bool { return true }

func (a *sharedLifecycleAte) GetActor(context.Context, string, string) (ateapi.Actor, error) {
	a.reads++
	if a.mode == "update-unknown" && a.updates != 0 {
		return ateapi.Actor{}, errors.New("Actor lookup timed out")
	}
	return a.current, nil
}

func (a *sharedLifecycleAte) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	return &pb.ActorTemplate{
		Metadata: &pb.ResourceMetadata{Atespace: space, Name: name},
		Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
			{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
		}}},
		Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: a.image}}},
	}, nil
}

func (a *sharedLifecycleAte) SuspendActorForConfigSwitch(ctx context.Context, _, _, _ string,
	check func(context.Context) error) (*pb.Actor, *pb.Snapshot, error) {
	if err := check(ctx); err != nil {
		return nil, nil, err
	}
	if a.current.State == "ACTOR_STATE_RUNNING" {
		a.suspends++
		a.current.State = "ACTOR_STATE_SUSPENDED"
	}
	if a.mode == "snapshot-pending" {
		return nil, nil, context.DeadlineExceeded
	}
	return &pb.Actor{ActorTemplate: &pb.ObjectRef{Atespace: a.current.TemplateAtespace, Name: a.current.TemplateName}}, nil, nil
}

func (a *sharedLifecycleAte) UpdateActorConfigImage(ctx context.Context, _, _, _, template string,
	check func(context.Context) error) (ateapi.Actor, error) {
	if err := check(ctx); err != nil {
		return ateapi.Actor{}, err
	}
	a.updates++
	if a.mode == "update-rejected" {
		return ateapi.Actor{}, ateapi.ErrConfigUpdateRejected
	}
	if a.mode == "update-failed" {
		return ateapi.Actor{}, errors.New("volume update failed before applying")
	}
	a.current.TemplateName = template
	if a.mode == "update-unknown" {
		return ateapi.Actor{}, errors.New("volume update response lost")
	}
	return a.current, nil
}

func (a *sharedLifecycleAte) ResumeActor(context.Context, string, string) (ateapi.Actor, bool, error) {
	a.resumes++
	a.current.State = "ACTOR_STATE_RUNNING"
	return a.current, true, nil
}
