//go:build integration

package integration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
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
)

func TestApplyConfigSwitchFailureExits(t *testing.T) {
	for _, tc := range []struct {
		name, state, phase string
		status             store.AssignmentStatus
		cause              error
	}{
		{"busy", "active", "", store.AssignmentRetryWait, actor.ErrActorBusy},
		{"template unavailable", "active", "", store.AssignmentRetryWait, ateapi.ErrUnavailable},
		{"template unauthenticated", "active", "", store.AssignmentRetryWait, ateapi.ErrUnauthenticated},
		{"template missing", "suspended", "", store.AssignmentStale, ateapi.ErrNotFound},
		{"transitioning Actor", "config_switching", "claimed", store.AssignmentApplying, ateapi.ErrNotFound},
		{"cleanup unauthenticated", "config_switching", "claimed", store.AssignmentApplying, ateapi.ErrUnauthenticated},
		{"UID drift", "active", "", store.AssignmentStale, nil},
		{"swap disabled", "active", "", store.AssignmentStale, ateapi.ErrImageVolumeSwapDisabled},
		{"rejected update", "suspended", "", store.AssignmentStale, ateapi.ErrConfigUpdateRejected},
		{"retry update on suspended old template", "active", "", store.AssignmentRetryWait, ateapi.ErrUnavailable},
		{"retry update on running old template", "active", "", store.AssignmentRetryWait, ateapi.ErrUnauthenticated},
		{"retry update with unconfirmed template", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"retry update with replaced Actor", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"retry update with missing Actor", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"retry update with transitioning Actor", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"retry update with failed resume", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"retry update with failed probe", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"lost update response", "config_switching", "updating", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"resume timeout", "config_switching", "updated", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"probe timeout", "config_switching", "updated", store.AssignmentApplying, ateapi.ErrUnavailable},
		{"gate lost", "config_switching", "updated", store.AssignmentApplying, nil},
		{"harness drift", "config_switching", "updated", store.AssignmentApplying, nil},
		{"updated Actor lookup unauthenticated", "config_switching", "updated", store.AssignmentApplying, ateapi.ErrUnauthenticated},
		{"updated cleanup unauthenticated", "config_switching", "updated", store.AssignmentApplying, ateapi.ErrUnauthenticated},
		{"updated Actor gone", "active", "", store.AssignmentStale, ateapi.ErrNotFound},
		{"updated Actor replaced", "active", "", store.AssignmentStale, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newPhase2Env(t, 0)
			ctx := env.ctx
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			agent := env.registerDedicated(t, "switch-exit")
			env.createRequest(t, agent, "wake", "agg")
			record := env.aggregateRecord(t, agent.Agent.ID, "agg")
			b, err := env.db.GetBinding(ctx, *record.ActiveBindingID)
			must(err)
			version := domain.ConfigImageVolumeVersion
			profile := env.profiles[b.ClusterID]
			profile.SubstrateVersion = version
			env.profiles[b.ClusterID] = profile
			gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: version, MeasuredAt: time.Now()}
			must(env.db.ObserveBindingConfigGate(ctx, b, gate))
			rev, err := env.db.CreateConfigRevision(ctx, b.TenantID, b.AgentID, "next", []byte("{}"), "test", false)
			must(err)
			_, err = env.db.ActivateConfigRevision(ctx, b.TenantID, b.AgentID, rev.RevisionID, "test", nil)
			must(err)
			key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
			_, err = env.db.EnsureActorConfigAssignment(ctx, key)
			must(err)
			a, err := env.db.ClaimActorConfigAssignment(ctx, key, "owner", time.Minute)
			must(err)
			plan := store.AssignmentLease{AssignmentKey: key, Owner: "owner", Epoch: a.FenceEpoch}
			epoch, err := env.db.ConfigPlanEpoch(ctx, b)
			must(err)
			must(env.db.SaveConfigPlan(ctx, plan, rev.Digest, []string{rev.Digest}, store.AssignmentPending, "", version, epoch))

			base := profile.ActorTemplate
			fake := &configExitATE{AteAPI: env.ate, actor: ateapi.Actor{UID: b.ActorUID, State: "ACTOR_STATE_RUNNING",
				TemplateAtespace: b.Atespace, TemplateName: base}}
			const repo = "registry.example/vela/config-bundles@"
			oldComposite, oldRevision := "sha256:"+strings.Repeat("b", 64), "sha256:"+strings.Repeat("c", 64)
			oldTemplate, _, err := provision.ResolveConfigTemplate(ctx, fake, b.Atespace, base, "runtime", repo+oldComposite, true)
			must(err)
			env.exec(t, "UPDATE vela.actor_config_assignments SET mounted_digests=ARRAY[$2::text], composite_digest=$3 WHERE binding_id=$1",
				b.ID, oldRevision, oldComposite)
			fake.actor.TemplateName, fake.template = oldTemplate, nil
			image := repo + "sha256:" + strings.Repeat("a", 64)
			template, meta, err := provision.ResolveConfigTemplate(ctx, fake, b.Atespace, base, "runtime", image, true)
			must(err)
			target := store.VerifiedConfigMount{
				TemplateName: template, BaseTemplate: base, BaseUID: meta.GetUid(), BaseVersion: meta.GetVersion(),
			}
			lease, err := env.db.ClaimConfigSwitch(ctx, b, plan, epoch, time.Minute, target)
			must(err)
			p := env.provisioner
			p.Ate = fake
			b.ConfigGate = gate
			probe := &configExitProbe{binding: b}
			p.Prober = probe
			var remaining uuid.UUID
			switch tc.name {
			case "busy":
				env.actorStub.setPrepareStatus(http.StatusConflict)
				createPinned := func(name string) uuid.UUID {
					r, _, err := env.db.CreateRequestWithBinding(ctx, b.TenantID, b.AgentID, b.ID, name, b.AggregateID, "hello")
					must(err)
					env.exec(t, `INSERT INTO vela.request_config_pins (request_id, config_revision_id)
VALUES ($1, $2) ON CONFLICT DO NOTHING`, r.ID, rev.ID)
					return r.ID
				}
				expired, unknown := createPinned("expired"), createPinned("unknown")
				remaining = createPinned("waiting")
				env.exec(t, `UPDATE vela.agent_requests SET created_at=clock_timestamp()-interval '11 minutes',
dedicated_dispatch_started = id = $2 WHERE id IN ($1, $2)`, expired, unknown)
				must(p.ApplyConfigSwitch(ctx, env.db, b, lease))
				a, err := env.db.EnsureActorConfigAssignment(ctx, key)
				must(err)
				if got := env.aggregateRecord(t, b.AgentID, b.AggregateID); got.State != "config_switching" ||
					a.BusyWindowSeconds != 1 || a.LastError == nil || *a.LastError != "config switch: actor_busy" {
					t.Fatalf("first busy did not persist window and hold fence: aggregate=%+v assignment=%+v", got, a)
				}
				failed, err := env.db.GetRequestByID(ctx, expired)
				must(err)
				unconfirmed, err := env.db.GetRequestByID(ctx, unknown)
				must(err)
				if failed.Status != "failed" || !strings.Contains(string(failed.Result), "config_revision_unavailable") || unconfirmed.Status != "queued" {
					t.Fatalf("wrong Q12 settlement: expired=%+v unconfirmed=%+v", failed, unconfirmed)
				}
				var deadline, after time.Time
				must(env.execQueryRow(t, `UPDATE vela.aggregate_bindings SET config_busy_until=clock_timestamp()+interval '10 seconds',
lease_expires_at=clock_timestamp() WHERE active_binding_id=$1 RETURNING config_busy_until`, b.ID).Scan(&deadline))
				next, takeovers, err := env.db.TakeOverConfigSwitch(ctx, b, "recheck", time.Minute)
				must(err)
				if takeovers != 0 || next.Epoch != lease.Epoch {
					t.Fatalf("planned busy recheck invalidated the fence: lease=%+v takeovers=%d", next, takeovers)
				}
				if _, err := env.db.ConfigSwitchPhase(ctx, lease, false); !errors.Is(err, domain.ErrAggregateStateChanged) {
					t.Fatalf("old owner retained permission to act: %v", err)
				}
				must(p.ApplyConfigSwitch(ctx, env.db, b, next))
				must(env.execQueryRow(t, "SELECT config_busy_until FROM vela.aggregate_bindings WHERE active_binding_id=$1", b.ID).Scan(&after))
				if !deadline.Equal(after) {
					t.Fatalf("handoff moved deadline from %v to %v", deadline, after)
				}
				env.exec(t, `UPDATE vela.aggregate_bindings SET config_busy_until=clock_timestamp(), lease_expires_at=clock_timestamp()
WHERE active_binding_id=$1`, b.ID)
				lease, _, err = env.db.TakeOverConfigSwitch(ctx, b, "expiry", time.Minute)
				must(err)
			case "template unavailable", "template unauthenticated", "template missing":
				fake.templateError = tc.cause
				if tc.state == "suspended" {
					fake.actor.State = "ACTOR_STATE_SUSPENDED"
				}
			case "transitioning Actor":
				fake.templateError, fake.actor.State = ateapi.ErrNotFound, "ACTOR_STATE_RESUMING"
			case "cleanup unauthenticated":
				fake.templateError, fake.actorError = ateapi.ErrNotFound, tc.cause
			case "UID drift":
				fake.actor.UID = "replacement"
			case "swap disabled":
				fake.disabled = true
			default:
				must(env.db.SetConfigDrainPhase(ctx, lease, "preparing"))
				must(env.db.SetConfigDrainPhase(ctx, lease, "prepared"))
				if strings.HasPrefix(tc.name, "retry update") {
					fake.updateError = tc.cause
					fake.afterUpdate = func() {
						switch tc.name {
						case "retry update on running old template":
							fake.actor.State = "ACTOR_STATE_RUNNING"
						case "retry update with unconfirmed template":
							fake.actor.TemplateName = "another-template"
						case "retry update with replaced Actor":
							fake.actor.UID = "replacement"
						case "retry update with missing Actor":
							fake.actorError = ateapi.ErrNotFound
						case "retry update with transitioning Actor":
							fake.actor.State = "ACTOR_STATE_RESUMING"
						case "retry update with failed resume":
							fake.resumeError = ateapi.ErrUnavailable
						case "retry update with failed probe":
							probe.err = ateapi.ErrUnauthenticated
						}
					}
				}
				switch tc.name {
				case "rejected update":
					fake.updateError = tc.cause
				case "lost update response":
					fake.updateError, fake.updateDespiteError = tc.cause, true
				case "resume timeout":
					fake.resumeError = tc.cause
				case "probe timeout":
					probe.err = tc.cause
				case "gate lost":
					probe.binding.ConfigGate = domain.BindingConfigGate{}
				case "harness drift":
					probe.binding.HarnessID = "replacement"
				case "updated Actor lookup unauthenticated", "updated cleanup unauthenticated", "updated Actor gone", "updated Actor replaced":
					must(env.db.SetConfigSwitchVolumePhase(ctx, lease, "updating"))
					must(env.db.SetConfigSwitchVolumePhase(ctx, lease, "updated"))
					fake.actor.State, fake.actor.TemplateName = "ACTOR_STATE_SUSPENDED", template
					fake.actorError = tc.cause
					if tc.name == "updated cleanup unauthenticated" {
						fake.templateError = ateapi.ErrNotFound
					}
					if tc.name == "updated Actor replaced" {
						fake.actor.UID = "replacement"
					}
				}
			}
			err = p.ApplyConfigSwitch(ctx, env.db, b, lease)
			if err == nil || tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Fatalf("ApplyConfigSwitch error = %v, want %v", err, tc.cause)
			}
			got := env.aggregateRecord(t, b.AgentID, b.AggregateID)
			a, err = env.db.EnsureActorConfigAssignment(ctx, key)
			must(err)
			wantMounted := []string{oldRevision}
			if tc.name == "UID drift" || tc.name == "updated Actor gone" || tc.name == "updated Actor replaced" {
				wantMounted = nil
			}
			if got.State != tc.state || a.Status != tc.status || (got.LeaseOwner != nil) != (tc.phase != "") ||
				(a.RetryAt != nil) != (tc.status == store.AssignmentRetryWait) || !slices.Equal(a.MountedDigests, wantMounted) {
				t.Fatalf("aggregate=%+v assignment=%+v", got, a)
			}
			if a.RetryAt != nil && !a.RetryAt.After(a.UpdatedAt) {
				t.Fatalf("retry was not backed off: %+v", a)
			}
			if tc.name == "busy" {
				env.exec(t, "UPDATE vela.actor_config_assignments SET retry_at=clock_timestamp() WHERE binding_id=$1", b.ID)
				a, err := env.db.ClaimActorConfigAssignment(ctx, key, "retry", time.Minute)
				must(err)
				retry := store.AssignmentLease{AssignmentKey: key, Owner: "retry", Epoch: a.FenceEpoch}
				epoch, err := env.db.ConfigPlanEpoch(ctx, b)
				must(err)
				must(env.db.SaveConfigPlan(ctx, retry, rev.Digest, []string{rev.Digest}, store.AssignmentPending, "", version, epoch))
				next, err := env.db.ClaimConfigSwitch(ctx, b, retry, epoch, time.Minute, target)
				must(err)
				var created, deadline time.Time
				must(env.execQueryRow(t, `UPDATE vela.agent_requests SET created_at=clock_timestamp()-interval '598.2 seconds'
WHERE id=$1 RETURNING created_at`, remaining).Scan(&created))
				must(p.ApplyConfigSwitch(ctx, env.db, b, next))
				a, err = env.db.EnsureActorConfigAssignment(ctx, key)
				must(err)
				must(env.execQueryRow(t, "SELECT config_busy_until FROM vela.aggregate_bindings WHERE active_binding_id=$1", b.ID).Scan(&deadline))
				if a.BusyWindowSeconds != 2 || !deadline.Equal(created.Add(domain.ConfigWaitLimit)) {
					t.Fatalf("second busy window did not double and honor Q12: seconds=%d deadline=%v", a.BusyWindowSeconds, deadline)
				}
			}
			if strings.HasPrefix(tc.name, "retry update on") {
				wantResumes := 0
				if tc.name == "retry update on suspended old template" {
					wantResumes = 1
				}
				if fake.resumes != wantResumes || probe.calls != 1 || fake.updates != 1 ||
					a.DerivedTemplate == nil || *a.DerivedTemplate != oldTemplate || a.CompositeDigest == nil || *a.CompositeDigest != oldComposite {
					t.Fatalf("recovery resumes=%d probes=%d updates=%d assignment=%+v", fake.resumes, probe.calls, fake.updates, a)
				}
			}
			if tc.phase != "" {
				phase, err := env.db.ConfigSwitchPhase(ctx, lease, false)
				must(err)
				if phase != tc.phase {
					t.Fatalf("retained phase = %q, want %q", phase, tc.phase)
				}
			}
			if tc.name == "retry update with failed probe" {
				var logs bytes.Buffer
				r := worker.ConfigReconciler{Store: env.db, Switch: p, Logger: slog.New(slog.NewTextHandler(&logs, nil)), CheckTemplate: p.ConfigTemplateCompatible}
				recover := func() {
					t.Helper()
					env.exec(t, "UPDATE vela.aggregate_bindings SET lease_expires_at=clock_timestamp() WHERE active_binding_id=$1", b.ID)
					must(r.Reconcile(ctx))
				}
				const alert = "config switch takeover threshold reached"
				for range 4 {
					recover()
				}
				if strings.Contains(logs.String(), alert) {
					t.Fatalf("takeover alert fired before threshold: %s", &logs)
				}
				recover()
				if !strings.Contains(logs.String(), alert) || env.aggregateRecord(t, b.AgentID, b.AggregateID).State != "config_switching" {
					t.Fatalf("unresolved switch did not alert with fence held: %s", &logs)
				}
				probe.err = nil
				recover()
				a, err = env.db.EnsureActorConfigAssignment(ctx, key)
				must(err)
				if fake.updates != 1 || fake.resumes != 1 || a.Status != store.AssignmentRetryWait ||
					env.aggregateRecord(t, b.AgentID, b.AggregateID).State != "active" {
					t.Fatalf("takeover updates=%d resumes=%d assignment=%+v", fake.updates, fake.resumes, a)
				}
			}
			if tc.name == "lost update response" {
				env.exec(t, "UPDATE vela.aggregate_bindings SET lease_expires_at=clock_timestamp() WHERE active_binding_id=$1", b.ID)
				var workers sync.WaitGroup
				for range 2 {
					workers.Add(1)
					go func() {
						defer workers.Done()
						r := worker.ConfigReconciler{Store: env.db, Switch: p, Logger: env.logger, CheckTemplate: p.ConfigTemplateCompatible}
						if err := r.Reconcile(ctx); err != nil {
							t.Error(err)
						}
					}()
				}
				workers.Wait()
				a, err = env.db.EnsureActorConfigAssignment(ctx, key)
				must(err)
				if fake.updates != 1 || a.Status != store.AssignmentReady || !slices.Equal(a.MountedDigests, []string{rev.Digest}) {
					t.Fatalf("recovered updates=%d assignment=%+v", fake.updates, a)
				}
			}
		})
	}
}

type configExitATE struct {
	provision.AteAPI
	actor                                               ateapi.Actor
	template                                            *pb.ActorTemplate
	actorError, templateError, updateError, resumeError error
	afterUpdate                                         func()
	updates, resumes                                    int
	disabled, updateDespiteError                        bool
}

func (f *configExitATE) ImageVolumeSwapEnabled() bool { return !f.disabled }

func (f *configExitATE) GetActor(context.Context, string, string) (ateapi.Actor, error) {
	return f.actor, f.actorError
}

func (f *configExitATE) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	if f.template != nil {
		return f.template, f.templateError
	}
	return &pb.ActorTemplate{Metadata: &pb.ResourceMetadata{Atespace: space, Name: name, Uid: "base-uid", Version: 1},
		Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: "placeholder"}}},
		Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
			{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
		}}}}, nil
}

func (f *configExitATE) CreateActorTemplate(_ context.Context, t *pb.ActorTemplate) (*pb.ActorTemplate, error) {
	f.template = t
	return t, nil
}

func (f *configExitATE) SuspendActorForConfigSwitch(context.Context, string, string, string, func(context.Context) error) (*pb.Actor, *pb.Snapshot, error) {
	f.actor.State = "ACTOR_STATE_SUSPENDED"
	return nil, nil, nil
}

func (f *configExitATE) UpdateActorConfigImage(_ context.Context, _, _, _, name string, _ func(context.Context) error) (ateapi.Actor, error) {
	if f.actor.TemplateName == name {
		return ateapi.Actor{}, fmt.Errorf("%w: template change is not limited to the config image reference", ateapi.ErrConfigUpdateRejected)
	}
	f.updates++
	if f.updateError == nil || f.updateDespiteError {
		f.actor.TemplateName = name
	}
	if f.afterUpdate != nil {
		f.afterUpdate()
	}
	return f.actor, f.updateError
}

func (f *configExitATE) ResumeActor(context.Context, string, string) (ateapi.Actor, bool, error) {
	f.resumes++
	if f.resumeError == nil {
		f.actor.State = "ACTOR_STATE_RUNNING"
	}
	return f.actor, true, f.resumeError
}

type configExitProbe struct {
	binding domain.Binding
	err     error
	calls   int
}

func (p *configExitProbe) Probe(context.Context, domain.Registration) (domain.Binding, error) {
	p.calls++
	return p.binding, p.err
}
