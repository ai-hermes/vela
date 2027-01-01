//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/provision"
	"github.com/google/uuid"
)

type configGateAte struct {
	provision.AteAPI
	template *pb.ActorTemplate
	readErr  error
	reads    int
}

func (a *configGateAte) ResumeActor(ctx context.Context, atespace, name string) (ateapi.Actor, bool, error) {
	current, resumed, err := a.AteAPI.ResumeActor(ctx, atespace, name)
	current.TemplateAtespace, current.TemplateName = atespace, "actual-template"
	return current, resumed, err
}

func (a *configGateAte) GetActorTemplate(_ context.Context, space, name string) (*pb.ActorTemplate, error) {
	a.reads++
	if space != "test" || name != "actual-template" {
		return nil, fmt.Errorf("looked up %s/%s instead of the Actor's template", space, name)
	}
	return a.template, a.readErr
}

type configGateProber struct {
	provision.Prober
	mode, version string
}

func (p configGateProber) Probe(ctx context.Context, reg domain.Registration) (domain.Binding, error) {
	binding, err := p.Prober.Probe(ctx, reg)
	binding.ConfigGate = domain.BindingConfigGate{Mode: p.mode, SubstrateVersion: p.version, MeasuredAt: time.Now()}
	return binding, err
}

func TestDedicatedConfigGateRequiresActualCompatibleTemplate(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "config-gate")
	revision := createPinTestRevision(t, ctx, env.db, agent.Agent.ID, "rev-gate")
	if _, err := env.db.ActivateConfigRevision(ctx, "integration", agent.Agent.ID, revision.RevisionID, "admin", nil); err != nil {
		t.Fatal(err)
	}
	prober := env.provisioner.Prober
	ate := &configGateAte{AteAPI: env.ate}
	env.provisioner.Ate = ate
	fork := domain.ConfigImageVolumeVersion
	compatible := &pb.ActorTemplate{
		Containers: []*pb.Container{{Name: "runtime", VolumeMounts: []*pb.VolumeMount{
			{Name: ateapi.ConfigVolumeName, MountPath: "/run/vela/config"},
		}}},
		Volumes: []*pb.Volume{{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: "placeholder"}}},
	}
	var eligibleBinding uuid.UUID
	conn := openPhase2Conn(t, env)
	defer conn.Close(ctx)
	for _, tc := range []struct {
		aggregate, mode, version string
		template                 *pb.ActorTemplate
		wantGate, wantLookup     bool
	}{
		{"eligible", "verify", fork, compatible, true, true},
		{"legacy", "verify", fork, &pb.ActorTemplate{}, false, true},
		{"echo", "echo", fork, compatible, false, false},
		{"unsupported", "verify", "v1.1.0", compatible, false, false},
	} {
		t.Run(tc.aggregate, func(t *testing.T) {
			env.provisioner.Prober = configGateProber{prober, tc.mode, tc.version}
			ate.template, ate.reads = tc.template, 0
			bindingID, err := env.provisioner.EnsureAggregateBinding(ctx, "integration", agent.Agent.ID, tc.aggregate)
			if err != nil {
				t.Fatal(err)
			}
			request := env.createRequest(t, agent, "request-"+tc.aggregate, tc.aggregate)
			var exists bool
			if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT FROM vela.binding_config_gates WHERE binding_id = $1)`, bindingID).Scan(&exists); err != nil {
				t.Fatal(err)
			}
			if exists != tc.wantGate || (ate.reads == 1) != tc.wantLookup {
				t.Fatalf("gate present=%t, Actor template reads=%d", exists, ate.reads)
			}
			pin, err := env.db.GetRequestConfigPin(ctx, request.ID)
			if err != nil || (pin != nil) != tc.wantGate {
				t.Fatalf("pin=%+v err=%v", pin, err)
			}
			if tc.wantGate {
				eligibleBinding = bindingID
				assertConfigPin(t, ctx, env.db, request.ID, revision)
			}
		})
	}
	candidates, err := env.db.ListConfigReconcileBindings(ctx, uuid.Nil, 10)
	if err != nil || !slices.Equal(candidates, []uuid.UUID{eligibleBinding}) {
		t.Fatalf("config reconcile candidates=%v err=%v", candidates, err)
	}
}

func TestConfigGateWriteRejectsStaleAggregateLease(t *testing.T) {
	env := newPhase2Env(t, 0)
	agent := env.registerDedicated(t, "gate-lease")
	_, binding := dispatchClaimRequest(t, env, agent, "gate-lease")
	lease, err := env.db.ClaimRecoverySwitch(env.ctx, binding, "owner", time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	witness := domain.AggregateLease{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: binding.AggregateID,
		BindingID: &binding.ID, State: "config_switching", Owner: lease.Owner, Epoch: lease.Epoch - 1,
	}
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: time.Now()}
	if err := env.db.ObserveConfigGateUnderLease(env.ctx, binding, gate, witness); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("stale lease write: %v", err)
	}
	persisted, err := env.db.GetBindingConfigGate(env.ctx, binding.ID)
	if err != nil || !persisted.MeasuredAt.IsZero() {
		t.Fatalf("persisted config gate=%+v err=%v", persisted, err)
	}
	witness.Epoch = lease.Epoch
	if err := env.db.ObserveConfigGateUnderLease(env.ctx, binding, gate, witness); err != nil {
		t.Fatal(err)
	}
	ineligible := gate
	ineligible.Mode = ""
	ineligible.MeasuredAt = gate.MeasuredAt.Add(time.Second)
	if err := env.db.ObserveConfigGateUnderLease(env.ctx, binding, ineligible, witness); err != nil {
		t.Fatal(err)
	}
	if err := env.db.ObserveConfigGateUnderLease(env.ctx, binding, gate, witness); err != nil {
		t.Fatal(err)
	}
	persisted, err = env.db.GetBindingConfigGate(env.ctx, binding.ID)
	if err != nil || persisted.Mode != "" || !persisted.MeasuredAt.After(gate.MeasuredAt) {
		t.Fatalf("out-of-order observation restored gate=%+v err=%v", persisted, err)
	}
}

func TestDedicatedResumeConfigGateFailureReleasesLease(t *testing.T) {
	env := newPhase2Env(t, 0)
	ctx := env.ctx
	agent := env.registerDedicated(t, "gate-resume")
	bindingID, err := env.provisioner.EnsureAggregateBinding(ctx, "integration", agent.Agent.ID, "default")
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := env.db.SuspendAggregateBinding(ctx, "integration", agent.Agent.ID, "default", bindingID); err != nil || rows != 1 {
		t.Fatalf("suspend aggregate: rows=%d err=%v", rows, err)
	}

	failure := errors.New("template read unavailable")
	ate := &configGateAte{AteAPI: env.ate, template: &pb.ActorTemplate{}, readErr: failure}
	env.provisioner.Ate = ate
	env.provisioner.Prober = configGateProber{env.provisioner.Prober, "verify", domain.ConfigImageVolumeVersion}

	err = env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default")
	if !errors.Is(err, provision.ErrProvisionFailed) || !errors.Is(err, failure) {
		t.Fatalf("resume error = %v", err)
	}
	record := env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "suspended" || record.LeaseOwner != nil || record.LeaseExpiresAt != nil {
		t.Fatalf("failed resume retained the lease: %+v", record)
	}
	if record.LastError == nil || !strings.Contains(*record.LastError, failure.Error()) {
		t.Fatalf("resume failure was not recorded: %+v", record.LastError)
	}

	ate.readErr = nil
	if err := env.provisioner.ResumeAggregate(ctx, "integration", agent.Agent.ID, "default"); err != nil {
		t.Fatalf("retry resume after fixing template lookup: %v", err)
	}
	record = env.aggregateRecord(t, agent.Agent.ID, "default")
	if record.State != "active" || record.ActiveBindingID == nil || *record.ActiveBindingID != bindingID || ate.reads != 2 {
		t.Fatalf("retry did not resume the same binding: record=%+v template reads=%d", record, ate.reads)
	}
}
