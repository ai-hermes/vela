package provision

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestRestoreConfigSwitchActor(t *testing.T) {
	const oldTemplate = "previous-template"
	version := domain.ConfigImageVolumeVersion
	binding := domain.Binding{ClusterID: "cluster", Atespace: "space", ActorUID: "pinned", HarnessID: "harness",
		ConfigGate: domain.BindingConfigGate{Mode: "verify", SubstrateVersion: version, MeasuredAt: time.Now()}}
	running := ateapi.Actor{UID: binding.ActorUID, State: "ACTOR_STATE_RUNNING", TemplateAtespace: binding.Atespace, TemplateName: oldTemplate}
	for _, tc := range []struct {
		name                         string
		change                       func(*configSwitchResumeStub, *fakeProber)
		loseLeaseAt, resumes, probes int
		wantErr                      bool
	}{
		{name: "resume and probe", resumes: 1, probes: 1},
		{name: "lease lost before resume", loseLeaseAt: 1, wantErr: true},
		{name: "lease lost before probe", loseLeaseAt: 2, resumes: 1, wantErr: true},
		{name: "resume returned new template", resumes: 1, wantErr: true,
			change: func(a *configSwitchResumeStub, _ *fakeProber) { a.resumed.TemplateName = "new-template" }},
		{name: "harness changed on probe", resumes: 1, probes: 1, wantErr: true,
			change: func(_ *configSwitchResumeStub, probe *fakeProber) { probe.binding.HarnessID = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &configSwitchResumeStub{resumed: running}
			probe := &fakeProber{binding: binding}
			p := Provisioner{Store: &fakeStore{}, Prober: probe, Profiles: map[string]actor.Profile{binding.ClusterID: {SubstrateVersion: version}}}
			if tc.change != nil {
				tc.change(client, probe)
			}
			checks := 0
			ctx := actor.WithLeaseCheck(context.Background(), func(context.Context) error {
				checks++
				if checks == tc.loseLeaseAt {
					return domain.ErrAggregateStateChanged
				}
				return nil
			})
			suspended := running
			suspended.State = "ACTOR_STATE_SUSPENDED"
			err := p.restoreConfigSwitchActor(ctx, binding, client, suspended, oldTemplate)
			if (err != nil) != tc.wantErr || (tc.loseLeaseAt != 0 && !errors.Is(err, domain.ErrAggregateStateChanged)) ||
				client.calls != tc.resumes || probe.calls != tc.probes {
				t.Fatalf("restore error=%v, resumes=%d, probes=%d", err, client.calls, probe.calls)
			}
		})
	}
}

type configSwitchResumeStub struct {
	AteAPI
	resumed ateapi.Actor
	calls   int
}

func (s *configSwitchResumeStub) ResumeActor(context.Context, string, string) (ateapi.Actor, bool, error) {
	s.calls++
	return s.resumed, true, nil
}
