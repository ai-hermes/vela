package provision

import (
	"context"
	"fmt"
	"strconv"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func (p *Provisioner) ConfigSwitchTarget(ctx context.Context, b domain.Binding, image string) (store.VerifiedConfigMount, error) {
	profile := p.Profiles[b.ClusterID]
	client, err := p.ateFor(profile)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	templates, ok := client.(TemplateAPI)
	if !ok || !templates.ImageVolumeSwapEnabled() {
		return store.VerifiedConfigMount{}, ateapi.ErrImageVolumeSwapDisabled
	}
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	name, base, err := ResolveConfigTemplate(ctx, templates, b.Atespace, profile.AdapterTemplate(adapter), "runtime", image, true)
	if err != nil {
		return store.VerifiedConfigMount{}, err
	}
	if base.GetName() == "" || base.GetUid() == "" || base.GetVersion() <= 0 {
		return store.VerifiedConfigMount{}, fmt.Errorf("config switch base template has no pinned identity")
	}
	return store.VerifiedConfigMount{TemplateName: name, BaseTemplate: base.GetName(), BaseUID: base.GetUid(), BaseVersion: base.GetVersion()}, nil
}

// ApplyConfigSwitch resumes from the durable phase and the Actor's actual
// template. A lost UpdateActor response must never cause a second update.
func (p *Provisioner) ApplyConfigSwitch(ctx context.Context, s *store.Store, b domain.Binding, lease store.ConfigSwitchLease) error {
	client, err := p.ateFor(p.Profiles[b.ClusterID])
	if err != nil {
		return err
	}
	lifecycle, ok := client.(interface {
		TemplateAPI
		SuspendActorForConfigSwitch(context.Context, string, string, string, func(context.Context) error) (*pb.Actor, *pb.Snapshot, error)
		UpdateActorConfigImage(context.Context, string, string, string, string, func(context.Context) error) (ateapi.Actor, error)
	})
	if !ok || !lifecycle.ImageVolumeSwapEnabled() {
		return ateapi.ErrImageVolumeSwapDisabled
	}
	check := func(ctx context.Context) error { _, err := s.ConfigSwitchPhase(ctx, lease, false); return err }
	drained := func(ctx context.Context) error { _, err := s.ConfigSwitchPhase(ctx, lease, true); return err }
	ctx = actor.WithLeaseCheck(ctx, check)
	phase, err := s.ConfigSwitchPhase(ctx, lease, false)
	if err != nil {
		return err
	}
	a, err := s.EnsureActorConfigAssignment(ctx, store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID})
	if err != nil {
		return err
	}
	if a.Status != store.AssignmentApplying || a.DerivedTemplate == nil || a.BaseTemplate == nil || a.BaseUID == nil || a.BaseVersion == nil {
		return fmt.Errorf("config switch target was not persisted")
	}
	version, err := strconv.ParseInt(*a.BaseVersion, 10, 64)
	if err != nil || version <= 0 {
		return fmt.Errorf("invalid persisted config switch base version")
	}
	if err := check(ctx); err != nil {
		return err
	}
	template, err := lifecycle.GetActorTemplate(ctx, b.Atespace, *a.DerivedTemplate)
	if err != nil {
		return err
	}
	if template.GetMetadata().GetAtespace() != b.Atespace || template.GetMetadata().GetName() != *a.DerivedTemplate {
		return domain.ErrAggregateStateChanged
	}
	volume, err := configImageVolume(template, "runtime")
	if err != nil {
		return err
	}
	image, err := domain.ParseSkillImage(volume.Reference)
	if err != nil || configTemplateName(*a.BaseTemplate, *a.BaseUID, version, image.Digest) != *a.DerivedTemplate {
		return fmt.Errorf("persisted config switch target no longer matches its image")
	}
	if err := check(ctx); err != nil {
		return err
	}
	current, err := client.GetActor(ctx, b.Atespace, b.ActorName)
	if err != nil {
		return err
	}
	if current.UID != b.ActorUID {
		return domain.ErrAggregateStateChanged
	}
	updated := current.TemplateAtespace == b.Atespace && current.TemplateName == *a.DerivedTemplate
	if phase == "updated" && !updated {
		return fmt.Errorf("Actor no longer uses the confirmed config switch template")
	}
	if !updated {
		switch phase {
		case "claimed", "preparing", "draining":
			if err := p.PrepareConfigSwitch(ctx, lease); err != nil {
				return err
			}
		case "prepared", "suspended":
		default:
			return fmt.Errorf("unexpected config switch phase %q", phase)
		}
		if _, _, err := lifecycle.SuspendActorForConfigSwitch(ctx, b.Atespace, b.ActorName, b.ActorUID, drained); err != nil {
			return err
		}
		current, err = lifecycle.UpdateActorConfigImage(ctx, b.Atespace, b.ActorName, b.ActorUID, *a.DerivedTemplate, drained)
		if err != nil {
			return err
		}
	}
	if err := s.MarkConfigSwitchUpdated(ctx, lease); err != nil {
		return err
	}
	if current.State != "ACTOR_STATE_RUNNING" {
		if err := drained(ctx); err != nil {
			return err
		}
		resumed, _, err := client.ResumeActor(ctx, b.Atespace, b.ActorName)
		if err != nil {
			return err
		}
		if resumed.UID != b.ActorUID || resumed.TemplateAtespace != b.Atespace || resumed.TemplateName != *a.DerivedTemplate {
			return domain.ErrAggregateStateChanged
		}
	}
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return err
	}
	if err := drained(ctx); err != nil {
		return err
	}
	probed, err := p.Prober.Probe(ctx, registrationFor(b, adapter))
	if err != nil {
		return err
	}
	if !probed.ConfigGate.AllowsMaterialization(p.Profiles[b.ClusterID].SubstrateVersion) {
		return fmt.Errorf("resumed Actor no longer reports config verification")
	}
	return s.FinishConfigSwitch(ctx, lease, store.VerifiedConfigMount{ActorUID: probed.ActorUID, HarnessID: probed.HarnessID,
		Digests: a.DesiredDigests, ImageReference: volume.Reference, TemplateName: *a.DerivedTemplate,
		BaseTemplate: *a.BaseTemplate, BaseUID: *a.BaseUID, BaseVersion: version})
}
