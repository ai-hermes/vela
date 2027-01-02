package provision

import (
	"context"
	"errors"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

var ErrSharedConfigBaseDrift = errors.New("shared config base template drift")

type SharedConfigSource struct {
	Template  *pb.ActorTemplate
	Gate      domain.BindingConfigGate
	Suspended bool
}

// ProbeSharedConfig checks the actual Actor template before measuring the pinned
// runtime. A suspended Actor can only use a previous runtime observation.
func (p *Provisioner) ProbeSharedConfig(ctx context.Context, b domain.Binding) (SharedConfigSource, error) {
	var source SharedConfigSource
	profile := p.Profiles[b.ClusterID]
	if b.AggregateID != "" || profile.SubstrateVersion != domain.ConfigImageVolumeVersion {
		return source, nil
	}
	client, err := p.ateFor(profile)
	if err != nil {
		return source, err
	}
	templates, ok := client.(TemplateAPI)
	if !ok || !templates.ImageVolumeSwapEnabled() {
		return source, nil
	}
	current, err := client.GetActor(ctx, b.Atespace, b.ActorName)
	if err != nil {
		return source, err
	}
	if current.UID != b.ActorUID {
		return source, actor.ErrPinnedIdentityMismatch
	}
	source.Suspended = current.State == sharedActorSuspended
	if current.State != sharedActorRunning && !source.Suspended {
		return source, nil
	}
	incompatible := domain.BindingConfigGate{SubstrateVersion: profile.SubstrateVersion, MeasuredAt: p.now()}
	if current.TemplateName == "" || current.TemplateAtespace != b.Atespace {
		source.Gate = incompatible
		return source, nil
	}
	template, err := templates.GetActorTemplate(ctx, current.TemplateAtespace, current.TemplateName)
	if err != nil {
		return source, err
	}
	if _, err := configImageVolume(template, "runtime"); err != nil {
		source.Gate = incompatible
		return source, nil
	}
	source.Template = template
	if source.Suspended {
		return source, nil
	}
	source.Gate, err = p.probeSharedConfigWithoutWake(ctx, b)
	return source, err
}

func (p *Provisioner) probeSharedConfigWithoutWake(ctx context.Context, b domain.Binding) (domain.BindingConfigGate, error) {
	prober, ok := p.Prober.(interface {
		ProbeConfigWithoutWake(context.Context, domain.Binding, string) (domain.BindingConfigGate, error)
	})
	if !ok {
		return domain.BindingConfigGate{}, errors.New("shared config capability probe unavailable")
	}
	adapter, err := p.HarnessAdapter(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return domain.BindingConfigGate{}, err
	}
	if err := actor.CheckLease(ctx); err != nil {
		return domain.BindingConfigGate{}, err
	}
	return prober.ProbeConfigWithoutWake(ctx, b, adapter)
}

func (p *Provisioner) SharedConfigSwitchTarget(ctx context.Context, b domain.Binding, a store.ActorConfigAssignment,
	source *pb.ActorTemplate, image string, desired []string) (store.SharedConfigSwitchTarget, error) {
	var target store.SharedConfigSwitchTarget
	client, err := p.ateFor(p.Profiles[b.ClusterID])
	if err != nil {
		return target, err
	}
	templates, ok := client.(TemplateAPI)
	if !ok || !templates.ImageVolumeSwapEnabled() {
		return target, ateapi.ErrImageVolumeSwapDisabled
	}
	base := source
	if a.BaseTemplate != nil {
		base, err = templates.GetActorTemplate(ctx, b.Atespace, *a.BaseTemplate)
		if errors.Is(err, ateapi.ErrNotFound) {
			return target, ErrSharedConfigBaseDrift
		}
		if err != nil {
			return target, err
		}
	}
	meta := base.GetMetadata()
	previous := source.GetMetadata()
	if meta.GetAtespace() != b.Atespace || meta.GetName() == "" ||
		(a.DerivedTemplate != nil && previous.GetName() != *a.DerivedTemplate) {
		return target, ErrSharedConfigBaseDrift
	}
	derived, err := deriveConfigTemplate(base, "runtime", image)
	if errors.Is(err, ErrConfigTemplateIneligible) {
		return target, ErrSharedConfigBaseDrift
	}
	if err != nil {
		return target, err
	}
	if !ateapi.OnlyConfigImageChanged(source, derived) {
		return target, ErrSharedConfigBaseDrift
	}
	if err := ensureDerivedConfigTemplate(ctx, templates, b.Atespace, derived); err != nil {
		return target, err
	}
	return store.SharedConfigSwitchTarget{
		PreviousAtespace: previous.GetAtespace(), PreviousTemplate: previous.GetName(),
		Mount: store.VerifiedConfigMount{TemplateName: derived.GetMetadata().GetName(), ImageReference: image,
			Digests: desired, BaseTemplate: meta.GetName(), BaseUID: meta.GetUid(), BaseVersion: meta.GetVersion()},
	}, nil
}
