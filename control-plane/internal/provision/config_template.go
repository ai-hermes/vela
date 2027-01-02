package provision

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"google.golang.org/protobuf/proto"
)

type TemplateAPI interface {
	ImageVolumeSwapEnabled() bool
	GetActorTemplate(context.Context, string, string) (*pb.ActorTemplate, error)
	CreateActorTemplate(context.Context, *pb.ActorTemplate) (*pb.ActorTemplate, error)
}

var ErrConfigTemplateIneligible = errors.New("actor template has no compatible config volume")

// ResolveConfigTemplate returns a template for repointing an eligible Actor and
// the base identity to persist. An empty bundle image means there is no active bundle.
func ResolveConfigTemplate(ctx context.Context, client TemplateAPI, space, baseName, containerName, bundleImage string, optedIn bool) (string, *pb.ResourceMetadata, error) {
	if !optedIn || bundleImage == "" || !client.ImageVolumeSwapEnabled() {
		return baseName, nil, nil
	}
	base, err := client.GetActorTemplate(ctx, space, baseName)
	if err != nil {
		return "", nil, err
	}
	derived, err := deriveConfigTemplate(base, containerName, bundleImage)
	if err != nil {
		return "", nil, err
	}
	if err := ensureDerivedConfigTemplate(ctx, client, space, derived); err != nil {
		return "", nil, err
	}
	return derived.Metadata.Name, base.GetMetadata(), nil
}

func ensureDerivedConfigTemplate(ctx context.Context, client TemplateAPI, space string, derived *pb.ActorTemplate) error {
	name := derived.Metadata.Name
	created, err := client.CreateActorTemplate(ctx, derived)
	if errors.Is(err, ateapi.ErrAlreadyExists) {
		created, err = client.GetActorTemplate(ctx, space, name)
	}
	if err != nil {
		return err
	}
	if created.GetMetadata().GetName() != name || created.GetMetadata().GetAtespace() != space || !ateapi.SameTemplateSpec(derived, created) {
		return fmt.Errorf("config template %q differs from the derived specification", name)
	}
	return nil
}

func BaseTemplateStale(pinned, current *pb.ResourceMetadata) bool {
	return current == nil || pinned == nil || pinned.GetAtespace() != current.GetAtespace() ||
		pinned.GetName() != current.GetName() || pinned.GetUid() != current.GetUid() || pinned.GetVersion() != current.GetVersion()
}

func deriveConfigTemplate(base *pb.ActorTemplate, containerName, bundleImage string) (*pb.ActorTemplate, error) {
	image, err := domain.ParseSkillImage(bundleImage)
	if err != nil {
		return nil, fmt.Errorf("invalid config bundle image: %w", err)
	}
	meta := base.GetMetadata()
	derived := proto.CloneOf(base)
	volume, err := configImageVolume(derived, containerName)
	if err != nil {
		return nil, err
	}
	derived.Metadata = &pb.ResourceMetadata{Atespace: meta.GetAtespace(), Name: configTemplateName(meta.GetName(), meta.GetUid(), meta.GetVersion(), image.Digest)}
	derived.Status = nil
	volume.Reference = bundleImage
	return derived, nil
}

func configTemplateName(base, uid string, version int64, digest string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%s", base, uid, version, digest)))
	return fmt.Sprintf("vela-config-%x", sum[:25])
}

func configImageVolume(template *pb.ActorTemplate, containerName string) (*pb.ImageVolumeSource, error) {
	var image *pb.ImageVolumeSource
	for _, volume := range template.GetVolumes() {
		if volume.GetName() != ateapi.ConfigVolumeName {
			continue
		}
		if image != nil || volume.GetImage().GetReference() == "" {
			return nil, ErrConfigTemplateIneligible
		}
		image = volume.GetImage()
	}
	if image == nil {
		return nil, ErrConfigTemplateIneligible
	}
	for _, container := range template.GetContainers() {
		if container.GetName() != containerName {
			continue
		}
		dir := "/run/vela/config"
		for _, env := range container.GetEnv() {
			if env.GetName() == "VELA_CONFIG_DIR" && env.GetValue() != "" {
				dir = env.GetValue()
				break
			}
		}
		var count int
		for _, mount := range container.GetVolumeMounts() {
			if mount.GetName() == ateapi.ConfigVolumeName {
				if mount.GetMountPath() != dir {
					return nil, ErrConfigTemplateIneligible
				}
				count++
			}
		}
		if count == 1 {
			return image, nil
		}
		break
	}
	return nil, ErrConfigTemplateIneligible
}

// configGateForActor combines the runtime probe with the actual template
// returned by Substrate, which can differ from the profile's base template.
func configGateForActor(ctx context.Context, client AteAPI, resumed ateapi.Actor, gate domain.BindingConfigGate) (domain.BindingConfigGate, error) {
	if gate.AllowsMaterialization(gate.SubstrateVersion) {
		compatible, err := actorConfigTemplateCompatible(ctx, client, resumed)
		if err != nil {
			return domain.BindingConfigGate{}, err
		}
		if compatible {
			return gate, nil
		}
	}
	// Keep the observation time so a newly ineligible probe can revoke an
	// older verify gate. The store only inserts gates for eligible actors.
	gate.Mode = ""
	return gate, nil
}

func actorConfigTemplateCompatible(ctx context.Context, client AteAPI, current ateapi.Actor) (bool, error) {
	if current.TemplateAtespace == "" || current.TemplateName == "" {
		return false, nil
	}
	reader, ok := client.(interface {
		GetActorTemplate(context.Context, string, string) (*pb.ActorTemplate, error)
	})
	if !ok {
		return false, errors.New("ate-api client cannot read the Actor template")
	}
	if err := actor.CheckLease(ctx); err != nil {
		return false, err
	}
	template, err := reader.GetActorTemplate(ctx, current.TemplateAtespace, current.TemplateName)
	if err != nil {
		return false, fmt.Errorf("load Actor's config template: %w", err)
	}
	_, err = configImageVolume(template, "runtime")
	return err == nil, nil
}

// ConfigTemplateCompatible checks the actual pinned Actor using only Substrate
// metadata, so a suspended Actor does not wake during configuration planning.
func (p *Provisioner) ConfigTemplateCompatible(ctx context.Context, b domain.Binding) (bool, error) {
	client, err := p.ateFor(p.Profiles[b.ClusterID])
	if err != nil {
		return false, err
	}
	current, err := client.GetActor(ctx, b.Atespace, b.ActorName)
	if err != nil {
		return false, fmt.Errorf("inspect Actor for config eligibility: %w", err)
	}
	if current.UID != b.ActorUID {
		return false, fmt.Errorf("Actor UID changed during config eligibility check: %w", domain.ErrAggregateStateChanged)
	}
	return actorConfigTemplateCompatible(ctx, client, current)
}

func (p *Provisioner) observeConfigGate(ctx context.Context, client AteAPI, resumed ateapi.Actor, binding domain.Binding, measured domain.BindingConfigGate, state, owner string, epoch int64) error {
	if measured.MeasuredAt.IsZero() {
		return nil
	}
	gate, err := configGateForActor(ctx, client, resumed, measured)
	if err != nil {
		return err
	}
	return p.Store.ObserveConfigGateUnderLease(ctx, binding, gate, domain.AggregateLease{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: binding.AggregateID,
		BindingID: &binding.ID, State: state, Owner: owner, Epoch: epoch,
	})
}

func (p *Provisioner) ConfigBaseStale(ctx context.Context, b domain.Binding, assignment store.ActorConfigAssignment) (bool, error) {
	agent, err := p.Store.GetAgent(ctx, b.TenantID, b.AgentID)
	if err != nil {
		return false, err
	}
	profile := p.Profiles[b.ClusterID]
	client, err := p.ateFor(profile)
	if err != nil {
		return false, err
	}
	templates, ok := client.(TemplateAPI)
	if !ok {
		return false, errors.New("ate-api client cannot read templates")
	}
	name := profile.AdapterTemplate(agent.HarnessAdapter)
	template, err := templates.GetActorTemplate(ctx, b.Atespace, name)
	if errors.Is(err, ateapi.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	pinned := &pb.ResourceMetadata{Atespace: b.Atespace, Name: name, Uid: *assignment.BaseUID}
	if assignment.BaseTemplate != nil {
		pinned.Name = *assignment.BaseTemplate
	}
	if assignment.BaseVersion != nil {
		pinned.Version, _ = strconv.ParseInt(*assignment.BaseVersion, 10, 64)
	}
	return BaseTemplateStale(pinned, template.GetMetadata()), nil
}
