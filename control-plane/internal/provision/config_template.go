package provision

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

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

// ResolveConfigTemplate returns the template name for a new Actor and the base
// identity to persist. An empty bundle image means there is no active bundle.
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
	name := derived.Metadata.Name
	created, err := client.CreateActorTemplate(ctx, derived)
	if errors.Is(err, ateapi.ErrAlreadyExists) {
		created, err = client.GetActorTemplate(ctx, space, name)
	}
	if err != nil {
		return "", nil, err
	}
	if created.GetMetadata().GetName() != name || created.GetMetadata().GetAtespace() != space || !ateapi.SameTemplateSpec(derived, created) {
		return "", nil, fmt.Errorf("config template %q differs from the derived specification", name)
	}
	return name, base.GetMetadata(), nil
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
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%s", meta.GetName(), meta.GetUid(), meta.GetVersion(), image.Digest)))
	derived.Metadata = &pb.ResourceMetadata{Atespace: meta.GetAtespace(), Name: fmt.Sprintf("vela-config-%x", sum[:25])}
	derived.Status = nil
	if derived.SnapshotConfig == nil {
		derived.SnapshotConfig = &pb.SnapshotConfig{}
	}
	if derived.SnapshotConfig.GoldenSnapshotConfig == nil {
		derived.SnapshotConfig.GoldenSnapshotConfig = &pb.GoldenSnapshotConfig{}
	}
	derived.SnapshotConfig.GoldenSnapshotConfig.Mode = pb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED
	derived.GoldenEgressPolicy = nil // Substrate forbids this policy when golden snapshots are disabled.
	for _, volume := range derived.Volumes {
		if volume.GetName() == ateapi.ConfigVolumeName {
			return nil, fmt.Errorf("base template already declares %q", ateapi.ConfigVolumeName)
		}
	}
	for _, container := range derived.Containers {
		if container.GetName() == containerName {
			if err := addConfigMount(derived, container, bundleImage); err != nil {
				return nil, err
			}
			return derived, nil
		}
	}
	return nil, fmt.Errorf("runtime container %q not found in base template", containerName)
}

func addConfigMount(template *pb.ActorTemplate, container *pb.Container, image string) error {
	const envName = "VELA_CONFIG_DIR"
	dir := "/run/vela/config"
	var configEnv *pb.EnvVar
	for _, env := range container.Env {
		if env.GetName() == envName {
			configEnv = env
			if env.Value != "" {
				dir = env.Value
			}
			break
		}
	}
	if !strings.HasPrefix(dir, "/") || path.Clean(dir) != dir || dir == "/" {
		return fmt.Errorf("invalid %s mount path", envName)
	}
	for _, mount := range container.VolumeMounts {
		p := mount.GetMountPath()
		if p == dir || strings.HasPrefix(p, dir+"/") || strings.HasPrefix(dir, p+"/") {
			return fmt.Errorf("config mount overlaps base mount %q", p)
		}
	}
	if configEnv == nil {
		container.Env = append(container.Env, &pb.EnvVar{Name: envName, Value: dir})
	} else {
		configEnv.Value = dir
	}
	container.VolumeMounts = append(container.VolumeMounts, &pb.VolumeMount{Name: ateapi.ConfigVolumeName, MountPath: dir})
	template.Volumes = append(template.Volumes, &pb.Volume{Name: ateapi.ConfigVolumeName, Image: &pb.ImageVolumeSource{Reference: image}})
	return nil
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
