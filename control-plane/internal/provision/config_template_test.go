package provision

import (
	"errors"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const testConfigBundleImage = "registry.test/tenant/bundle@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

const nodeTemplate = "../../../runtime/deploy/substrate/actor-template.json"

func readConfigTemplate(t *testing.T, file string) *pb.ActorTemplate {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var template pb.ActorTemplate
	if err := protojson.Unmarshal(data, &template); err != nil {
		t.Fatal(err)
	}
	return &template
}

func TestDerivedConfigTemplatePreservesForkFields(t *testing.T) {
	base := readConfigTemplate(t, nodeTemplate)
	base.Metadata.Name = strings.Repeat("a", 63)
	base.Metadata.Uid, base.Metadata.Version = "uid", 1
	system := base.Volumes[0].SystemInfo
	unknown := protowire.AppendString(protowire.AppendTag(nil, 99, protowire.BytesType), "future field")
	system.ProtoReflect().SetUnknown(unknown)
	system.DataSources = []*pb.SystemInfoDataSource{{ActorMetadata: &pb.ActorMetadataDataSource{
		Items: []*pb.ActorMetadataItem{{Field: 4, Path: "activation-uid"}}, // Fork's ACTIVATION_UID.
	}}}
	derived, err := deriveConfigTemplate(base, "runtime", testConfigBundleImage)
	if err != nil {
		t.Fatal(err)
	}
	name := derived.GetMetadata().GetName()
	if again, err := deriveConfigTemplate(base, "runtime", testConfigBundleImage); err != nil || again.GetMetadata().GetName() != name ||
		!regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`).MatchString(name) {
		t.Fatalf("derived name is invalid or unstable: %q, %v", name, err)
	}
	wire, err := proto.Marshal(&pb.CreateActorTemplateRequest{ActorTemplate: derived})
	if err != nil {
		t.Fatal(err)
	}
	var got pb.CreateActorTemplateRequest
	if err := proto.Unmarshal(wire, &got); err != nil {
		t.Fatal(err)
	}
	created := got.GetActorTemplate()
	roundTrip := created.Volumes[0].SystemInfo
	if !proto.Equal(roundTrip, system) {
		t.Fatalf("round trip changed system-info fields: %v", roundTrip)
	}
	if created.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() != pb.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED ||
		created.GetGoldenEgressPolicy() != nil {
		t.Fatalf("golden snapshots must be disabled and golden egress cleared: %v", created)
	}
}

func TestStockConfigTemplatesOnlyReplacePlaceholderReference(t *testing.T) {
	for _, file := range []string{nodeTemplate, "../../../sdk/python/deploy/substrate/actor-template.json"} {
		t.Run(file, func(t *testing.T) {
			base := readConfigTemplate(t, file)
			base.Metadata.Uid, base.Metadata.Version = "uid", 1
			const placeholder = "<CONFIG_PLACEHOLDER_IMAGE>@<CONFIG_PLACEHOLDER_IMAGE_DIGEST>"
			runtime := base.GetContainers()[0]
			usesConfigDir := slices.ContainsFunc(runtime.GetEnv(), func(env *pb.EnvVar) bool {
				return env.GetName() == "VELA_CONFIG_DIR" && env.GetValue() == "/run/vela/config"
			})
			if len(base.GetVolumes()) != 2 || len(runtime.GetVolumeMounts()) != 2 ||
				!usesConfigDir ||
				runtime.GetVolumeMounts()[1].GetName() != ateapi.ConfigVolumeName ||
				runtime.GetVolumeMounts()[1].GetMountPath() != "/run/vela/config" ||
				base.GetVolumes()[1].GetName() != ateapi.ConfigVolumeName ||
				base.GetVolumes()[1].GetImage().GetReference() != placeholder {
				t.Fatal("expected one stock config image volume and mount")
			}
			derived, err := deriveConfigTemplate(base, runtime.GetName(), testConfigBundleImage)
			if err != nil {
				t.Fatal(err)
			}
			if base.GetVolumes()[1].GetImage().GetReference() != placeholder {
				t.Fatal("derivation mutated the base template")
			}
			expected := proto.CloneOf(base)
			expected.Volumes[1].Image.Reference = testConfigBundleImage
			if !ateapi.SameTemplateSpec(expected, derived) {
				t.Fatal("derivation changed more than the config image reference")
			}
		})
	}
}

func TestIneligibleConfigTemplates(t *testing.T) {
	for name, change := range map[string]func(*pb.ActorTemplate){
		"legacy volume absent": func(base *pb.ActorTemplate) { base.Volumes = base.Volumes[:1] },
		"mount absent": func(base *pb.ActorTemplate) {
			base.Containers[0].VolumeMounts = base.Containers[0].VolumeMounts[:1]
		},
		"mount path mismatch": func(base *pb.ActorTemplate) {
			base.Containers[0].VolumeMounts[1].MountPath = "/wrong"
		},
	} {
		t.Run(name, func(t *testing.T) {
			base := readConfigTemplate(t, nodeTemplate)
			change(base)
			if _, err := deriveConfigTemplate(base, "runtime", testConfigBundleImage); !errors.Is(err, ErrConfigTemplateIneligible) {
				t.Fatalf("derive incompatible template: %v", err)
			}
		})
	}
}
