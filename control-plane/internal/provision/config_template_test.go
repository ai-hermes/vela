package provision

import (
	"regexp"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const testConfigBundleImage = "registry.test/tenant/bundle@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

func TestDerivedConfigTemplatePreservesForkFields(t *testing.T) {
	base := &pb.ActorTemplate{
		Metadata:           &pb.ResourceMetadata{Atespace: "ants", Name: strings.Repeat("a", 63), Uid: "uid", Version: 1},
		Containers:         []*pb.Container{{Name: "runtime"}},
		Volumes:            []*pb.Volume{{Name: "system", SystemInfo: &pb.SystemInfoVolumeSource{}}},
		GoldenEgressPolicy: &pb.EgressPolicyTemplate{},
	}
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
	runtime := created.Containers[0]
	mount, env := runtime.VolumeMounts[0], runtime.Env[0]
	if mount.GetName() != ateapi.ConfigVolumeName || mount.GetMountPath() != "/run/vela/config" || env.GetName() != "VELA_CONFIG_DIR" ||
		env.GetValue() != mount.GetMountPath() || mount.GetName() != created.Volumes[1].GetName() ||
		created.Volumes[1].GetImage().GetReference() != testConfigBundleImage || len(base.Volumes) != 1 {
		t.Fatalf("invalid config volume, mount or env: %v, %v", mount, env)
	}
}
