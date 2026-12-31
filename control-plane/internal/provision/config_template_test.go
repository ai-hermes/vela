package provision

import (
	"bytes"
	"strings"
	"testing"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestDerivedConfigTemplatePreservesForkFields(t *testing.T) {
	base := &pb.ActorTemplate{
		Metadata:   &pb.ResourceMetadata{Atespace: "ants", Name: "base", Uid: "uid", Version: 1},
		Containers: []*pb.Container{{Name: "runtime"}},
		Volumes:    []*pb.Volume{{Name: "system", SystemInfo: &pb.SystemInfoVolumeSource{}}},
	}
	system := base.Volumes[0].SystemInfo
	unknown := protowire.AppendString(protowire.AppendTag(nil, 99, protowire.BytesType), "future field")
	system.ProtoReflect().SetUnknown(unknown)
	system.DataSources = []*pb.SystemInfoDataSource{{ActorMetadata: &pb.ActorMetadataDataSource{
		Items: []*pb.ActorMetadataItem{{Field: 4, Path: "activation-uid"}}, // Fork's ACTIVATION_UID.
	}}}
	image := "registry.test/tenant/bundle@sha256:" + strings.Repeat("d", 64)
	derived, err := deriveConfigTemplate(base, "runtime", image)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := proto.Marshal(&pb.CreateActorTemplateRequest{ActorTemplate: derived})
	if err != nil {
		t.Fatal(err)
	}
	var got pb.CreateActorTemplateRequest
	if err := proto.Unmarshal(wire, &got); err != nil {
		t.Fatal(err)
	}
	roundTrip := got.GetActorTemplate().Volumes[0].SystemInfo
	if !bytes.Equal(roundTrip.ProtoReflect().GetUnknown(), unknown) || !proto.Equal(roundTrip, system) {
		t.Fatalf("round trip changed system-info fields: %v", roundTrip)
	}
}
