package provision

import (
	"context"
	"testing"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/proto"
)

type templateFake struct {
	enabled       bool
	base, created *pb.ActorTemplate
	gets          int
}

func (f *templateFake) ImageVolumeSwapEnabled() bool { return f.enabled }
func (f *templateFake) GetActorTemplate(context.Context, string, string) (*pb.ActorTemplate, error) {
	f.gets++
	return f.base, nil
}
func (f *templateFake) CreateActorTemplate(_ context.Context, template *pb.ActorTemplate) (*pb.ActorTemplate, error) {
	f.created = template
	return template, nil
}

func TestConfigTemplateSelection(t *testing.T) {
	for _, optedIn := range []bool{false, true} {
		client := &templateFake{enabled: !optedIn}
		name, stamp, err := ResolveConfigTemplate(context.Background(), client, "ants", "base", "runtime", "bundle", optedIn)
		if err != nil || name != "base" || stamp != nil || client.gets != 0 || client.created != nil {
			t.Fatalf("fallback with opt-in=%t: %q, %v, %v", optedIn, name, stamp, err)
		}
	}

	meta := &pb.ResourceMetadata{Atespace: "ants", Name: "base", Uid: "base-uid", Version: 1}
	client := &templateFake{enabled: true, base: &pb.ActorTemplate{Metadata: meta, Containers: []*pb.Container{{Name: "runtime"}}}}
	name, stamp, err := ResolveConfigTemplate(context.Background(), client, "ants", "base", "runtime", testConfigBundleImage, true)
	if err != nil || !proto.Equal(stamp, meta) || name == meta.Name || name != client.created.GetMetadata().GetName() {
		t.Fatalf("opt-in resolution: name %q, stamp %v, error %v", name, stamp, err)
	}
	drifted := proto.CloneOf(stamp)
	drifted.Version++
	if BaseTemplateStale(stamp, stamp) || !BaseTemplateStale(stamp, drifted) || !BaseTemplateStale(stamp, nil) {
		t.Fatal("base drift misclassified")
	}
}
