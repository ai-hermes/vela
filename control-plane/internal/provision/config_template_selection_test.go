package provision

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/ateapi"
	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/proto"
)

type templateFake struct {
	enabled bool
	base    *pb.ActorTemplate
	created *pb.ActorTemplate
	gets    int
}

func (f *templateFake) ImageVolumeSwapEnabled() bool { return f.enabled }
func (f *templateFake) GetActorTemplate(context.Context, string, string) (*pb.ActorTemplate, error) {
	f.gets++
	return f.base, nil
}
func (f *templateFake) CreateActorTemplate(_ context.Context, template *pb.ActorTemplate) (*pb.ActorTemplate, error) {
	wire, err := proto.Marshal(template)
	if err != nil {
		return nil, err
	}
	f.created = new(pb.ActorTemplate)
	return f.created, proto.Unmarshal(wire, f.created)
}

func TestConfigTemplateSelection(t *testing.T) {
	base := &pb.ActorTemplate{
		Metadata:   &pb.ResourceMetadata{Atespace: "ants", Name: strings.Repeat("a", 63), Uid: "base-uid", Version: 1},
		Containers: []*pb.Container{{Name: "runtime"}},
		Volumes:    []*pb.Volume{{Name: "system", SystemInfo: &pb.SystemInfoVolumeSource{}}},
	}
	fake := &templateFake{base: base}
	image := "registry.test/tenant/bundle@sha256:" + strings.Repeat("d", 64)
	resolve := func(optedIn bool) (string, *pb.ResourceMetadata, error) {
		return ResolveConfigTemplate(context.Background(), fake, "ants", base.Metadata.Name, "runtime", image, optedIn)
	}
	for _, flags := range [][2]bool{{false, true}, {true, false}} {
		fake.enabled = flags[0]
		name, stamp, err := resolve(flags[1])
		if err != nil || name != base.Metadata.Name || stamp != nil || fake.gets != 0 || fake.created != nil {
			t.Fatalf("disabled fallback = %q, %v, %v, gets: %d", name, stamp, err, fake.gets)
		}
	}
	name, stamp, err := resolve(true)
	if err != nil || !regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`).MatchString(name) {
		t.Fatalf("derived name = %q, %v", name, err)
	}
	if again, _, err := resolve(true); err != nil || again != name {
		t.Fatalf("derived name on retry = %q, %v", again, err)
	}
	got := fake.created.GetContainers()[0]
	mount, env := got.GetVolumeMounts()[0], got.GetEnv()[0]
	if mount.GetName() != ateapi.ConfigVolumeName || mount.GetMountPath() != "/run/vela/config" || env.GetName() != "VELA_CONFIG_DIR" || env.GetValue() != mount.GetMountPath() {
		t.Fatalf("mount and env mismatch: %v, %v", mount, env)
	}
	if fake.created.Volumes[1].GetImage().GetReference() != image || len(base.Volumes) != 1 {
		t.Fatal("derived config reference or base template changed unexpectedly")
	}
	drifted := proto.CloneOf(stamp)
	drifted.Version++
	if BaseTemplateStale(stamp, stamp) || !BaseTemplateStale(stamp, drifted) || !BaseTemplateStale(stamp, nil) {
		t.Fatal("base drift misclassified")
	}
}
