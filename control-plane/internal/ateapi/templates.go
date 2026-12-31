package ateapi

import (
	"context"
	"errors"
	"fmt"

	pb "github.com/ai-hermes/vela/control-plane/internal/ateapi/ateapipb"
	"google.golang.org/protobuf/proto"
)

const ConfigVolumeName = "vela-config"

var ErrImageVolumeSwapDisabled = errors.New("ateapi: config image volume replacement disabled")

func (c *Client) ImageVolumeSwapEnabled() bool { return c.imageVolumeSwap }

func (c *Client) GetActorTemplate(ctx context.Context, space, name string) (*pb.ActorTemplate, error) {
	template, err := c.rpc.GetActorTemplate(ctx, &pb.GetActorTemplateRequest{ActorTemplate: &pb.ObjectRef{Atespace: space, Name: name}})
	if err != nil {
		return nil, mapError(err)
	}
	meta := template.GetMetadata()
	if meta.GetAtespace() != space || meta.GetName() != name || meta.GetUid() == "" || meta.GetVersion() <= 0 {
		return nil, fmt.Errorf("ateapi: invalid template identity for %s/%s", space, name)
	}
	return template, nil
}

func (c *Client) CreateActorTemplate(ctx context.Context, template *pb.ActorTemplate) (*pb.ActorTemplate, error) {
	if !c.ImageVolumeSwapEnabled() {
		return nil, ErrImageVolumeSwapDisabled
	}
	created, err := c.rpc.CreateActorTemplate(ctx, &pb.CreateActorTemplateRequest{ActorTemplate: template})
	return created, mapError(err)
}

// SameTemplateSpec compares whole template definitions, including unknown fields.
func SameTemplateSpec(a, b *pb.ActorTemplate) bool {
	left, right := proto.CloneOf(a), proto.CloneOf(b)
	left.Metadata, left.Status = nil, nil
	right.Metadata, right.Status = nil, nil
	return proto.Equal(left, right)
}
