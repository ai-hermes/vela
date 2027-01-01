package registry

import (
	"context"
	"fmt"
	"net/http"

	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
)

// PublishComposite publishes a digest-pinned image for a set of ready revision layers.
func (p *Publisher) PublishComposite(ctx context.Context, tenant string, desired []string) (string, error) {
	if tenant == "" || len(desired) == 0 {
		return "", fmt.Errorf("%w: composite requires a tenant and at least one revision", domain.ErrInvalidConfig)
	}
	layers, err := p.Store.ReadyConfigLayers(ctx, tenant, desired)
	if err != nil {
		return "", err
	}
	repository := p.Pusher.bundleRepository(skills.TenantPathComponent(tenant))
	name := p.Pusher.origin.Host + "/" + repository
	descriptors := make([]imageDescriptor, 0, len(layers))
	diffIDs := make([]string, 0, len(layers))
	sizes := make([]int64, 0, len(layers))
	for _, layer := range layers {
		if _, err := domain.ParseSkillImage(name + "@" + layer.Digest); err != nil || layer.Repository != name {
			return "", &PushError{Kind: PushPermanent, step: "composite layer validation"}
		}
		descriptors = append(descriptors, imageDescriptor{MediaType: layerType, Digest: layer.Digest, Size: layer.SizeBytes})
		diffIDs = append(diffIDs, layer.Digest) // Uncompressed layer digest equals its diffID.
		sizes = append(sizes, layer.UnpackedBytes)
	}
	if err := configbundle.CheckCompositeCapacity(sizes, nil); err != nil {
		return "", err
	}
	base := p.Pusher.origin.String() + "/v2/" + repository
	for _, diffID := range diffIDs {
		res, err := p.Pusher.request(ctx, http.MethodHead, base+"/blobs/"+diffID, "", diffID, nil, http.StatusOK)
		if err != nil {
			return "", err
		}
		if res.StatusCode == http.StatusNotFound {
			return "", &PushError{Kind: PushRetryable, Status: http.StatusNotFound, step: "composite layer lookup"}
		}
	}
	imageConfig, err := p.Pusher.pushImageConfig(ctx, base, diffIDs)
	if err != nil {
		return "", err
	}
	manifest, err := p.Pusher.pushImageManifest(ctx, base, imageConfig, descriptors)
	if err != nil {
		return "", err
	}
	return name + "@" + manifest, nil
}
