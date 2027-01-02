package registry

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

// MountedPricing reads the price layers in the last verified binding composite.
func (p *Publisher) MountedPricing(ctx context.Context, tenant string, assignment store.ActorConfigAssignment) ([]MountedPricingLayer, error) {
	if p.Pusher == nil {
		return nil, &PushError{Kind: PushPermanent, step: "mounted pricing publisher configuration"}
	}
	pricing := []MountedPricingLayer{}
	if assignment.CompositeDigest == nil && len(assignment.MountedDigests) == 0 {
		return pricing, nil // Verified C1 bindings start with the empty placeholder.
	}
	if assignment.CompositeDigest == nil {
		return nil, fmt.Errorf("mounted revisions have no composite digest")
	}
	repository := p.Pusher.bundleRepository(skills.TenantPathComponent(tenant))
	base := p.Pusher.origin.String() + "/v2/" + repository
	name := p.Pusher.origin.Host + "/" + repository
	read := func(path, ref string, maxBytes int64) ([]byte, error) {
		if _, err := domain.ParseSkillImage(name + "@" + ref); err != nil {
			return nil, err
		}
		return p.Pusher.readObject(ctx, base+path+ref, ref, maxBytes)
	}
	raw, err := read("/manifests/", *assignment.CompositeDigest, 1<<20)
	if err != nil {
		return nil, err
	}
	var manifest struct {
		SchemaVersion int
		Layers        []imageDescriptor
	}
	if err := json.Unmarshal(raw, &manifest); err != nil || manifest.SchemaVersion != 2 || len(manifest.Layers) == 0 {
		return nil, fmt.Errorf("invalid mounted composite manifest")
	}
	revisions, err := p.Store.ReadyConfigLayers(ctx, tenant, assignment.MountedDigests)
	if err != nil {
		return nil, err
	}
	revisionBlobs := make(map[string]bool, len(revisions))
	for _, layer := range revisions {
		revisionBlobs[layer.Digest] = true
	}
	for _, d := range manifest.Layers {
		if revisionBlobs[d.Digest] {
			delete(revisionBlobs, d.Digest)
			continue
		}
		if d.MediaType != layerType || d.Size <= 0 || d.Size > 128<<10 {
			return nil, fmt.Errorf("unexpected layer in mounted composite")
		}
		blob, err := read("/blobs/", d.Digest, d.Size)
		if err != nil {
			return nil, err
		}
		t := tar.NewReader(bytes.NewReader(blob))
		var matched bool
		for {
			h, err := t.Next()
			if err != nil {
				break
			}
			parts := strings.Split(h.Name, "/")
			if len(parts) != 4 || parts[0] != "pricing" || parts[3] != "table.json" || !strings.HasPrefix(parts[2], "sha256-") {
				continue
			}
			table, err := io.ReadAll(t)
			if err != nil {
				return nil, err
			}
			layer, err := configbundle.BuildPricingLayer(configbundle.PricingRef{Version: parts[1], Digest: "sha256:" + strings.TrimPrefix(parts[2], "sha256-")}, table)
			if err == nil && layer.DiffID == d.Digest && int64(len(blob)) == d.Size {
				pricing = append(pricing, MountedPricingLayer{Digest: d.Digest, SizeBytes: d.Size, UnpackedBytes: layer.UnpackedBytes})
				matched = true
			}
			break
		}
		if !matched {
			return nil, fmt.Errorf("mounted composite contains an unrecognized pricing layer")
		}
	}
	if len(revisionBlobs) != 0 {
		return nil, fmt.Errorf("mounted composite is missing recorded revision layers")
	}
	return pricing, nil
}

func (p *Pusher) readObject(ctx context.Context, endpoint, ref string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &PushError{Kind: PushPermanent, step: "read mounted composite"}
	}
	req.Header.Set("Accept", imageManifestType+", "+layerType+", application/octet-stream")
	res, err := p.client.Do(req)
	if err != nil {
		return nil, &PushError{Kind: PushRetryable, step: "read mounted composite"}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, &PushError{Kind: PushRetryable, Status: res.StatusCode, step: "read mounted composite"}
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil || int64(len(raw)) > maxBytes || digest(raw) != ref {
		return nil, &PushError{Kind: PushPermanent, step: "verify mounted composite"}
	}
	return raw, nil
}
