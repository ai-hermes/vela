package registry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
)

const (
	imageManifestType = "application/vnd.oci.image.manifest.v1+json"
	imageConfigType   = "application/vnd.oci.image.config.v1+json"
	layerType         = "application/vnd.oci.image.layer.v1.tar"
)

type PushFailure string

const (
	PushRetryable     PushFailure = "retryable"
	PushPermanent     PushFailure = "permanent"
	PushAuthorization PushFailure = "authorization"
)

// PushError keeps registry response bodies, URLs and credentials out of errors.
type PushError struct {
	Kind   PushFailure
	Status int
	step   string
}

func (e *PushError) Error() string {
	if e.Status != 0 {
		return fmt.Sprintf("config bundle registry %s returned HTTP %d", e.step, e.Status)
	}
	return fmt.Sprintf("config bundle registry %s failed (%s)", e.step, e.Kind)
}

type Pusher struct {
	origin *url.URL
	prefix string
	client *skills.RegistryWriteClient
}

func NewPusher(cfg config.Config) (*Pusher, error) {
	registry := cfg.ConfigBundleRegistry
	if !strings.Contains(registry, "://") {
		registry = "https://" + registry
	}
	origin, err := url.Parse(registry)
	if err != nil || origin.Hostname() == "" || origin.User != nil || origin.RawQuery != "" || origin.ForceQuery ||
		origin.Fragment != "" || (origin.Path != "" && origin.Path != "/") {
		return nil, &PushError{Kind: PushPermanent, step: "origin configuration"}
	}
	origin.Path, origin.RawPath = "", ""
	credentials, err := skills.LoadCredentials(cfg.ConfigBundleCredentialsFile, cfg.ConfigBundleCredentials)
	if err != nil {
		return nil, &PushError{Kind: PushAuthorization, step: "write credential configuration"}
	}
	client, err := skills.NewRegistryWriteClient(origin, cfg.SkillRegistryAllowlist, credentials["write"])
	if errors.Is(err, domain.ErrSkillRegistryForbidden) {
		return nil, &PushError{Kind: PushPermanent, step: "origin policy"}
	}
	if err != nil {
		return nil, &PushError{Kind: PushAuthorization, step: "write credential scope"}
	}
	return &Pusher{origin: origin, prefix: cfg.ConfigBundleRepositoryPrefix, client: client}, nil
}

type PublishedBundle struct {
	Repository, LayerBlobDigest, ManifestDigest string
	SizeBytes                                   int64
}

func digest(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

type imageDescriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

func (p *Pusher) bundleRepository(tenantPath string) string {
	return p.prefix + "/" + tenantPath + "/config-bundles"
}

func (p *Pusher) Push(ctx context.Context, bundle configbundle.Bundle) (PublishedBundle, error) {
	repository := p.bundleRepository(bundle.TenantPath())
	if _, err := domain.ParseSkillImage(p.origin.Host + "/" + repository + "@" + bundle.DiffID); err != nil ||
		len(bundle.Layer) == 0 || digest(bundle.Layer) != bundle.DiffID {
		return PublishedBundle{}, &PushError{Kind: PushPermanent, step: "bundle validation"}
	}
	base := p.origin.String() + "/v2/" + repository
	imageConfig, err := p.pushImageConfig(ctx, base, []string{bundle.DiffID})
	if err != nil {
		return PublishedBundle{}, err
	}
	if err := p.pushBlob(ctx, base, bundle.DiffID, bundle.Layer); err != nil {
		return PublishedBundle{}, err
	}
	layers := []imageDescriptor{{MediaType: layerType, Digest: bundle.DiffID, Size: int64(len(bundle.Layer))}}
	manifestDigest, err := p.pushImageManifest(ctx, base, imageConfig, layers)
	if err != nil {
		return PublishedBundle{}, err
	}
	return PublishedBundle{p.origin.Host + "/" + repository, bundle.DiffID, manifestDigest, int64(len(bundle.Layer))}, nil
}

func (p *Pusher) pushImageConfig(ctx context.Context, base string, diffIDs []string) (imageDescriptor, error) {
	encodedIDs, err := json.Marshal(diffIDs)
	if err != nil {
		return imageDescriptor{}, err
	}
	imageConfig := fmt.Appendf(nil, `{"architecture":"unknown","os":"linux","rootfs":{"type":"layers","diff_ids":%s}}`, encodedIDs)
	config := imageDescriptor{MediaType: imageConfigType, Digest: digest(imageConfig), Size: int64(len(imageConfig))}
	return config, p.pushBlob(ctx, base, config.Digest, imageConfig)
}

func (p *Pusher) pushImageManifest(ctx context.Context, base string, config imageDescriptor, layers []imageDescriptor) (string, error) {
	manifest, err := json.Marshal(struct {
		SchemaVersion int               `json:"schemaVersion"`
		MediaType     string            `json:"mediaType"`
		Config        imageDescriptor   `json:"config"`
		Layers        []imageDescriptor `json:"layers"`
	}{SchemaVersion: 2, MediaType: imageManifestType, Config: config, Layers: layers})
	if err != nil {
		return "", err
	}
	manifestDigest := digest(manifest)
	_, err = p.request(ctx, http.MethodPut, base+"/manifests/"+manifestDigest, imageManifestType, manifestDigest, manifest, http.StatusCreated)
	return manifestDigest, err
}

func (p *Pusher) pushBlob(ctx context.Context, base, blobDigest string, blob []byte) error {
	res, err := p.request(ctx, http.MethodHead, base+"/blobs/"+blobDigest, "", blobDigest, nil, http.StatusOK)
	if err != nil || res.StatusCode == http.StatusOK {
		return err
	}
	res, err = p.request(ctx, http.MethodPost, base+"/blobs/uploads/", "", "", nil, http.StatusAccepted)
	if err != nil {
		return err
	}
	upload, err := res.Location()
	if err != nil || upload.Fragment != "" || upload.Query().Has("digest") {
		return &PushError{Kind: PushPermanent, step: "upload location"}
	}
	if upload.RawQuery != "" {
		upload.RawQuery += "&"
	}
	upload.RawQuery += "digest=" + url.QueryEscape(blobDigest)
	_, err = p.request(ctx, http.MethodPut, upload.String(), "application/octet-stream", blobDigest, blob, http.StatusCreated)
	return err
}

func (p *Pusher) request(ctx context.Context, method, endpoint, contentType, expectedDigest string, body []byte, status int) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, &PushError{Kind: PushPermanent, step: method}
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := p.client.Do(req)
	if errors.Is(err, domain.ErrSkillRegistryForbidden) {
		return nil, &PushError{Kind: PushPermanent, step: "destination policy"}
	}
	if err != nil {
		return nil, &PushError{Kind: PushRetryable, step: method}
	}
	defer res.Body.Close()
	if res.StatusCode == status || (method == http.MethodHead && res.StatusCode == http.StatusNotFound) {
		if actual := res.Header.Get("Docker-Content-Digest"); res.StatusCode != http.StatusNotFound && expectedDigest != "" && actual != "" && actual != expectedDigest {
			return nil, &PushError{Kind: PushPermanent, step: "digest verification"}
		}
		return res, nil
	}
	kind := PushPermanent
	switch {
	case res.StatusCode >= 500:
		kind = PushRetryable
	case res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden:
		kind = PushAuthorization
	}
	return nil, &PushError{Kind: kind, Status: res.StatusCode, step: method}
}
