//go:build integration

package integration

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

func TestPublishConfigComposite(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const tenant = "integration"
	const otherTenant = "other-composite"
	if _, err := conn.Exec(ctx, "INSERT INTO vela.tenants (id) VALUES ($1)", otherTenant); err != nil {
		t.Fatal(err)
	}
	output := &compositeRegistry{objects: make(map[string][]byte)}
	server := httptest.NewServer(output)
	t.Cleanup(server.Close)
	pusher, err := registry.NewPusher(config.Config{
		ConfigBundleRegistry: server.URL, ConfigBundleRepositoryPrefix: "vela",
		SkillRegistryAllowlist:  []string{server.URL},
		ConfigBundleCredentials: fmt.Sprintf(`{"write":{"host":%q,"token":"test"}}`, server.URL),
	})
	if err != nil {
		t.Fatal(err)
	}
	publisher := &registry.Publisher{Store: db, Pusher: pusher}
	publish := func(tenant, prompt string) (string, configbundle.Bundle) {
		t.Helper()
		raw := []byte(fmt.Sprintf(`{"prompt":%q}`, prompt))
		configDigest := compositeTestDigest(raw)
		bundle, err := publisher.Publish(ctx, tenant, raw, configDigest, domain.ConfigMaterialization{})
		if err != nil {
			t.Fatal(err)
		}
		return configDigest, bundle
	}
	first, layer1 := publish(tenant, "first")
	second, layer2 := publish(tenant, "second")
	otherOnly, _ := publish(otherTenant, "other only")
	_, _ = publish(otherTenant, "first")
	if second < first {
		first, second, layer1, layer2 = second, first, layer2, layer1
	}
	tenantPath := "/vela/" + skills.TenantPathComponent(tenant) + "/config-bundles"
	repository := strings.TrimPrefix(server.URL, "http://") + tenantPath
	repoPath := "/v2" + tenantPath

	before := output.counts()
	ref, err := publisher.PublishComposite(ctx, tenant, []string{second, first, second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	manifestDigest, ok := strings.CutPrefix(ref, repository+"@")
	rawManifest := output.object(repoPath + "/manifests/" + manifestDigest)
	if !ok || manifestDigest != compositeTestDigest(rawManifest) {
		t.Fatalf("reference %q does not pin the published manifest", ref)
	}
	descriptor := struct {
		Config struct{ Digest string }
		Layers []struct {
			Digest    string
			Size      int
			MediaType string
		}
	}{}
	if err := json.Unmarshal(rawManifest, &descriptor); err != nil {
		t.Fatal(err)
	}
	if len(descriptor.Layers) != 2 {
		t.Fatalf("expected two revision layers, got %d", len(descriptor.Layers))
	}
	for i, layer := range []configbundle.Bundle{layer1, layer2} {
		got := descriptor.Layers[i]
		if got.Digest != layer.DiffID || got.Size != len(layer.Layer) || got.MediaType != "application/vnd.oci.image.layer.v1.tar" {
			t.Fatalf("layer %d = %+v, expected original revision blob %s", i, got, layer.DiffID)
		}
	}
	var imageConfig struct {
		RootFS struct {
			DiffIDs []string `json:"diff_ids"`
		}
	}
	if err := json.Unmarshal(output.object(repoPath+"/blobs/"+descriptor.Config.Digest), &imageConfig); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(imageConfig.RootFS.DiffIDs, []string{layer1.DiffID, layer2.DiffID}) {
		t.Fatalf("image config diff IDs = %v", imageConfig.RootFS.DiffIDs)
	}
	after := output.counts()
	if after.blobWrites != before.blobWrites+1 || after.manifests != before.manifests+1 {
		t.Fatalf("expected only an image config and manifest write, registry counts before=%+v after=%+v", before, after)
	}
	repeat, err := publisher.PublishComposite(ctx, tenant, []string{first, second}, nil)
	if err != nil || repeat != ref || output.counts().blobWrites != after.blobWrites {
		t.Fatalf("repeat must reuse all blobs and preserve the reference, got %q, %v", repeat, err)
	}

	before = output.counts()
	if _, err := publisher.PublishComposite(ctx, tenant, []string{first, otherOnly}, nil); !errors.Is(err, store.ErrConfigBundleNotReady) {
		t.Fatalf("expected tenant-scoped lookup to reject the other tenant's layer, got %v", err)
	}
	update := func(query string, values ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, query, values...); err != nil {
			t.Fatal(err)
		}
	}
	update(`UPDATE vela.config_bundles SET unpacked_bytes = $1 WHERE tenant_id = $2 AND config_digest = $3`, 66<<20, tenant, second)
	if _, err := publisher.PublishComposite(ctx, tenant, []string{first, second}, nil); !errors.Is(err, configbundle.ErrCompositeCapacity) {
		t.Fatalf("expected Q9 capacity failure, got %v", err)
	}
	update(`UPDATE vela.config_bundles SET registry_repository = $1, unpacked_bytes = $2 WHERE tenant_id = $3 AND config_digest = $4`,
		repository+"-different", layer2.UnpackedBytes, tenant, second)
	var pushErr *registry.PushError
	if _, err := publisher.PublishComposite(ctx, tenant, []string{first, second}, nil); !errors.As(err, &pushErr) || pushErr.Kind != registry.PushPermanent {
		t.Fatalf("expected foreign repository rejection, got %v", err)
	}
	if output.counts() != before {
		t.Fatal("invalid composite contacted the registry")
	}
	update(`UPDATE vela.config_bundles SET registry_repository = $1 WHERE tenant_id = $2 AND config_digest = $3`, repository, tenant, second)

	// Use an actual pricing tar and size metadata to test retention and Q9.
	table, err := db.CurrentPricing(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pricing, err := configbundle.BuildPricingLayer(configbundle.PricingRef{Version: table.Version, Digest: table.Digest}, table.Canonical)
	if err != nil {
		t.Fatal(err)
	}
	mounted := []registry.MountedPricingLayer{{Digest: pricing.DiffID, SizeBytes: int64(len(pricing.Layer)), UnpackedBytes: pricing.UnpackedBytes}}
	output.mu.Lock()
	output.objects[repoPath+"/blobs/"+pricing.DiffID] = pricing.Layer
	output.mu.Unlock()
	withPricing, err := publisher.PublishComposite(ctx, tenant, []string{first, second}, mounted)
	if err != nil {
		t.Fatal(err)
	}
	pricingManifest := strings.TrimPrefix(withPricing, repository+"@")
	if err := json.Unmarshal(output.object(repoPath+"/manifests/"+pricingManifest), &descriptor); err != nil {
		t.Fatal(err)
	}
	if len(descriptor.Layers) != 3 || descriptor.Layers[2].Digest != pricing.DiffID {
		t.Fatalf("expected the composite to retain the mounted pricing layer, got %+v", descriptor.Layers)
	}
	discovered, err := publisher.MountedPricing(ctx, tenant, store.ActorConfigAssignment{
		CompositeDigest: &pricingManifest, MountedDigests: []string{first, second},
	})
	if err != nil || !slices.Equal(discovered, mounted) {
		t.Fatalf("mounted pricing = %+v, %v, expected %+v", discovered, err, mounted)
	}

	eight := []string{first, second}
	for i := range 6 {
		extra, _ := publish(tenant, fmt.Sprintf("extra %d", i))
		eight = append(eight, extra)
	}
	update(`UPDATE vela.config_bundles SET unpacked_bytes = (64 << 20) WHERE tenant_id = $1`, tenant)
	if _, err := publisher.PublishComposite(ctx, tenant, eight, nil); err != nil {
		t.Fatalf("revision layers alone should fit at exactly 512 MiB: %v", err)
	}
	before = output.counts()
	if _, err := publisher.PublishComposite(ctx, tenant, eight, discovered); !errors.Is(err, configbundle.ErrCompositeCapacity) {
		t.Fatalf("expected mounted pricing to put the composite over 512 MiB, got %v", err)
	}
	if output.counts() != before {
		t.Fatal("over-capacity composite contacted the registry")
	}

	output.mu.Lock()
	delete(output.objects, repoPath+"/blobs/"+layer2.DiffID)
	output.mu.Unlock()
	if _, err := publisher.PublishComposite(ctx, tenant, []string{first, second}, nil); !errors.As(err, &pushErr) ||
		pushErr.Kind != registry.PushRetryable || pushErr.Status != http.StatusNotFound {
		t.Fatalf("expected missing registry layer to be retryable, got %v", err)
	}
	if after := output.counts(); after.blobWrites != before.blobWrites || after.manifests != before.manifests {
		t.Fatal("missing layer must prevent publication")
	}
}

func compositeTestDigest(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

type compositeRegistryCounts struct{ requests, blobWrites, manifests int }

type compositeRegistry struct {
	mu      sync.Mutex
	objects map[string][]byte
	stats   compositeRegistryCounts
}

func (r *compositeRegistry) counts() compositeRegistryCounts {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

func (r *compositeRegistry) object(path string) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.objects[path]
}

func (r *compositeRegistry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats.requests++
	switch req.Method {
	case http.MethodGet:
		if body, ok := r.objects[req.URL.Path]; ok {
			_, _ = w.Write(body)
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	case http.MethodHead:
		if _, ok := r.objects[req.URL.Path]; !ok {
			w.WriteHeader(http.StatusNotFound)
		}
	case http.MethodPost:
		w.Header().Set("Location", req.URL.Path+"upload")
		w.WriteHeader(http.StatusAccepted)
	case http.MethodPut:
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		digest := compositeTestDigest(body)
		path := req.URL.Path
		if repo, _, ok := strings.Cut(path, "/blobs/uploads/"); ok && req.URL.Query().Get("digest") == digest {
			path = repo + "/blobs/" + digest
			r.stats.blobWrites++
		} else if strings.HasSuffix(path, "/manifests/"+digest) {
			r.stats.manifests++
		} else {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.objects[path] = body
		w.Header().Set("Docker-Content-Digest", digest)
		w.WriteHeader(http.StatusCreated)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}
