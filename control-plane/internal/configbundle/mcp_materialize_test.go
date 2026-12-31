package configbundle_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/config"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/configbundle/registry"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const (
	mcpCatalogURL    = "https://catalog.example.com/mcp"
	mcpMemoryURL     = "https://memory.example.com/mcp"
	mcpRef           = "catalog-read"
	mcpAudience      = "provider:memory"
	mcpRegistryToken = "bundle-writer-fixture"
)

func TestMaterializeMCPSnapshot(t *testing.T) {
	const ordered = `{"mcpServers":{"catalog":{"auth":{"credentialRef":"` + mcpRef + `"},"transport":"http","url":"` + mcpCatalogURL + `"},"memory":{"auth":{"audience":"` + mcpAudience + `"},"maxRetries":1,"transport":"http","url":"` + mcpMemoryURL + `"}},"prompt":"你好"}`
	const unordered = `{"prompt":"你好","mcpServers":{"memory":{"url":"` + mcpMemoryURL + `","transport":"http","maxRetries":1,"auth":{"audience":"` + mcpAudience + `"}},"catalog":{"url":"` + mcpCatalogURL + `","transport":"http","auth":{"credentialRef":"` + mcpRef + `"}}}}`
	seen := make(map[string]string)
	for _, tc := range []struct {
		name, input, canonical string
	}{
		{"absent", `{"prompt":"你好"}`, `{"prompt":"你好"}`},
		{"explicit empty", `{"prompt":"你好","mcpServers":{}}`, `{"mcpServers":{},"prompt":"你好"}`},
		{"ordered", ordered, ordered},
		{"unordered", unordered, ordered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			revision, err := domain.NormalizeAgentConfig(json.RawMessage(tc.input), uuid.Nil)
			if err != nil {
				t.Fatal(err)
			}
			if string(revision.Canonical) != tc.canonical || revision.Digest != mcpSnapshotSHA256([]byte(tc.canonical)) {
				t.Fatal("revision canonical bytes or digest differ from the expected JCS")
			}
			var recorded db.UpsertConfigBundleParams
			builder := configbundle.Builder{Record: func(_ context.Context, params db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
				recorded = params
				return db.VelaConfigBundle{}, nil
			}}
			bundle, err := builder.Build(context.Background(), "tenant-mcp", revision.Canonical, revision.Digest, domain.ConfigMaterialization{})
			if err != nil {
				t.Fatal(err)
			}
			if recorded.ConfigDigest != revision.Digest || recorded.LayerDiffID != bundle.DiffID || recorded.ContentKey != bundle.ContentKey {
				t.Fatal("durable metadata does not identify the original snapshot and its layer")
			}
			assertMCPMetadataClean(t, "recorded metadata", recorded)
			assertMCPMetadataClean(t, "bundle manifest", json.RawMessage(bundle.Manifest))

			if tc.name == "unordered" {
				publishMCPLayer(t, bundle, revision)
			} else {
				assertMCPSnapshotLayer(t, bundle.Layer, bundle.Manifest, revision)
			}
			seen[tc.name] = revision.Digest
		})
	}
	if absent, empty := seen["absent"], seen["explicit empty"]; absent != "" && absent == empty {
		t.Error("omitted mcpServers and an explicit empty object must have distinct digests")
	}
}

func TestMaterializeRejectsInvalidMCPSnapshot(t *testing.T) {
	const marker = "fixture-value-do-not-emit"
	const valid = `{"mcpServers":{}}`
	for _, tc := range []struct {
		name, snapshot, digest string
	}{
		{name: "malformed JSON", snapshot: `{"mcpServers":`},
		{name: "duplicate decoded key", snapshot: `{"mcpServers":{},"mcp\u0053ervers":{}}`},
		{name: "noncanonical saved bytes", snapshot: `{"mcpServers": {}}`},
		{name: "digest mismatch", snapshot: valid, digest: mcpSnapshotSHA256([]byte(`{}`))},
		{name: "inline auth header", snapshot: `{"mcpServers":{"catalog":{"auth":{"Authorization":"Bearer ` + marker + `"},"transport":"http","url":"` + mcpCatalogURL + `"}}}`},
		{name: "headers map", snapshot: `{"mcpServers":{"catalog":{"headers":{"aUtHoRiZaTiOn":"Bearer ` + marker + `"},"transport":"http","url":"` + mcpCatalogURL + `"}}}`},
		{name: "credential-shaped reference", snapshot: `{"mcpServers":{"catalog":{"auth":{"credentialRef":"ghp_ABCDEFGHIJKLMNOP"},"transport":"http","url":"` + mcpCatalogURL + `"}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := configbundle.Builder{Record: func(context.Context, db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
				t.Error("invalid snapshot reached bundle storage")
				return db.VelaConfigBundle{}, nil
			}}
			raw := []byte(tc.snapshot)
			expectedDigest := tc.digest
			if expectedDigest == "" {
				expectedDigest = mcpSnapshotSHA256(raw)
			}
			bundle, err := builder.Build(context.Background(), "tenant-mcp", raw, expectedDigest, domain.ConfigMaterialization{})
			if !errors.Is(err, domain.ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
			if len(bundle.Layer) != 0 || len(bundle.Manifest) != 0 {
				t.Error("invalid snapshot produced bundle content")
			}
			assertMCPMetadataClean(t, "rejection error", err.Error())
			if strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), "ghp_ABCDEFGHIJKLMNOP") {
				t.Error("rejection error disclosed a suspected credential")
			}
		})
	}
}

func TestMaterializePreservesLegacyPolicySnapshot(t *testing.T) {
	// Before #228, toolConfig was checked as a JSON object. Use a saved
	// snapshot with a selector shape the current create validator rejects.
	raw := []byte(`{"mcpServers":{"catalog":{"transport":"http","url":"` + mcpCatalogURL + `"}},"toolConfig":{"allow":"legacy-selector"}}`)
	if _, err := domain.NormalizeAgentConfig(raw, uuid.Nil); !errors.Is(err, domain.ErrInvalidConfig) {
		t.Fatalf("expected current create validation to reject the legacy selector: %v", err)
	}
	revision := domain.NormalizedAgentConfig{Canonical: raw, Digest: mcpSnapshotSHA256(raw)}
	builder := configbundle.Builder{Record: func(context.Context, db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
		return db.VelaConfigBundle{}, nil
	}}
	bundle, err := builder.Build(context.Background(), "tenant-mcp", revision.Canonical, revision.Digest, domain.ConfigMaterialization{})
	if err != nil {
		t.Fatal(err)
	}
	assertMCPSnapshotLayer(t, bundle.Layer, bundle.Manifest, revision)
}

func assertMCPSnapshotLayer(t *testing.T, layer, manifest []byte, revision domain.NormalizedAgentConfig) {
	t.Helper()
	root := "revisions/sha256-" + strings.TrimPrefix(revision.Digest, "sha256:")
	layerReader := tar.NewReader(bytes.NewReader(layer))
	seen := make(map[string]bool)
	for {
		header, err := layerReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if seen[header.Name] {
			t.Fatal("duplicate tar entry")
		}
		seen[header.Name] = true
		assertMCPMetadataClean(t, "tar header (including layer annotations)", header)
		payload, err := io.ReadAll(layerReader)
		if err != nil {
			t.Fatal(err)
		}
		switch header.Name {
		case root + "/config.json":
			canonical, err := domain.CanonicalJSON(payload)
			if err != nil || !bytes.Equal(payload, canonical) || !bytes.Equal(payload, revision.Canonical) ||
				mcpSnapshotSHA256(canonical) != revision.Digest {
				t.Fatal("extracted config.json does not match the saved JCS bytes and digest")
			}
		case root + "/manifest.json":
			want := fmt.Sprintf(`{"schemaVersion":1,"configDigest":%q,"skills":[]}`, revision.Digest)
			if !bytes.Equal(payload, manifest) || string(payload) != want {
				t.Fatal("revision manifest differs from its metadata-only contract")
			}
			assertMCPMetadataClean(t, "archived manifest", json.RawMessage(payload))
		case "revisions/", root + "/":
			if header.Typeflag != tar.TypeDir || len(payload) != 0 {
				t.Fatal("unexpected tar directory content")
			}
		default:
			t.Fatal("unexpected tar entry")
		}
	}
	if !seen[root+"/config.json"] || !seen[root+"/manifest.json"] {
		t.Fatal("missing revision tar files")
	}
}

func publishMCPLayer(t *testing.T, bundle configbundle.Bundle, revision domain.NormalizedAgentConfig) {
	t.Helper()
	var mu sync.Mutex
	blobs := make(map[string][]byte)
	var manifest []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+mcpRegistryToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/blobs/uploads/"):
			w.Header().Set("Location", r.URL.Path+"test")
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodPut:
			payload, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			payloadDigest := mcpSnapshotSHA256(payload)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.URL.Query().Get("digest") == payloadDigest:
				blobs[payloadDigest] = payload
			case strings.HasSuffix(r.URL.Path, "/manifests/"+payloadDigest):
				manifest = payload
			default:
				t.Error("unexpected registry upload")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Docker-Content-Digest", payloadDigest)
			w.WriteHeader(http.StatusCreated)
		default:
			t.Error("unexpected registry request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	pusher, err := registry.NewPusher(config.Config{
		ConfigBundleRegistry:         server.URL,
		ConfigBundleRepositoryPrefix: "test/vela",
		SkillRegistryAllowlist:       []string{server.URL},
		ConfigBundleCredentials:      fmt.Sprintf(`{"write":{"host":%q,"token":%q}}`, server.URL, mcpRegistryToken),
	})
	if err != nil {
		t.Fatal(err)
	}
	published, err := pusher.Push(context.Background(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	assertMCPMetadataClean(t, "registry publication metadata", published)

	mu.Lock()
	defer mu.Unlock()
	assertMCPMetadataClean(t, "OCI manifest including layer descriptors and annotations", json.RawMessage(manifest))
	type descriptor struct {
		Digest string
		Size   int
	}
	var image struct {
		Config descriptor
		Layers []descriptor
	}
	if err := json.Unmarshal(manifest, &image); err != nil {
		t.Fatal(err)
	}
	imageConfig := blobs[image.Config.Digest]
	if published.ManifestDigest != mcpSnapshotSHA256(manifest) || published.LayerBlobDigest != bundle.DiffID ||
		len(blobs) != 2 || !bytes.Equal(blobs[published.LayerBlobDigest], bundle.Layer) ||
		len(image.Layers) != 1 || image.Layers[0] != (descriptor{bundle.DiffID, len(bundle.Layer)}) ||
		len(imageConfig) == 0 || image.Config != (descriptor{mcpSnapshotSHA256(imageConfig), len(imageConfig)}) {
		t.Fatal("published OCI objects do not identify the revision layer")
	}
	assertMCPMetadataClean(t, "OCI image config", json.RawMessage(imageConfig))
	assertMCPSnapshotLayer(t, blobs[published.LayerBlobDigest], bundle.Manifest, revision)
}

func assertMCPMetadataClean(t *testing.T, name string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("%s is not valid JSON: %v", name, err)
	}
	data, err = domain.CanonicalJSON(data)
	if err != nil {
		t.Fatalf("%s could not be canonicalized: %v", name, err)
	}
	folded := strings.ToLower(string(data))
	for _, forbidden := range []string{
		"catalog.example.com", "memory.example.com", mcpRef, mcpAudience, mcpRegistryToken,
		"mcpservers", "credentialref", "audience", "authorization", "token", "secret", "bearer", "egressrules",
	} {
		if strings.Contains(folded, forbidden) {
			t.Errorf("%s contains forbidden MCP metadata %q", name, forbidden)
		}
	}
}

func mcpSnapshotSHA256(data []byte) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(data))
}
