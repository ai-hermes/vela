package skills

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type tarEntry struct {
	name     string
	body     string
	typeflag byte
	linkname string
	mode     int64
}

func buildLayer(t *testing.T, gzipped bool, entries []tarEntry) []byte {
	t.Helper()
	var buffer bytes.Buffer
	var writer io.Writer = &buffer
	var gzipWriter *gzip.Writer
	if gzipped {
		gzipWriter = gzip.NewWriter(&buffer)
		writer = gzipWriter
	}
	archive := tar.NewWriter(writer)
	for _, entry := range entries {
		mode := entry.mode
		if mode == 0 {
			mode = 0o644
		}
		typeflag := entry.typeflag
		if typeflag == 0 {
			typeflag = tar.TypeReg
		}
		header := &tar.Header{Name: entry.name, Mode: mode, Typeflag: typeflag, Size: int64(len(entry.body)), Linkname: entry.linkname}
		if typeflag != tar.TypeReg && typeflag != tar.TypeRegA {
			header.Size = 0
		}
		if err := archive.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if header.Size > 0 {
			if _, err := archive.Write([]byte(entry.body)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if gzipWriter != nil {
		if err := gzipWriter.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return buffer.Bytes()
}

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func tempDir(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() { _ = forceRemoveAll(root) })
	return root
}

func urlHostPort(rawURL string) string {
	host := strings.TrimPrefix(rawURL, "http://")
	return strings.TrimPrefix(host, "https://")
}

type fakeRegistry struct {
	mu          sync.Mutex
	server      *httptest.Server
	repo        string
	manifest    []byte
	manifestDig string
	blobs       map[string][]byte
	authHeaders []string
	manifestHit int
	blobHit     int
	status      int
}

func newFakeRegistry(t *testing.T, repo string, layer []byte, layerDigest string) *fakeRegistry {
	t.Helper()
	manifestBytes, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    layerDigest,
			"size":      len(layer),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	registry := &fakeRegistry{
		repo: repo, manifest: manifestBytes, manifestDig: digestOf(manifestBytes),
		blobs: map[string][]byte{layerDigest: layer},
	}
	registry.server = httptest.NewServer(http.HandlerFunc(registry.serve))
	t.Cleanup(registry.server.Close)
	return registry
}

func (f *fakeRegistry) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.authHeaders = append(f.authHeaders, r.Header.Get("Authorization"))
	if f.status != 0 {
		w.WriteHeader(f.status)
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	manifestPrefix := "/v2/" + f.repo + "/manifests/"
	blobPrefix := "/v2/" + f.repo + "/blobs/"
	switch {
	case strings.HasPrefix(r.URL.Path, manifestPrefix):
		f.manifestHit++
		_, _ = w.Write(f.manifest)
	case strings.HasPrefix(r.URL.Path, blobPrefix):
		digest := strings.TrimPrefix(r.URL.Path, blobPrefix)
		blob, ok := f.blobs[digest]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.blobHit++
		_, _ = w.Write(blob)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeRegistry) imageRef() string {
	return "registry.test/" + f.repo + "@" + f.manifestDig
}

func (f *fakeRegistry) headers() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.authHeaders...)
}

func TestMaterializeVerifiesDigestsExtractsReadOnlyAndIsIdempotent(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{
		{name: "SKILL.md", body: "hello skill"},
		{name: "scripts/run.sh", body: "#!/bin/sh\necho hi\n", mode: 0o755},
		{name: "scripts/", typeflag: tar.TypeDir},
	})
	layerDigest := digestOf(layer)
	registry := newFakeRegistry(t, "skills/demo", layer, layerDigest)
	root := tempDir(t)
	materializer := &Materializer{
		Root: root, RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"test-cred": {Host: urlHostPort(registry.server.URL), Token: "super-secret-token"}},
	}
	agentID := uuid.New()
	ref := domain.SkillRef{Image: registry.imageRef(), Name: "demo", CredentialRef: "test-cred"}
	ctx := context.Background()
	result, err := materializer.Materialize(ctx, "tenant-a", agentID, []domain.SkillRef{ref})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Skills) != 1 {
		t.Fatalf("skills = %#v", result.Skills)
	}
	skill := result.Skills[0]
	if skill.Name != "demo" || skill.Digest != registry.manifestDig || skill.Image != registry.imageRef() {
		t.Fatalf("unexpected skill metadata %#v", skill)
	}
	content, err := os.ReadFile(filepath.Join(skill.Path, "SKILL.md"))
	if err != nil || string(content) != "hello skill" {
		t.Fatalf("materialized content = %q, err=%v", content, err)
	}
	info, err := os.Stat(filepath.Join(skill.Path, "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o444 {
		t.Fatalf("file mode = %o, want 444", info.Mode().Perm())
	}
	dirInfo, err := os.Stat(filepath.Join(skill.Path, "scripts"))
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o555 {
		t.Fatalf("dir mode = %o, want 555", dirInfo.Mode().Perm())
	}
	if !strings.HasPrefix(skill.Path, filepath.Join(root, "t-")) {
		t.Fatalf("skill path %q is not under root %q", skill.Path, root)
	}
	headers := registry.headers()
	if len(headers) < 2 {
		t.Fatalf("expected manifest+blob requests, got %#v", headers)
	}
	for _, header := range headers {
		if header != "Bearer super-secret-token" {
			t.Fatalf("authorization header = %q", header)
		}
	}
	rawResult, _ := json.Marshal(result)
	if strings.Contains(string(rawResult), "super-secret-token") || strings.Contains(string(rawResult), "test-cred") {
		t.Fatalf("materialization result leaked credential: %s", rawResult)
	}

	// Idempotent re-materialization reuses the immutable directory without network.
	beforeManifest, beforeBlob := registry.manifestHit, registry.blobHit
	again, err := materializer.Materialize(ctx, "tenant-a", agentID, []domain.SkillRef{ref})
	if err != nil {
		t.Fatal(err)
	}
	if again.Skills[0].Path != skill.Path {
		t.Fatalf("idempotent path = %q, want %q", again.Skills[0].Path, skill.Path)
	}
	if registry.manifestHit != beforeManifest || registry.blobHit != beforeBlob {
		t.Fatal("idempotent materialization performed network requests")
	}

	// Tenant isolation: same digest under another tenant is a distinct path.
	other, err := materializer.Materialize(ctx, "tenant-b", agentID, []domain.SkillRef{ref})
	if err != nil {
		t.Fatal(err)
	}
	if other.Skills[0].Path == skill.Path {
		t.Fatal("different tenants shared a materialized path")
	}
}

func TestMaterializeSupportsPlainTar(t *testing.T) {
	layer := buildLayer(t, false, []tarEntry{{name: "README.md", body: "plain"}})
	registry := newFakeRegistry(t, "skills/plain", layer, digestOf(layer))
	materializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL}
	result, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{Image: registry.imageRef()}})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(result.Skills[0].Path, "README.md"))
	if err != nil || string(data) != "plain" {
		t.Fatalf("content=%q err=%v", data, err)
	}
}

func TestMaterializeRejectsDigestMismatch(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "ok"}})
	registry := newFakeRegistry(t, "skills/demo", layer, digestOf(layer))
	materializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL}

	// Manifest digest mismatch.
	badManifestRef := domain.SkillRef{Image: "registry.test/skills/demo@" + strings.Repeat("0", 64)}
	badManifestRef.Image = "registry.test/skills/demo@sha256:" + strings.Repeat("0", 64)
	if _, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{badManifestRef}); !errors.Is(err, domain.ErrSkillDigestMismatch) {
		t.Fatalf("manifest mismatch err = %v", err)
	}

	// Blob digest mismatch: manifest is correctly digest-pinned but the layer
	// bytes served for the declared digest do not hash to it.
	registry.mu.Lock()
	registry.blobs[digestOf(layer)] = append([]byte(nil), layer...)
	registry.blobs[digestOf(layer)][len(registry.blobs[digestOf(layer)])-1] ^= 0xff
	registry.mu.Unlock()
	if _, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{{Image: registry.imageRef()}}); !errors.Is(err, domain.ErrSkillDigestMismatch) {
		t.Fatalf("blob mismatch err = %v", err)
	}
}

func TestMaterializeRejectsSizeLimit(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: strings.Repeat("a", 2048)}})
	registry := newFakeRegistry(t, "skills/demo", layer, digestOf(layer))
	materializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL, MaxBlobBytes: 1}
	if _, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{{Image: registry.imageRef()}}); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("blob size limit err = %v", err)
	}
	registry2 := newFakeRegistry(t, "skills/demo", layer, digestOf(layer))
	materializer2 := &Materializer{Root: tempDir(t), RegistryURL: registry2.server.URL, MaxManifestBytes: 16}
	if _, err := materializer2.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{{Image: registry2.imageRef()}}); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("manifest size limit err = %v", err)
	}
}

func TestMaterializeRejectsUnsafeArchiveEntries(t *testing.T) {
	cases := []struct {
		name  string
		entry tarEntry
	}{
		{"path traversal", tarEntry{name: "../evil.txt", body: "x"}},
		{"nested traversal", tarEntry{name: "dir/../../evil.txt", body: "x"}},
		{"absolute path", tarEntry{name: "/etc/passwd", body: "x"}},
		{"symlink", tarEntry{name: "link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
		{"hardlink", tarEntry{name: "hard", typeflag: tar.TypeLink, linkname: "SKILL.md"}},
		{"reserved marker", tarEntry{name: markerFileName, body: "x"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			layer := buildLayer(t, true, []tarEntry{tc.entry})
			registry := newFakeRegistry(t, "skills/unsafe", layer, digestOf(layer))
			root := tempDir(t)
			materializer := &Materializer{Root: root, RegistryURL: registry.server.URL}
			agentID := uuid.New()
			if _, err := materializer.Materialize(context.Background(), "tenant", agentID, []domain.SkillRef{{Image: registry.imageRef()}}); !errors.Is(err, domain.ErrSkillUnsafeArchive) {
				t.Fatalf("unsafe entry err = %v", err)
			}
			if err := filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if !entry.IsDir() {
					t.Fatalf("unsafe archive produced a file at %s", current)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMaterializeCredentialUnavailableDoesNotLeakSecret(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "ok"}})
	registry := newFakeRegistry(t, "skills/demo", layer, digestOf(layer))
	registry.status = http.StatusUnauthorized
	materializer := &Materializer{
		Root: tempDir(t), RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {
			Host: urlHostPort(registry.server.URL), Username: "user", Password: "never-return-this-secret",
		}},
	}
	if _, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{{Image: registry.imageRef(), CredentialRef: "missing"}}); !errors.Is(err, domain.ErrSkillCredentialUnavailable) {
		t.Fatalf("missing credential err = %v", err)
	}
	_, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{{Image: registry.imageRef(), CredentialRef: "cred"}})
	if err == nil {
		t.Fatal("expected registry auth failure")
	}
	if strings.Contains(err.Error(), "never-return-this-secret") || strings.Contains(err.Error(), "Authorization") {
		t.Fatalf("error leaked credential: %v", err)
	}
	headers := registry.headers()
	if len(headers) == 0 || !strings.HasPrefix(headers[0], "Basic ") {
		t.Fatalf("expected basic auth header, got %#v", headers)
	}
}

func TestMaterializeRejectsInvalidManifest(t *testing.T) {
	manifest := []byte(`{"schemaVersion":1}`)
	digest := digestOf(manifest)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/manifests/"+digest) {
			_, _ = w.Write(manifest)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	materializer := &Materializer{Root: tempDir(t), RegistryURL: server.URL}
	ref := domain.SkillRef{Image: fmt.Sprintf("registry.test/skills/bad@%s", digest)}
	if _, err := materializer.Materialize(context.Background(), "t", uuid.New(), []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillInvalidArtifact) {
		t.Fatalf("invalid manifest err = %v", err)
	}
}

func TestMaterializeCredentialHostScoping(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "ok"}})
	registry := newFakeRegistry(t, "skills/host", layer, digestOf(layer))
	wantBasic := "Basic " + "dXNlcjpwYXNz"
	registry.mu.Lock()
	registry.status = 0
	registry.mu.Unlock()
	// Credential scoped to a different host must fail before any request.
	mismatch := &Materializer{
		Root: tempDir(t), RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {Host: "other.example", Username: "user", Password: "pass"}},
	}
	if _, err := mismatch.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{
		Image: registry.imageRef(), CredentialRef: "cred",
	}}); !errors.Is(err, domain.ErrSkillCredentialUnavailable) {
		t.Fatalf("mismatched host credential err = %v, want unavailable", err)
	}
	if len(registry.headers()) != 0 {
		t.Fatalf("mismatched credential reached registry: %#v", registry.headers())
	}

	// A credential scoped to the exact registry host is sent.
	registry.mu.Lock()
	registry.status = 0
	registry.mu.Unlock()
	original := registry.server.Config.Handler
	var first sync.Once
	registry.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first.Do(func() {
			w.Header().Set("WWW-Authenticate", `Basic realm="fake"`)
			w.WriteHeader(http.StatusUnauthorized)
		})
		if r.Header.Get("Authorization") != wantBasic {
			// A forced 401 above is handled by the client retry; subsequent
			// requests must carry the scoped Basic credential.
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		original.ServeHTTP(w, r)
	})
	matched := &Materializer{
		Root: tempDir(t), RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {Host: urlHostPort(registry.server.URL), Username: "user", Password: "pass"}},
	}
	if _, err := matched.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{
		Image: registry.imageRef(), CredentialRef: "cred",
	}}); err != nil {
		t.Fatalf("matched credential materialization failed: %v", err)
	}
	headers := registry.headers()
	if len(headers) == 0 {
		t.Fatal("matched credential was not sent")
	}
	foundBasic := false
	for _, header := range headers {
		if header == wantBasic {
			foundBasic = true
		}
	}
	if !foundBasic {
		t.Fatalf("matched credential headers = %#v", headers)
	}
}

func TestMaterializeCachedArtifactStillRequiresValidCredential(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "cache"}})
	registry := newFakeRegistry(t, "skills/cache", layer, digestOf(layer))
	agentID := uuid.New()
	root := tempDir(t)
	base := &Materializer{
		Root: root, RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {Host: urlHostPort(registry.server.URL), Token: "secret"}},
	}
	ref := domain.SkillRef{Image: registry.imageRef(), CredentialRef: "cred"}
	if _, err := base.Materialize(context.Background(), "tenant", agentID, []domain.SkillRef{ref}); err != nil {
		t.Fatal(err)
	}
	// A cached digest must not bypass credential resolution/host checking.
	missing := &Materializer{Root: root, RegistryURL: registry.server.URL}
	if _, err := missing.Materialize(context.Background(), "tenant", agentID, []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillCredentialUnavailable) {
		t.Fatalf("cached missing credential err = %v, want unavailable", err)
	}
	mismatch := &Materializer{
		Root: root, RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {Host: "other.example", Token: "secret"}},
	}
	if _, err := mismatch.Materialize(context.Background(), "tenant", agentID, []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillCredentialUnavailable) {
		t.Fatalf("cached mismatched host credential err = %v, want unavailable", err)
	}
	// Valid credential still reuses the cache without network.
	before := registry.manifestHit + registry.blobHit
	if _, err := base.Materialize(context.Background(), "tenant", agentID, []domain.SkillRef{ref}); err != nil {
		t.Fatal(err)
	}
	if registry.manifestHit+registry.blobHit != before {
		t.Fatal("valid cached credential triggered network")
	}
}

func TestBoundedReaderExactLimitAndOverflow(t *testing.T) {
	reader := &boundedReader{reader: strings.NewReader("12345"), remaining: 5}
	data, err := io.ReadAll(reader)
	if err != nil || string(data) != "12345" {
		t.Fatalf("exact-limit read data=%q err=%v", data, err)
	}
	overflow := &boundedReader{reader: strings.NewReader("123456"), remaining: 5}
	if _, err := io.ReadAll(overflow); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("overflow err = %v, want size limit", err)
	}
}
