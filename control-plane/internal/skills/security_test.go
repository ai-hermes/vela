package skills

import (
	"archive/tar"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type recordedRegistry struct {
	mu           sync.Mutex
	server       *httptest.Server
	repo         string
	manifest     []byte
	manifestDig  string
	blobs        map[string][]byte
	manifestAuth []string
	blobAuth     []string
	accepts      []string
	tokenAuth    []string
	tokenHits    int
	challenges   int
	requireAuth  string
	tokenRealm   string
}

func newRecordedRegistry(t *testing.T, repo string, layer []byte) *recordedRegistry {
	t.Helper()
	manifest, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    digestOf(layer),
			"size":      len(layer),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	registry := &recordedRegistry{
		repo: repo, manifest: manifest, manifestDig: digestOf(manifest),
		blobs: map[string][]byte{digestOf(layer): layer},
	}
	registry.server = httptest.NewServer(http.HandlerFunc(registry.serve))
	t.Cleanup(registry.server.Close)
	return registry
}

func (r *recordedRegistry) serve(w http.ResponseWriter, request *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accepts = append(r.accepts, request.Header.Get("Accept"))
	if request.URL.Path == "/token" {
		r.tokenHits++
		r.tokenAuth = append(r.tokenAuth, request.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"token":"bearer-token-123"}`))
		return
	}
	auth := request.Header.Get("Authorization")
	if r.requireAuth != "" && auth != r.requireAuth {
		r.challenges++
		if request.URL.Path == "/token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(r.requireAuth, "Bearer ") {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="fake-registry",scope="repository:%s:pull"`, r.server.URL, r.repo))
		} else {
			w.Header().Set("WWW-Authenticate", `Basic realm="fake-registry"`)
		}
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	manifestPrefix := "/v2/" + r.repo + "/manifests/"
	blobPrefix := "/v2/" + r.repo + "/blobs/"
	switch {
	case strings.HasPrefix(request.URL.Path, manifestPrefix):
		r.manifestAuth = append(r.manifestAuth, auth)
		_, _ = w.Write(r.manifest)
	case strings.HasPrefix(request.URL.Path, blobPrefix):
		r.blobAuth = append(r.blobAuth, auth)
		blob, ok := r.blobs[strings.TrimPrefix(request.URL.Path, blobPrefix)]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(blob)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (r *recordedRegistry) imageRef() string {
	return "registry.test/" + r.repo + "@" + r.manifestDig
}

func TestMaterializeBearerChallengeTokenFlowAndPrivateTokenAuth(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "secure"}})
	registry := newRecordedRegistry(t, "skills/secure", layer)
	registry.requireAuth = "Bearer bearer-token-123"
	materializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL}
	result, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{Image: registry.imageRef()}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Skills) != 1 {
		t.Fatalf("skills = %#v", result.Skills)
	}
	registry.mu.Lock()
	challenges, tokenHits := registry.challenges, registry.tokenHits
	manifestAuth := append([]string(nil), registry.manifestAuth...)
	blobAuth := append([]string(nil), registry.blobAuth...)
	accepts := append([]string(nil), registry.accepts...)
	registry.mu.Unlock()
	if challenges == 0 || tokenHits != 1 {
		t.Fatalf("challenges=%d tokenHits=%d, want challenge and one cached token", challenges, tokenHits)
	}
	if len(manifestAuth) != 1 || manifestAuth[0] != "Bearer bearer-token-123" {
		t.Fatalf("manifest auth = %#v", manifestAuth)
	}
	if len(blobAuth) != 1 || blobAuth[0] != "Bearer bearer-token-123" {
		t.Fatalf("blob auth = %#v", blobAuth)
	}
	foundManifestAccept := false
	for _, accept := range accepts {
		if strings.Contains(accept, "application/vnd.oci.image.index.v1+json") &&
			strings.Contains(accept, "application/vnd.oci.image.manifest.v1+json") &&
			strings.Contains(accept, "application/vnd.docker.distribution.manifest.v2+json") {
			foundManifestAccept = true
		}
	}
	if !foundManifestAccept {
		t.Fatalf("manifest Accept header missing OCI/Docker media types: %#v", accepts)
	}
	raw, _ := json.Marshal(result)
	if strings.Contains(string(raw), "bearer-token-123") {
		t.Fatalf("result leaked token: %s", raw)
	}

	// Private token flow: token endpoint requires Basic credentials.
	registry2 := newRecordedRegistry(t, "skills/private", layer)
	registry2.requireAuth = "Bearer bearer-token-123"
	registry2.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		registry2.mu.Lock()
		defer registry2.mu.Unlock()
		if request.URL.Path == "/token" {
			registry2.tokenHits++
			registry2.tokenAuth = append(registry2.tokenAuth, request.Header.Get("Authorization"))
			want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:secret-pass"))
			if request.Header.Get("Authorization") != want {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"access_token":"bearer-token-123"}`))
			return
		}
		auth := request.Header.Get("Authorization")
		if auth != "Bearer bearer-token-123" {
			registry2.challenges++
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="fake",scope="repository:%s:pull"`, registry2.server.URL, registry2.repo))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(request.URL.Path, "/v2/"+registry2.repo+"/manifests/") {
			registry2.manifestAuth = append(registry2.manifestAuth, auth)
			_, _ = w.Write(registry2.manifest)
			return
		}
		if strings.HasPrefix(request.URL.Path, "/v2/"+registry2.repo+"/blobs/") {
			registry2.blobAuth = append(registry2.blobAuth, auth)
			_, _ = w.Write(registry2.blobs[strings.TrimPrefix(request.URL.Path, "/v2/"+registry2.repo+"/blobs/")])
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	privateMaterializer := &Materializer{
		Root: tempDir(t), RegistryURL: registry2.server.URL,
		Credentials: map[string]Credential{"private": {
			Host: urlHostPort(registry2.server.URL), Username: "user", Password: "secret-pass",
		}},
	}
	if _, err := privateMaterializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{
		Image: registry2.imageRef(), CredentialRef: "private",
	}}); err != nil {
		t.Fatalf("private bearer materialization failed without leaking secret: %v", err)
	}
	registry2.mu.Lock()
	tokenAuth := append([]string(nil), registry2.tokenAuth...)
	registry2.mu.Unlock()
	if len(tokenAuth) != 1 || !strings.HasPrefix(tokenAuth[0], "Basic ") {
		t.Fatalf("token endpoint auth = %#v", tokenAuth)
	}
}

func TestMaterializePrivateBasicAuth401RetryAndEmptyCredential(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "basic"}})
	registry := newRecordedRegistry(t, "skills/basic", layer)
	wantBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	registry.requireAuth = wantBasic
	// Force a single 401 Basic challenge even when Basic was sent proactively.
	var first sync.Once
	original := registry.server.Config.Handler
	registry.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/token" {
			forced := false
			first.Do(func() { forced = true })
			if forced {
				w.Header().Set("WWW-Authenticate", `Basic realm="fake"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
		}
		original.ServeHTTP(w, request)
	})
	materializer := &Materializer{
		Root: tempDir(t), RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"cred": {
			Host: urlHostPort(registry.server.URL), Username: "user", Password: "pass",
		}},
	}
	if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{
		Image: registry.imageRef(), CredentialRef: "cred",
	}}); err != nil {
		t.Fatal(err)
	}
	registry.mu.Lock()
	manifestAuth := append([]string(nil), registry.manifestAuth...)
	registry.mu.Unlock()
	if len(manifestAuth) == 0 || manifestAuth[0] != wantBasic {
		t.Fatalf("manifest auth = %#v, want Basic retry", manifestAuth)
	}

	// Empty credential is cleaned up: never send Basic Og==.
	registry.mu.Lock()
	registry.requireAuth = ""
	registry.manifestAuth = nil
	registry.blobAuth = nil
	registry.mu.Unlock()
	emptyMaterializer := &Materializer{
		Root: tempDir(t), RegistryURL: registry.server.URL,
		Credentials: map[string]Credential{"empty": {}},
	}
	if _, err := emptyMaterializer.Materialize(context.Background(), "tenant2", uuid.New(), []domain.SkillRef{{
		Image: registry.imageRef(), CredentialRef: "empty",
	}}); err != nil {
		t.Fatal(err)
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	for _, header := range append(append([]string(nil), registry.manifestAuth...), registry.blobAuth...) {
		if header != "" || header == "Basic Og==" {
			t.Fatalf("empty credential sent Authorization %q", header)
		}
	}
}

func TestMaterializeRedirectToCDNValidatedAndDropsCredentials(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "cdn"}})
	layerDigest := digestOf(layer)
	manifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    layerDigest, "size": len(layer),
		}},
	})
	manifestDigest := digestOf(manifest)
	var cdnAuth []string
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		cdnAuth = append(cdnAuth, request.Header.Get("Authorization"))
		if request.URL.Path == "/cdn/"+layerDigest {
			_, _ = w.Write(layer)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer cdn.Close()
	var registryAuth []string
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		registryAuth = append(registryAuth, request.Header.Get("Authorization"))
		repo := "skills/cdn"
		switch {
		case strings.HasPrefix(request.URL.Path, "/v2/"+repo+"/manifests/"):
			_, _ = w.Write(manifest)
		case strings.HasPrefix(request.URL.Path, "/v2/"+repo+"/blobs/"):
			w.Header().Set("Location", cdn.URL+"/cdn/"+layerDigest)
			w.WriteHeader(http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer registry.Close()
	materializer := &Materializer{
		Root: tempDir(t), RegistryURL: registry.URL,
		RegistryAllowlist: []string{cdn.URL},
		Credentials:       map[string]Credential{"cdn": {Host: urlHostPort(registry.URL), Token: "cdn-secret-token"}},
	}
	ref := domain.SkillRef{Image: "registry.test/skills/cdn@" + manifestDigest, CredentialRef: "cdn"}
	if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{ref}); err != nil {
		t.Fatal(err)
	}
	if len(cdnAuth) == 0 {
		t.Fatal("CDN was not fetched")
	}
	for _, header := range cdnAuth {
		if header != "" {
			t.Fatalf("redirected CDN request leaked Authorization %q", header)
		}
	}
	for _, header := range registryAuth {
		if header != "Bearer cdn-secret-token" {
			t.Fatalf("registry auth = %q", header)
		}
	}

	// Redirect to a host not in the allowlist is rejected.
	forbidden := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer forbidden.Close()
	badRegistry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "/manifests/") {
			_, _ = w.Write(manifest)
			return
		}
		w.Header().Set("Location", forbidden.URL+"/forbidden")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer badRegistry.Close()
	badMaterializer := &Materializer{Root: tempDir(t), RegistryURL: badRegistry.URL}
	badRef := domain.SkillRef{Image: "registry.test/skills/cdn@" + manifestDigest}
	if _, err := badMaterializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{badRef}); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
		t.Fatalf("unallowlisted redirect error = %v, want forbidden", err)
	}
}

func TestMaterializeSSRFBlocksPrivateIPsAndRespectsAllowlist(t *testing.T) {
	if !isForbiddenIP(net.ParseIP("127.0.0.1")) || !isForbiddenIP(net.ParseIP("10.1.2.3")) ||
		!isForbiddenIP(net.ParseIP("192.168.1.1")) || !isForbiddenIP(net.ParseIP("169.254.169.254")) ||
		!isForbiddenIP(net.ParseIP("0.0.0.0")) || !isForbiddenIP(net.ParseIP("::1")) ||
		!isForbiddenIP(net.ParseIP("fe80::1")) || !isForbiddenIP(net.ParseIP("::ffff:127.0.0.1")) {
		t.Fatal("expected private/loopback/link-local/unspecified/mapped IPs to be forbidden")
	}
	if isForbiddenIP(net.ParseIP("93.184.216.34")) || isForbiddenIP(net.ParseIP("2606:2800:220:1:248:1893:25c8:1946")) {
		t.Fatal("public IP classified as forbidden")
	}
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "ok"}})
	manifest, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    digestOf(layer), "size": len(layer),
		}},
	})
	digest := digestOf(manifest)
	for _, registry := range []string{"127.0.0.1:1", "10.0.0.1:443", "169.254.169.254:80", "0.0.0.0:80"} {
		materializer := &Materializer{Root: tempDir(t)}
		ref := domain.SkillRef{Image: registry + "/skills/demo@" + digest}
		if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
			t.Fatalf("private registry %s error = %v, want forbidden", registry, err)
		}
	}
	// Allowlist rejects non-listed hosts before any connection.
	restricted := &Materializer{Root: tempDir(t), RegistryAllowlist: []string{"allowed.example"}}
	if _, err := restricted.Materialize(context.Background(), "tenant", uuid.New(),
		[]domain.SkillRef{{Image: "denied.example/skills/demo@" + digest}}); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
		t.Fatalf("unlisted host error = %v, want forbidden", err)
	}
	if err := (&Materializer{RegistryAllowlist: []string{"registry.example"}}).validateRequestURL(mustURL("http://registry.example/v2/"), mustRules(&Materializer{RegistryAllowlist: []string{"registry.example"}})); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
		t.Fatalf("plain host allowlist allowed HTTP: %v", err)
	}
	if err := (&Materializer{}).validateRequestURL(mustURL("http://public.example/v2/"), nil); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
		t.Fatalf("default settings allowed HTTP: %v", err)
	}
	if err := (&Materializer{}).validateRequestURL(mustURL("https://public.example/v2/"), nil); err != nil {
		t.Fatalf("default HTTPS public URL rejected: %v", err)
	}

	// Explicit allowlist entry for the httptest loopback origin permits HTTP+private.
	registry := newRecordedRegistry(t, "skills/allowed", layer)
	materializer := &Materializer{
		Root: tempDir(t), RegistryAllowlist: []string{registry.server.URL},
	}
	imageRegistry := strings.TrimPrefix(registry.server.URL, "http://")
	ref := domain.SkillRef{Image: imageRegistry + "/skills/allowed@" + registry.manifestDig}
	if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{ref}); err != nil {
		t.Fatalf("explicitly allowlisted loopback registry failed: %v", err)
	}

	// Proxy environment variables are ignored.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	proxyMaterializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL}
	if _, err := proxyMaterializer.Materialize(context.Background(), "tenant", uuid.New(),
		[]domain.SkillRef{{Image: registry.imageRef()}}); err != nil {
		t.Fatalf("materializer inherited proxy env: %v", err)
	}
}

func mustURL(raw string) *url.URL {
	parsed, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return parsed
}

func mustRules(m *Materializer) []allowlistRule {
	rules, err := m.effectiveAllowlist()
	if err != nil {
		panic(err)
	}
	return rules
}

func TestMaterializeDockerHubRegistryMapping(t *testing.T) {
	materializer := &Materializer{}
	cases := map[string]string{
		"docker.io":       "https://registry-1.docker.io",
		"index.docker.io": "https://registry-1.docker.io",
		"DOCKER.IO":       "https://registry-1.docker.io",
		"ghcr.io":         "https://ghcr.io",
		"docker.io.evil":  "https://docker.io.evil",
	}
	for registry, want := range cases {
		got := materializer.registryBase(domain.SkillImage{Registry: registry})
		if got != want {
			t.Errorf("registryBase(%q) = %q, want %q", registry, got, want)
		}
	}
}

func TestMaterializeLimitsBombsAndSizeValidation(t *testing.T) {
	small := buildLayer(t, true, []tarEntry{{name: "a", body: strings.Repeat("a", 100)}, {name: "b", body: strings.Repeat("b", 100)}})
	registry := newRecordedRegistry(t, "skills/limits", small)
	ref := domain.SkillRef{Image: registry.imageRef()}
	for name, materializer := range map[string]*Materializer{
		"per-entry":     {Root: tempDir(t), RegistryURL: registry.server.URL, MaxEntryBytes: 50},
		"total-extract": {Root: tempDir(t), RegistryURL: registry.server.URL, MaxExtractedBytes: 150},
	} {
		if _, err := materializer.Materialize(context.Background(), "t-"+name, uuid.New(), []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillSizeLimit) {
			t.Fatalf("%s error = %v, want size limit", name, err)
		}
	}
	// The root "." entry counts toward the entry budget.
	rootLayer := buildLayer(t, true, []tarEntry{
		{name: ".", typeflag: tar.TypeDir},
		{name: "SKILL.md", body: "x"},
	})
	rootRegistry := newRecordedRegistry(t, "skills/root", rootLayer)
	// Same manifest digest differs between registries; build fresh ref.
	oneEntry := &Materializer{Root: tempDir(t), RegistryURL: rootRegistry.server.URL, MaxEntries: 1}
	if _, err := oneEntry.Materialize(context.Background(), "tenant", uuid.New(),
		[]domain.SkillRef{{Image: rootRegistry.imageRef()}}); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("root entry not counted error = %v", err)
	}
	twoEntries := &Materializer{Root: tempDir(t), RegistryURL: rootRegistry.server.URL, MaxEntries: 2}
	if _, err := twoEntries.Materialize(context.Background(), "tenant", uuid.New(),
		[]domain.SkillRef{{Image: rootRegistry.imageRef()}}); err != nil {
		t.Fatalf("root + file entries rejected: %v", err)
	}
	// Total download budget spans manifest + blob.
	downloadLimited := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL, MaxTotalDownloadBytes: 16}
	if _, err := downloadLimited.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{ref}); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("total download error = %v", err)
	}
	// Gzip bomb: highly compressed large file is rejected by per-entry bound before extracting.
	bombLayer := buildLayer(t, true, []tarEntry{{name: "bomb", body: strings.Repeat("\x00", 4<<20)}})
	bombRegistry := newRecordedRegistry(t, "skills/bomb", bombLayer)
	bombMaterializer := &Materializer{Root: tempDir(t), RegistryURL: bombRegistry.server.URL, MaxEntryBytes: 1 << 20}
	if _, err := bombMaterializer.Materialize(context.Background(), "tenant", uuid.New(),
		[]domain.SkillRef{{Image: bombRegistry.imageRef()}}); !errors.Is(err, domain.ErrSkillSizeLimit) {
		t.Fatalf("gzip bomb error = %v", err)
	}

	// Manifest layer with missing/zero size is rejected.
	for _, manifest := range []string{
		fmt.Sprintf(`{"schemaVersion":2,"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"%s","size":0}]}`, digestOf(small)),
		fmt.Sprintf(`{"schemaVersion":2,"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"%s"}]}`, digestOf(small)),
	} {
		raw := []byte(manifest)
		badManifestDigest := digestOf(raw)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			if strings.Contains(request.URL.Path, "/manifests/") {
				_, _ = w.Write(raw)
				return
			}
			_, _ = w.Write(small)
		}))
		materializer := &Materializer{Root: tempDir(t), RegistryURL: server.URL}
		image := "registry.test/skills/bad@" + badManifestDigest
		if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(),
			[]domain.SkillRef{{Image: image}}); !errors.Is(err, domain.ErrSkillInvalidArtifact) {
			t.Fatalf("zero/missing size error = %v, want invalid artifact", err)
		}
		server.Close()
	}
}

func TestMaterializeContextCancellationAndStagingCleanup(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "ok"}})
	registry := newRecordedRegistry(t, "skills/ctx", layer)
	materializer := &Materializer{Root: tempDir(t), RegistryURL: registry.server.URL}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := materializer.Materialize(ctx, "tenant", uuid.New(), []domain.SkillRef{{Image: registry.imageRef()}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error = %v", err)
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		<-request.Context().Done()
	}))
	defer slow.Close()
	slowMaterializer := &Materializer{Root: tempDir(t), RegistryURL: slow.URL}
	timeoutCtx, timeoutCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer timeoutCancel()
	start := time.Now()
	_, err := slowMaterializer.Materialize(timeoutCtx, "tenant", uuid.New(), []domain.SkillRef{{
		Image: "registry.test/skills/slow@sha256:" + strings.Repeat("a", 64),
	}})
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
		t.Fatalf("slow request error = %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("context cancellation did not stop the request promptly")
	}

	// Stale .staging directories are garbage-collected; fresh ones survive.
	root := tempDir(t)
	agentID := uuid.New()
	base := filepath.Join(root, tenantPathComponent("tenant"), agentID.String())
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(base, ".staging-stale")
	if err := os.MkdirAll(stale, 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(stale, old, old); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(base, ".staging-fresh")
	if err := os.MkdirAll(fresh, 0o755); err != nil {
		t.Fatal(err)
	}
	cleanupMaterializer := &Materializer{Root: root, RegistryURL: registry.server.URL, StagingMaxAge: time.Hour}
	if _, err := cleanupMaterializer.Materialize(context.Background(), "tenant", agentID,
		[]domain.SkillRef{{Image: registry.imageRef()}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale staging dir not cleaned: %v", err)
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatalf("fresh staging dir removed: %v", err)
	}
	_ = forceRemoveAll(root)
}

func TestMaterializeManifestIndexSelection(t *testing.T) {
	layer := buildLayer(t, true, []tarEntry{{name: "SKILL.md", body: "index"}})
	child, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"layers": []map[string]any{{
			"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
			"digest":    digestOf(layer), "size": len(layer),
		}},
	})
	childDigest := digestOf(child)
	index, _ := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.index.v1+json",
		"manifests": []map[string]any{
			{"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": digestOf([]byte(`{"other":1}`)), "size": 10,
				"platform": map[string]string{"os": "linux", "architecture": "arm64"}},
			{"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": childDigest, "size": len(child),
				"platform": map[string]string{"os": "linux", "architecture": "amd64"}},
		},
	})
	indexDigest := digestOf(index)
	var requestedManifest string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/manifests/"+indexDigest):
			_, _ = w.Write(index)
		case strings.HasSuffix(request.URL.Path, "/manifests/"+childDigest):
			requestedManifest = childDigest
			_, _ = w.Write(child)
		case strings.Contains(request.URL.Path, "/blobs/"):
			_, _ = w.Write(layer)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	materializer := &Materializer{Root: tempDir(t), RegistryURL: server.URL}
	if _, err := materializer.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{{
		Image: "registry.test/skills/index@" + indexDigest,
	}}); err != nil {
		t.Fatal(err)
	}
	if requestedManifest != childDigest {
		t.Fatalf("requested child manifest = %q, want %q", requestedManifest, childDigest)
	}
}

func TestLoadCredentialsFileAndInline(t *testing.T) {
	dir := tempDir(t)
	path := filepath.Join(dir, "credentials.json")
	if err := os.WriteFile(path, []byte(`{"reg":{"host":"registry.example.com","username":"u","password":"p","token":"t"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	credentials, err := LoadCredentials(path, "")
	if err != nil || credentials["reg"].Password != "p" || credentials["reg"].Host != "registry.example.com" {
		t.Fatalf("file credentials = %#v err=%v", credentials, err)
	}
	inline, err := LoadCredentials("", `{"reg":{"host":"https://registry.example.com","token":"secret-value"}}`)
	if err != nil || inline["reg"].Token != "secret-value" {
		t.Fatalf("inline credentials = %#v err=%v", inline, err)
	}
	if _, err := LoadCredentials(path, `{}`); err == nil {
		t.Fatal("both file and inline credentials accepted")
	}
	_, err = LoadCredentials("", `{"reg":{"password":"never-leak"`)
	if err == nil || strings.Contains(err.Error(), "never-leak") {
		t.Fatalf("invalid credentials error leaked secret: %v", err)
	}
	for _, invalid := range []string{
		`{"reg":{"username":"u","password":"never-leak"}}`,
		`{"reg":{"host":"","username":"u","password":"never-leak"}}`,
		`{"reg":{"host":"https://registry.example.com/path","username":"u","password":"never-leak"}}`,
		`{"reg":{"host":"ftp://registry.example.com","username":"u","password":"never-leak"}}`,
		`{"reg":{"host":"registry.example.com","extra":"never-leak","username":"u"}}`,
	} {
		_, err := LoadCredentials("", invalid)
		if err == nil {
			t.Fatalf("invalid credentials accepted: %s", invalid)
		}
		if strings.Contains(err.Error(), "never-leak") {
			t.Fatalf("invalid credentials error leaked secret: %v", err)
		}
	}
}

func TestCredentialHostScopeMatching(t *testing.T) {
	cases := []struct {
		host   string
		target string
		want   bool
	}{
		{"registry.example.com", "https://registry.example.com/v2/", true},
		{"registry.example.com", "https://registry.example.com:443/v2/", true},
		{"registry.example.com:5000", "https://registry.example.com:5000/v2/", true},
		{"registry.example.com:5000", "https://registry.example.com:5001/v2/", false},
		{"https://registry.example.com", "https://registry.example.com/v2/", true},
		{"https://registry.example.com", "http://registry.example.com/v2/", false},
		{"http://127.0.0.1:5000", "http://127.0.0.1:5000/v2/", true},
		{"http://127.0.0.1:5000", "https://127.0.0.1:5000/v2/", false},
		{"docker.io", "https://registry-1.docker.io/v2/", true},
		{"registry.example.com", "https://other.example.com/v2/", false},
	}
	for _, tc := range cases {
		scope, err := parseCredentialHost(tc.host)
		if err != nil {
			t.Errorf("parseCredentialHost(%q) = %v", tc.host, err)
			continue
		}
		if got := scope.matchesURL(mustURL(tc.target)); got != tc.want {
			t.Errorf("scope %q vs %q = %v, want %v", tc.host, tc.target, got, tc.want)
		}
	}
	for _, invalid := range []string{"", " https://registry.example.com", "https://registry.example.com/path", "https://user@registry.example.com", "registry.example.com?x=1"} {
		if _, err := parseCredentialHost(invalid); err == nil {
			t.Errorf("parseCredentialHost(%q) accepted invalid host", invalid)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestTokenRealmPolicyRejectsForeignAndAllowsKnownOrAllowlisted(t *testing.T) {
	var requested []string
	var authHeaders []string
	client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		requested = append(requested, request.URL.String())
		authHeaders = append(authHeaders, request.Header.Get("Authorization"))
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"token":"realm-token"}`)),
			Request:    request,
		}, nil
	})}
	credential := &Credential{Host: "registry-1.docker.io", Username: "user", Password: "secret-pass"}
	registryURL := mustURL("https://registry-1.docker.io/v2/ns/skill/manifests/sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	session := &fetchSession{m: &Materializer{}, client: client, credential: credential}

	// Foreign public HTTPS realm is rejected with empty allowlist and no
	// request (and therefore no Basic credential) is sent.
	if _, err := session.fetchToken(context.Background(), authChallenge{realm: "https://evil.example/token"}, registryURL); !errors.Is(err, domain.ErrSkillRegistryForbidden) {
		t.Fatalf("foreign realm err = %v, want forbidden", err)
	}
	if len(requested) != 0 {
		t.Fatalf("foreign realm received requests: %v", requested)
	}

	// Same registry host realm is allowed.
	if token, err := session.fetchToken(context.Background(), authChallenge{realm: "https://registry-1.docker.io/token"}, registryURL); err != nil || token != "realm-token" {
		t.Fatalf("same-host realm token=%q err=%v", token, err)
	}
	if len(requested) != 1 || !strings.HasPrefix(authHeaders[0], "Basic ") {
		t.Fatalf("same-host realm requests=%v auth=%v", requested, authHeaders)
	}

	// Known Docker Hub auth realm is allowed with Basic credentials.
	if token, err := session.fetchToken(context.Background(), authChallenge{realm: "https://auth.docker.io/token"}, registryURL); err != nil || token != "realm-token" {
		t.Fatalf("known realm token=%q err=%v", token, err)
	}
	if len(requested) != 2 || !strings.HasPrefix(authHeaders[1], "Basic ") {
		t.Fatalf("known realm requests=%v auth=%v", requested, authHeaders)
	}

	// Explicitly allowlisted foreign realm is allowed.
	rule, err := parseAllowlistRule("https://token.example", false)
	if err != nil {
		t.Fatal(err)
	}
	allowlisted := &fetchSession{m: &Materializer{}, client: client, credential: credential, rules: []allowlistRule{rule}}
	if token, err := allowlisted.fetchToken(context.Background(), authChallenge{realm: "https://token.example/token"}, registryURL); err != nil || token != "realm-token" {
		t.Fatalf("allowlisted realm token=%q err=%v", token, err)
	}
	if len(requested) != 3 || !strings.HasPrefix(authHeaders[2], "Basic ") {
		t.Fatalf("allowlisted realm requests=%v auth=%v", requested, authHeaders)
	}
}

func TestForbiddenIPRangesTable(t *testing.T) {
	forbidden := []string{
		"0.0.0.0", "0.1.2.3", "127.0.0.1", "10.1.2.3", "172.16.0.1", "172.31.255.255",
		"192.168.1.1", "169.254.169.254", "100.64.0.1", "100.127.255.255",
		"198.18.0.1", "198.19.255.255", "224.0.0.1", "240.0.0.1", "255.255.255.255",
		"::", "::1", "fe80::1", "fc00::1", "fd12:3456::1", "ff02::1",
		"::ffff:127.0.0.1", "::ffff:169.254.169.254", "::ffff:10.0.0.1", "::ffff:100.64.0.1",
		"64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "64:ff9b::a00:1",
		"2002:7f00:1::", "2002:a9fe:a9fe::", "2002:a00:1::",
	}
	for _, raw := range forbidden {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("invalid test IP %q", raw)
		}
		if !isForbiddenIP(ip) {
			t.Errorf("isForbiddenIP(%s) = false, want forbidden", raw)
		}
	}
	allowed := []string{
		"8.8.8.8", "1.1.1.1", "93.184.216.34", "100.63.255.255", "100.128.0.0",
		"198.17.255.255", "198.20.0.0",
		"2606:2800:220:1:248:1893:25c8:1946", "2001:4860:4860::8888",
		"64:ff9b::808:808", "2002:808:808::", "::ffff:8.8.8.8",
	}
	for _, raw := range allowed {
		ip := net.ParseIP(raw)
		if ip == nil {
			t.Fatalf("invalid test IP %q", raw)
		}
		if isForbiddenIP(ip) {
			t.Errorf("isForbiddenIP(%s) = true, want allowed", raw)
		}
	}

	allowlistCases := []struct {
		ip           string
		allowPrivate bool
		wantBlocked  bool
	}{
		{"127.0.0.1", true, false},
		{"10.0.0.1", true, false},
		{"100.64.0.1", true, false},
		{"169.254.169.254", true, true},
		{"169.254.169.254", false, true},
		{"64:ff9b::a9fe:a9fe", true, true},
		{"2002:a9fe:a9fe::", true, true},
		{"0.0.0.0", true, true},
		{"::", true, true},
		{"fe80::1", true, true},
		{"224.0.0.1", true, true},
		{"127.0.0.1", false, true},
		{"8.8.8.8", false, false},
	}
	for _, tc := range allowlistCases {
		if got := blockedRegistryAddress(net.ParseIP(tc.ip), tc.allowPrivate); got != tc.wantBlocked {
			t.Errorf("blockedRegistryAddress(%s, allowPrivate=%v) = %v, want %v", tc.ip, tc.allowPrivate, got, tc.wantBlocked)
		}
	}
}
