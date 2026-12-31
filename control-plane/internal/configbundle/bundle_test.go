package configbundle

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/google/uuid"
)

const demoDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
const demoImage = "registry.example/ns/skill@" + demoDigest
const demoConfig = `{"prompt":"你好","skills":[{"image":"` + demoImage + `","name":"demo"}]}`

func discardBundle(context.Context, db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
	return db.VelaConfigBundle{}, nil
}

func TestSpecVectors(t *testing.T) {
	const legacy = `{"toolConfig":{"allow":["shell"],"deny":["shell"],"extension":{"x":1}}}`
	for _, tt := range []struct {
		name, config, digest, manifest string
	}{
		{"empty", "{}", "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
			`{"schemaVersion":1,"configDigest":"%s","skills":[]}`},
		{"legacy policy", legacy, digest(legacy), `{"schemaVersion":1,"configDigest":"%s","skills":[]}`},
		{"demo", demoConfig, "sha256:38c4b5485e6c13db1a1bc9a91d4fc814bdd002a47f59685ff028d8d991575d03",
			`{"schemaVersion":1,"configDigest":"%s","skills":[{"name":"demo","image":"` + demoImage + `","digest":"` + demoDigest + `","path":"skills/demo"}]}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var materialized domain.ConfigMaterialization
			if tt.name == "demo" {
				materialized = demoSkill(t.TempDir())
				writeFile(t, filepath.Join(materialized.Skills[0].Path, "SKILL.md"), "demo instructions")
			}
			b := Builder{Record: discardBundle}
			build := func(tenant string) Bundle {
				out, err := b.Build(context.Background(), tenant, []byte(tt.config), tt.digest, materialized)
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			first, retry, other := build("tenant-a"), build("tenant-a"), build("tenant-b")
			if !bytes.Equal(first.Layer, retry.Layer) || first.DiffID != retry.DiffID || first.ContentKey != retry.ContentKey {
				t.Fatal("identical builds produced different layers or keys")
			}
			if bytes.Equal(first.Layer, other.Layer) || first.DiffID == other.DiffID || first.ContentKey == other.ContentKey ||
				!bytes.Equal(first.Manifest, other.Manifest) || first.DiffID != digest(first.Layer) {
				t.Fatal("layer, manifest, diffID or content key has incorrect tenant isolation")
			}
			files := readLayer(t, first.Layer)
			root := "revisions/sha256-" + strings.TrimPrefix(tt.digest, "sha256:")
			if files[root+"/config.json"] != tt.config || digest(files[root+"/config.json"]) != tt.digest ||
				files[root+"/manifest.json"] != string(first.Manifest) || string(first.Manifest) != fmt.Sprintf(tt.manifest, tt.digest) {
				t.Fatalf("layer does not match spec vector: %v", files)
			}
			if tt.name == "demo" && files[root+"/skills/demo/SKILL.md"] != "demo instructions" {
				t.Fatal("layer did not contain the materialized skill")
			}
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	b := Builder{Record: discardBundle}
	for _, input := range []string{"{}\n", "\uFEFF{}", `{"prompt": "\u4f60"}`, `null`} {
		if _, err := b.Build(context.Background(), "tenant", []byte(input), digest(input), domain.ConfigMaterialization{}); !errors.Is(err, domain.ErrInvalidConfig) {
			t.Errorf("accepted non-JCS or non-object config %q: %v", input, err)
		}
	}
	if _, err := b.Build(context.Background(), "tenant", []byte("{}"), demoDigest, domain.ConfigMaterialization{}); !errors.Is(err, domain.ErrInvalidConfig) {
		t.Errorf("accepted config with wrong digest: %v", err)
	}
}

func TestSkillOrderDoesNotChangeBundle(t *testing.T) {
	otherDigest := digest("other")
	otherImage := "registry.example/ns/other@" + otherDigest
	config := fmt.Sprintf(`{"skills":[{"image":%q,"name":"demo"},{"image":%q,"name":"other"}]}`, demoImage, otherImage)
	materialized := demoSkill(t.TempDir())
	materialized.Skills = append(materialized.Skills, domain.MaterializedSkill{Name: "other", Image: otherImage, Digest: otherDigest, Path: t.TempDir()})
	b := Builder{Record: discardBundle}
	want := digest(fmt.Sprintf(`["tenant",%q,[%q,%q],1]`, digest(config), demoDigest, otherDigest))
	var layer []byte
	for range 2 {
		bundle, err := b.Build(context.Background(), "tenant", []byte(config), digest(config), materialized)
		if err != nil || bundle.ContentKey != want || (layer != nil && !bytes.Equal(layer, bundle.Layer)) {
			t.Fatalf("skill input order changed the sorted content key or layer bytes: %v", err)
		}
		layer = bundle.Layer
		slices.Reverse(materialized.Skills)
	}
}

func TestExtractedSizeLimits(t *testing.T) {
	file := filepath.Join(t.TempDir(), "skill")
	writeFile(t, file, "")
	for _, size := range []int64{maxSkillBytes, maxSkillBytes + 1} {
		if err := os.Truncate(file, size); err != nil {
			t.Fatal(err)
		}
		var entries []archiveEntry
		budget := int64(maxSkillBytes)
		err := collectSkill(context.Background(), filepath.Dir(file), "skills/demo", &entries, &budget)
		if size == maxSkillBytes && (err != nil || budget != 0) ||
			size > maxSkillBytes && (!errors.Is(err, domain.ErrSkillSizeLimit) || budget != maxSkillBytes) {
			t.Fatalf("skills size %d: remaining budget %d, error %v", size, budget, err)
		}
	}
	if at, over := checkRevisionSize(maxRevisionBytes), checkRevisionSize(maxRevisionBytes+1); at != nil || !errors.Is(over, domain.ErrSkillSizeLimit) {
		t.Fatalf("revision limit: at cap %v, over cap %v", at, over)
	}
}

func TestInvalidSkill(t *testing.T) {
	root, oversized := t.TempDir(), t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	large := filepath.Join(oversized, "large")
	writeFile(t, large, "")
	if err := os.Truncate(large, maxRevisionBytes); err != nil {
		t.Fatal(err)
	}
	b := Builder{Record: discardBundle}
	for _, tc := range []struct {
		name string
		edit func(m *domain.ConfigMaterialization)
		want error
	}{
		{"name", func(m *domain.ConfigMaterialization) { m.Skills[0].Name = "Demo" }, domain.ErrInvalidSkillReference},
		{"absolute archive path", func(m *domain.ConfigMaterialization) { m.Skills[0].Name = "/demo" }, domain.ErrInvalidSkillReference},
		{"archive traversal", func(m *domain.ConfigMaterialization) { m.Skills[0].Name = "../demo" }, domain.ErrInvalidSkillReference},
		{"local traversal", func(m *domain.ConfigMaterialization) { m.Skills[0].Path += "/../demo" }, domain.ErrSkillUnsafeArchive},
		{"symlink", func(m *domain.ConfigMaterialization) { m.Skills[0].Path = root }, domain.ErrSkillUnsafeArchive},
		{"oversized", func(m *domain.ConfigMaterialization) { m.Skills[0].Path = oversized }, domain.ErrSkillSizeLimit},
		{"missing skill", func(m *domain.ConfigMaterialization) { m.Skills = nil }, domain.ErrSkillsNotMaterialized},
		{"duplicate skill", func(m *domain.ConfigMaterialization) { m.Skills = append(m.Skills, m.Skills[0]) }, domain.ErrConfigConflict},
		{"wrong digest", func(m *domain.ConfigMaterialization) { m.Skills[0].Digest = digest("different") }, domain.ErrConfigConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := demoSkill(t.TempDir())
			tc.edit(&m)
			if _, err := b.Build(context.Background(), "tenant", []byte(demoConfig), digest(demoConfig), m); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestConflictingSkillContent(t *testing.T) {
	var recorded string
	b := Builder{Record: func(_ context.Context, record db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
		if record.TenantID == "tenant-a" {
			if recorded != "" && recorded != record.LayerDiffID {
				return db.VelaConfigBundle{}, domain.ErrConfigConflict
			}
			recorded = record.LayerDiffID
		}
		return db.VelaConfigBundle{}, nil
	}}
	root := t.TempDir()
	name := filepath.Join(root, "SKILL.md")
	build := func(tenant string) error {
		_, err := b.Build(context.Background(), tenant, []byte(demoConfig), digest(demoConfig), demoSkill(root))
		return err
	}
	writeFile(t, name, "first")
	if err := build("tenant-a"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, name, "other")
	if err := build("tenant-a"); !errors.Is(err, domain.ErrConfigConflict) {
		t.Fatalf("accepted different contents with the same config digest and skill pin: %v", err)
	}
	if err := build("tenant-b"); err != nil {
		t.Fatal(err)
	}
}

func TestSkillContentDigestIgnoresLayerEncoding(t *testing.T) {
	config := fileEntry("revision/config.json", []byte("{}"))
	skill := fileEntry("revision/skills/demo/SKILL.md", []byte("first"))
	build := func(marker string) ([]byte, string) {
		t.Helper()
		config.header.PAXRecords = map[string]string{tenantPAXKey: marker}
		layer, content, err := writeLayer(context.Background(), []archiveEntry{config, skill}, "revision/skills/")
		if err != nil {
			t.Fatal(err)
		}
		return layer, content
	}
	firstLayer, firstContent := build("format-1")
	secondLayer, secondContent := build("format-2")
	if bytes.Equal(firstLayer, secondLayer) || firstContent != secondContent {
		t.Fatal("PAX changes must alter the layer and preserve the skill content digest")
	}
	skill.data = []byte("other")
	_, changedContent := build("format-2")
	if changedContent == firstContent {
		t.Fatal("changed skill bytes retained the prior content digest")
	}
}

func TestMaterializerCredentialsAndCacheStayOutOfBundle(t *testing.T) {
	ctx := context.Background()
	layer, _, err := writeLayer(ctx, []archiveEntry{fileEntry("SKILL.md", []byte("demo skill"))}, "")
	if err != nil {
		t.Fatal(err)
	}
	const password = "registry-password-sentinel"
	artifact := fmt.Sprintf(`{"schemaVersion":2,"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":%q,"size":%d}]}`, digest(layer), len(layer))
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, pass, ok := r.BasicAuth(); !ok || user != "puller" || pass != password {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v2/ns/demo/manifests/" + digest(artifact):
			_, _ = io.WriteString(w, artifact)
		case "/v2/ns/demo/blobs/" + digest(layer):
			_, _ = w.Write(layer)
		default:
			http.NotFound(w, r)
		}
	}))
	defer registry.Close()

	t.Setenv("CONTROL_ADMIN_TOKEN", "control-plane-token-sentinel")
	t.Setenv("TEST_ACTOR_CREDENTIAL", "actor-credential-value-sentinel")
	profiles := filepath.Join(t.TempDir(), "profiles.json")
	writeFile(t, profiles, `{"test":{"credentialEnv":{"actor":"TEST_ACTOR_CREDENTIAL"},"egressRules":[{"tlsPassthrough":{"hostnames":["egress-sentinel.example"]}}]}}`)
	t.Setenv("CONTROL_ACTOR_PROFILES_FILE", profiles)
	root := filepath.Join(t.TempDir(), "cache-path-sentinel")
	m := skills.NewMaterializer(root)
	m.RegistryURL = registry.URL
	m.Credentials = map[string]skills.Credential{"registry-ref": {Host: registry.URL, Username: "puller", Password: password}}
	image := strings.TrimPrefix(registry.URL, "http://") + "/ns/demo@" + digest(artifact)
	config := `{"skills":[{"credentialRef":"registry-ref","image":"` + image + `"}]}`
	materialized, err := m.Materialize(ctx, "tenant", uuid.New(), []domain.SkillRef{{Image: image, CredentialRef: "registry-ref"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(materialized.Skills[0].Path, 0o755) })
	b := Builder{Record: discardBundle}
	out, err := b.Build(ctx, "tenant", []byte(config), digest(config), materialized)
	if err != nil {
		t.Fatal(err)
	}
	for _, sentinel := range []string{password, "control-plane-token-sentinel", "actor-credential-value-sentinel",
		"egress-sentinel.example", "credentialEnv", "egressRules", "cache-path-sentinel", ".vela-skill.json"} {
		if bytes.Contains(out.Layer, []byte(sentinel)) || bytes.Contains(out.Manifest, []byte(sentinel)) {
			t.Errorf("bundle contains %q", sentinel)
		}
	}
	if !bytes.Contains(out.Layer, []byte(config)) || bytes.Contains(out.Manifest, []byte("registry-ref")) {
		t.Fatal("credentialRef must be preserved only in config.json")
	}
}

func demoSkill(root string) domain.ConfigMaterialization {
	return domain.ConfigMaterialization{Skills: []domain.MaterializedSkill{{Name: "demo", Image: demoImage, Digest: demoDigest, Path: root}}}
}

func writeFile(t *testing.T, name, data string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readLayer(t *testing.T, layer []byte) map[string]string {
	t.Helper()
	files := make(map[string]string)
	archive := tar.NewReader(bytes.NewReader(layer))
	previous := ""
	for {
		h, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return files
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name <= previous || h.Uid != 0 || h.Gid != 0 || h.ModTime.Unix() != 0 {
			t.Fatalf("unordered entry or nondeterministic metadata: %+v", h)
		}
		previous = h.Name
		if h.Typeflag == tar.TypeDir && h.Mode == 0o555 {
			continue
		}
		if h.Typeflag != tar.TypeReg || h.Mode != 0o444 {
			t.Fatalf("unexpected archive entry type or mode: %+v", h)
		}
		payload, err := io.ReadAll(archive)
		if err != nil {
			t.Fatal(err)
		}
		files[h.Name] = string(payload)
	}
}
