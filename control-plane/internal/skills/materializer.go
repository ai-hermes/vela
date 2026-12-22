// Package skills implements the control-plane's read-only OCI skill puller.
// It fetches digest-pinned manifests and blobs over the registry v2 API,
// verifies every digest and size, and extracts tar/tar.gz layers into an
// immutable read-only directory keyed by digest. It never writes to the
// registry, never persists credentials and never logs them.
package skills

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const (
	defaultMaxManifestBytes  int64 = 1 << 20
	defaultMaxBlobBytes      int64 = 32 << 20
	defaultMaxExtractedBytes int64 = 64 << 20
	defaultMaxEntries              = 4096
	markerFileName                 = ".vela-skill.json"
)

var blobDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Credential is an optional registry credential resolved from a credential
// reference. Secrets are only placed in the Authorization request header.
type Credential struct {
	Username string
	Password string
	Token    string
}

// CredentialResolver resolves a credentialRef to a registry credential.
// Implementations must not log or return the secret in errors.
type CredentialResolver func(ctx context.Context, ref string) (Credential, bool, error)

// Materializer pulls and extracts skill artifacts into Root.
type Materializer struct {
	Root string
	// HTTPClient is injectable for tests. When nil a default client with a
	// 30s timeout and redirect refusal is used.
	HTTPClient *http.Client
	// RegistryURL overrides the scheme+host used for every image reference.
	// Production leaves it empty (HTTPS); tests point it at httptest servers.
	RegistryURL string
	// Credentials maps credentialRef to a credential. ResolveCredential takes
	// precedence when both are set.
	Credentials       map[string]Credential
	ResolveCredential CredentialResolver

	MaxManifestBytes  int64
	MaxBlobBytes      int64
	MaxExtractedBytes int64
	MaxEntries        int
}

// NewMaterializer returns a Materializer rooted at root with default bounds.
func NewMaterializer(root string) *Materializer {
	return &Materializer{Root: root}
}

type descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

type ociManifest struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType"`
	Layers        []descriptor `json:"layers"`
}

type marker struct {
	Digest string `json:"digest"`
	Image  string `json:"image"`
}

func (m *Materializer) maxManifest() int64 {
	if m.MaxManifestBytes > 0 {
		return m.MaxManifestBytes
	}
	return defaultMaxManifestBytes
}

func (m *Materializer) maxBlob() int64 {
	if m.MaxBlobBytes > 0 {
		return m.MaxBlobBytes
	}
	return defaultMaxBlobBytes
}

func (m *Materializer) maxExtracted() int64 {
	if m.MaxExtractedBytes > 0 {
		return m.MaxExtractedBytes
	}
	return defaultMaxExtractedBytes
}

func (m *Materializer) maxEntries() int {
	if m.MaxEntries > 0 {
		return m.MaxEntries
	}
	return defaultMaxEntries
}

func (m *Materializer) httpClient() *http.Client {
	if m.HTTPClient == nil {
		return &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	copy := *m.HTTPClient
	if copy.CheckRedirect == nil {
		copy.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}
	return &copy
}

// Materialize pulls every skill ref into immutable read-only directories
// under <root>/<hashed tenant>/<agentId>/<digest hex>. It is idempotent:
// an already-materialized directory with a matching marker is reused.
func (m *Materializer) Materialize(ctx context.Context, tenantID string, agentID uuid.UUID, refs []domain.SkillRef) (domain.ConfigMaterialization, error) {
	if len(refs) == 0 {
		return domain.ConfigMaterialization{}, nil
	}
	if strings.TrimSpace(m.Root) == "" {
		return domain.ConfigMaterialization{}, errors.New("skill materialization root is not configured")
	}
	if tenantID == "" || agentID == uuid.Nil {
		return domain.ConfigMaterialization{}, errors.New("tenant and agent are required for skill materialization")
	}
	root, err := filepath.Abs(m.Root)
	if err != nil {
		return domain.ConfigMaterialization{}, fmt.Errorf("resolve skill root: %w", err)
	}
	base := filepath.Join(root, tenantPathComponent(tenantID), agentID.String())
	if err := os.MkdirAll(base, 0o755); err != nil {
		return domain.ConfigMaterialization{}, fmt.Errorf("create skill cache directory: %w", err)
	}
	result := domain.ConfigMaterialization{Path: base, Skills: make([]domain.MaterializedSkill, 0, len(refs))}
	for _, ref := range refs {
		skill, err := m.materializeOne(ctx, base, tenantID, ref)
		if err != nil {
			return domain.ConfigMaterialization{}, err
		}
		result.Skills = append(result.Skills, skill)
	}
	return result, nil
}

func tenantPathComponent(tenantID string) string {
	sum := sha256.Sum256([]byte(tenantID))
	return "t-" + hex.EncodeToString(sum[:])
}

func (m *Materializer) materializeOne(ctx context.Context, base, tenantID string, ref domain.SkillRef) (domain.MaterializedSkill, error) {
	image, err := domain.ParseSkillImage(ref.Image)
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	digestHex := strings.TrimPrefix(image.Digest, "sha256:")
	target := filepath.Join(base, digestHex)
	if !contained(base, target) {
		return domain.MaterializedSkill{}, fmt.Errorf("%w: materialization target escapes root", domain.ErrSkillUnsafeArchive)
	}
	name := domain.EffectiveSkillName(ref)
	if existing, ok, err := existingTarget(target, image.Digest); err != nil {
		return domain.MaterializedSkill{}, err
	} else if ok {
		return domain.MaterializedSkill{Name: name, Image: ref.Image, Digest: image.Digest, Path: existing}, nil
	}
	credential, err := m.resolveCredential(ctx, ref.CredentialRef)
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	client := m.httpClient()
	baseURL := m.registryBase(image)
	manifestURL := baseURL + "/v2/" + escapeRepository(image.Repository) + "/manifests/" + image.Digest
	manifestBytes, err := fetch(ctx, client, manifestURL, "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json", credential, m.maxManifest(), "manifest")
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	if err := verifyDigest(manifestBytes, image.Digest); err != nil {
		return domain.MaterializedSkill{}, fmt.Errorf("%w: manifest digest mismatch", domain.ErrSkillDigestMismatch)
	}
	var manifest ociManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return domain.MaterializedSkill{}, fmt.Errorf("%w: manifest is not valid JSON", domain.ErrSkillInvalidArtifact)
	}
	if manifest.SchemaVersion != 2 || len(manifest.Layers) == 0 {
		return domain.MaterializedSkill{}, fmt.Errorf("%w: manifest must be schemaVersion 2 with at least one layer", domain.ErrSkillInvalidArtifact)
	}
	if len(manifest.Layers) > 64 {
		return domain.MaterializedSkill{}, fmt.Errorf("%w: too many manifest layers", domain.ErrSkillSizeLimit)
	}
	for _, layer := range manifest.Layers {
		if !blobDigestPattern.MatchString(layer.Digest) {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: layer digest is invalid", domain.ErrSkillInvalidArtifact)
		}
		if layer.Size < 0 || layer.Size > m.maxBlob() {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: layer exceeds blob size limit", domain.ErrSkillSizeLimit)
		}
	}

	staging, err := os.MkdirTemp(base, ".staging-")
	if err != nil {
		return domain.MaterializedSkill{}, fmt.Errorf("create skill staging directory: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = forceRemoveAll(staging)
		}
	}()
	seen := make(map[string]string)
	var extracted int64
	for _, layer := range manifest.Layers {
		blobURL := baseURL + "/v2/" + escapeRepository(image.Repository) + "/blobs/" + layer.Digest
		blob, err := fetch(ctx, client, blobURL, "application/octet-stream", credential, m.maxBlob(), "blob")
		if err != nil {
			return domain.MaterializedSkill{}, err
		}
		if layer.Size > 0 && int64(len(blob)) != layer.Size {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: blob size does not match manifest", domain.ErrSkillInvalidArtifact)
		}
		if err := verifyDigest(blob, layer.Digest); err != nil {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: blob digest mismatch", domain.ErrSkillDigestMismatch)
		}
		if err := extractLayer(blob, staging, seen, &extracted, m.maxExtracted(), m.maxEntries()); err != nil {
			return domain.MaterializedSkill{}, err
		}
	}
	markerBytes, err := json.Marshal(marker{Digest: image.Digest, Image: ref.Image})
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	markerPath := filepath.Join(staging, markerFileName)
	if err := os.WriteFile(markerPath, markerBytes, 0o600); err != nil {
		return domain.MaterializedSkill{}, fmt.Errorf("write skill marker: %w", err)
	}
	if err := makeReadOnly(staging); err != nil {
		return domain.MaterializedSkill{}, err
	}
	if err := os.Rename(staging, target); err != nil {
		if existing, ok, checkErr := existingTarget(target, image.Digest); checkErr == nil && ok {
			_ = forceRemoveAll(staging)
			cleanup = false
			return domain.MaterializedSkill{Name: name, Image: ref.Image, Digest: image.Digest, Path: existing}, nil
		}
		return domain.MaterializedSkill{}, fmt.Errorf("install materialized skill: %w", err)
	}
	cleanup = false
	return domain.MaterializedSkill{Name: name, Image: ref.Image, Digest: image.Digest, Path: target}, nil
}

func (m *Materializer) registryBase(image domain.SkillImage) string {
	if m.RegistryURL != "" {
		return strings.TrimRight(m.RegistryURL, "/")
	}
	return "https://" + image.Registry
}

func (m *Materializer) resolveCredential(ctx context.Context, ref string) (*Credential, error) {
	if ref == "" {
		return nil, nil
	}
	if m.ResolveCredential != nil {
		credential, ok, err := m.ResolveCredential(ctx, ref)
		if err != nil || !ok {
			return nil, domain.ErrSkillCredentialUnavailable
		}
		return &credential, nil
	}
	credential, ok := m.Credentials[ref]
	if !ok {
		return nil, domain.ErrSkillCredentialUnavailable
	}
	return &credential, nil
}

func escapeRepository(repository string) string {
	segments := strings.Split(repository, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/")
}

func fetch(ctx context.Context, client *http.Client, endpoint, accept string, credential *Credential, limit int64, kind string) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build skill registry %s request: %w", kind, err)
	}
	request.Header.Set("Accept", accept)
	if credential != nil {
		if credential.Token != "" {
			request.Header.Set("Authorization", "Bearer "+credential.Token)
		} else {
			raw := credential.Username + ":" + credential.Password
			request.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(raw)))
		}
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("skill registry %s request failed: %w", kind, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		return nil, fmt.Errorf("skill registry %s returned status %d", kind, response.StatusCode)
	}
	if response.ContentLength > limit {
		return nil, fmt.Errorf("%w: %s exceeds limit", domain.ErrSkillSizeLimit, kind)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read skill registry %s: %w", kind, err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: %s exceeds limit", domain.ErrSkillSizeLimit, kind)
	}
	return data, nil
}

func verifyDigest(data []byte, expected string) error {
	sum := sha256.Sum256(data)
	actual := "sha256:" + hex.EncodeToString(sum[:])
	if actual != expected {
		return domain.ErrSkillDigestMismatch
	}
	return nil
}

func extractLayer(blob []byte, staging string, seen map[string]string, extracted *int64, maxExtracted int64, maxEntries int) error {
	var reader io.Reader = bytes.NewReader(blob)
	if len(blob) >= 2 && blob[0] == 0x1f && blob[1] == 0x8b {
		gzipReader, err := gzip.NewReader(bytes.NewReader(blob))
		if err != nil {
			return fmt.Errorf("%w: invalid gzip layer", domain.ErrSkillInvalidArtifact)
		}
		defer gzipReader.Close()
		reader = gzipReader
	}
	archive := tar.NewReader(reader)
	for {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: invalid tar layer", domain.ErrSkillInvalidArtifact)
		}
		cleaned, err := safeEntryPath(header.Name)
		if err != nil {
			return err
		}
		if cleaned == "." {
			continue
		}
		if len(seen) >= maxEntries {
			return fmt.Errorf("%w: archive has too many entries", domain.ErrSkillSizeLimit)
		}
		target := filepath.Join(staging, filepath.FromSlash(cleaned))
		if !contained(staging, target) {
			return fmt.Errorf("%w: entry escapes staging directory", domain.ErrSkillUnsafeArchive)
		}
		kind := "file"
		switch header.Typeflag {
		case tar.TypeDir:
			kind = "dir"
		case tar.TypeReg, tar.TypeRegA:
			kind = "file"
		default:
			return fmt.Errorf("%w: unsupported entry type", domain.ErrSkillUnsafeArchive)
		}
		if existing, duplicate := seen[cleaned]; duplicate {
			if existing == "dir" && kind == "dir" {
				continue
			}
			return fmt.Errorf("%w: duplicate archive entry", domain.ErrSkillUnsafeArchive)
		}
		seen[cleaned] = kind
		if kind == "dir" {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return fmt.Errorf("create skill directory: %w", err)
			}
			continue
		}
		if header.Size < 0 {
			return fmt.Errorf("%w: invalid file size", domain.ErrSkillInvalidArtifact)
		}
		if *extracted+header.Size > maxExtracted {
			return fmt.Errorf("%w: extracted content exceeds limit", domain.ErrSkillSizeLimit)
		}
		*extracted += header.Size
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("create skill parent directory: %w", err)
		}
		file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("create skill file: %w", err)
		}
		written, copyErr := io.CopyN(file, archive, header.Size)
		closeErr := file.Close()
		if copyErr != nil || written != header.Size {
			return fmt.Errorf("%w: truncated skill file", domain.ErrSkillInvalidArtifact)
		}
		if closeErr != nil {
			return fmt.Errorf("close skill file: %w", closeErr)
		}
	}
}

func safeEntryPath(name string) (string, error) {
	if name == "" || strings.ContainsRune(name, '\x00') || strings.Contains(name, "\\") ||
		strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("%w: absolute or malformed path", domain.ErrSkillUnsafeArchive)
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == ".." {
			return "", fmt.Errorf("%w: path traversal", domain.ErrSkillUnsafeArchive)
		}
	}
	cleaned := path.Clean(name)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: path traversal", domain.ErrSkillUnsafeArchive)
	}
	if cleaned == markerFileName {
		return "", fmt.Errorf("%w: reserved entry name", domain.ErrSkillUnsafeArchive)
	}
	return cleaned, nil
}

func makeReadOnly(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			dirs = append(dirs, current)
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink in materialized output", domain.ErrSkillUnsafeArchive)
		}
		return os.Chmod(current, 0o444)
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i], 0o555); err != nil {
			return err
		}
	}
	return nil
}

func existingTarget(target, digest string) (string, bool, error) {
	info, err := os.Lstat(target)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("inspect materialized skill: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("%w: materialized target is not a directory", domain.ErrSkillUnsafeArchive)
	}
	data, err := os.ReadFile(filepath.Join(target, markerFileName))
	if err != nil {
		return "", false, fmt.Errorf("%w: materialized target has no marker", domain.ErrSkillUnsafeArchive)
	}
	var stored marker
	if err := json.Unmarshal(data, &stored); err != nil || stored.Digest != digest {
		return "", false, fmt.Errorf("%w: materialized target digest does not match", domain.ErrSkillUnsafeArchive)
	}
	return target, true, nil
}

func forceRemoveAll(root string) error {
	_ = filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if entry.IsDir() {
			_ = os.Chmod(current, 0o700)
		} else {
			_ = os.Chmod(current, 0o600)
		}
		return nil
	})
	return os.RemoveAll(root)
}

func contained(root, target string) bool {
	relative, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return relative != ".." && !strings.HasPrefix(relative, ".."+string(os.PathSeparator))
}
