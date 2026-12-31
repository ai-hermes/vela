// Package skills implements the control-plane's read-only OCI skill puller.
// It fetches digest-pinned manifests and blobs over the registry v2 API,
// verifies every digest and size, and extracts tar/tar.gz layers into an
// immutable read-only directory keyed by digest. It never writes to the
// registry, never persists credentials and never logs them. Materialized
// local paths are internal cache details and are never returned by the API.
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
	"net"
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
	defaultMaxManifestBytes      int64 = 1 << 20
	defaultMaxBlobBytes          int64 = 32 << 20
	defaultMaxExtractedBytes     int64 = 64 << 20
	defaultMaxEntryBytes         int64 = 16 << 20
	defaultMaxTotalDownloadBytes int64 = 128 << 20
	defaultMaxEntries                  = 4096
	defaultStagingMaxAge               = time.Hour
	maxManifestDepth                   = 2
	markerFileName                     = ".vela-skill.json"
)

// IsCacheMarker reports whether a skill-relative path denotes local cache metadata.
func IsCacheMarker(relative string) bool {
	return relative == markerFileName
}

var blobDigestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// CredentialResolver resolves a credentialRef to a registry credential.
// Implementations must not log or return the secret in errors.
type CredentialResolver func(ctx context.Context, ref string) (Credential, bool, error)

// Materializer pulls and extracts skill artifacts into Root.
type Materializer struct {
	Root string
	// HTTPClient is optional test injection; when its Transport is non-nil it
	// replaces the default SSRF-safe transport (productions must leave nil).
	// Timeout is honored and redirects are always handled manually.
	HTTPClient *http.Client
	// RegistryURL overrides the scheme+host used for every image reference.
	// Production leaves it empty (HTTPS); tests point it at httptest servers.
	// The override origin is implicitly allowlisted for that exact origin only.
	RegistryURL string
	// RegistryAllowlist restricts registry/token/redirect destinations. Entries
	// are host[:port] (HTTPS required) or an explicit http(s)://host[:port]
	// origin; an http:// entry explicitly permits insecure HTTP, and an
	// explicit allowlist match permits private/loopback addresses for that host.
	// Empty means "any public HTTPS host" (private addresses still blocked).
	RegistryAllowlist []string
	// Credentials maps credentialRef to a credential. ResolveCredential takes
	// precedence when both are set.
	Credentials       map[string]Credential
	ResolveCredential CredentialResolver

	MaxManifestBytes      int64
	MaxBlobBytes          int64
	MaxExtractedBytes     int64
	MaxEntryBytes         int64
	MaxEntries            int
	MaxTotalDownloadBytes int64
	StagingMaxAge         time.Duration
}

// NewMaterializer returns a Materializer rooted at root with default bounds.
func NewMaterializer(root string) *Materializer {
	return &Materializer{Root: root}
}

type descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
	Platform  *struct {
		OS           string `json:"os"`
		Architecture string `json:"architecture"`
	} `json:"platform,omitempty"`
}

type ociManifest struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType"`
	Layers        []descriptor `json:"layers"`
	Manifests     []descriptor `json:"manifests"`
	raw           []byte
	digest        string
}

type marker struct {
	Digest string `json:"digest"`
	Image  string `json:"image"`
}

type materializeBudget struct {
	maxDownload  int64
	maxExtracted int64
	maxEntry     int64
	maxEntries   int
	downloaded   int64
	extracted    int64
	entries      int
}

func (b *materializeBudget) consumeDownload(n int64) error {
	b.downloaded += n
	if b.downloaded > b.maxDownload {
		return fmt.Errorf("%w: total skill download exceeds limit", domain.ErrSkillSizeLimit)
	}
	return nil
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

func (m *Materializer) maxEntry() int64 {
	if m.MaxEntryBytes > 0 {
		return m.MaxEntryBytes
	}
	return defaultMaxEntryBytes
}

func (m *Materializer) maxEntries() int {
	if m.MaxEntries > 0 {
		return m.MaxEntries
	}
	return defaultMaxEntries
}

func (m *Materializer) maxTotalDownload() int64 {
	if m.MaxTotalDownloadBytes > 0 {
		return m.MaxTotalDownloadBytes
	}
	return defaultMaxTotalDownloadBytes
}

func (m *Materializer) stagingMaxAge() time.Duration {
	if m.StagingMaxAge > 0 {
		return m.StagingMaxAge
	}
	return defaultStagingMaxAge
}

// Materialize pulls every skill ref into immutable read-only directories
// under <root>/<hashed tenant>/<agentId>/<digest hex>. It is idempotent:
// an already-materialized directory with a matching marker is reused.
func (m *Materializer) Materialize(ctx context.Context, tenantID string, agentID uuid.UUID, refs []domain.SkillRef) (domain.ConfigMaterialization, error) {
	if len(refs) == 0 {
		return domain.ConfigMaterialization{}, nil
	}
	if err := ctx.Err(); err != nil {
		return domain.ConfigMaterialization{}, err
	}
	if strings.TrimSpace(m.Root) == "" {
		return domain.ConfigMaterialization{}, errors.New("skill materialization root is not configured")
	}
	if tenantID == "" || agentID == uuid.Nil {
		return domain.ConfigMaterialization{}, errors.New("tenant and agent are required for skill materialization")
	}
	root, err := filepath.Abs(m.Root)
	if err != nil {
		return domain.ConfigMaterialization{}, errors.New("resolve skill cache root failed")
	}
	base := filepath.Join(root, TenantPathComponent(tenantID), agentID.String())
	if err := os.MkdirAll(base, 0o755); err != nil {
		return domain.ConfigMaterialization{}, errors.New("create skill cache directory failed")
	}
	cleanupStaleStaging(base, m.stagingMaxAge())
	rules, err := m.effectiveAllowlist()
	if err != nil {
		return domain.ConfigMaterialization{}, errors.New("invalid skill registry allowlist")
	}
	client := m.newHTTPClient(rules)
	defer client.CloseIdleConnections()
	budget := &materializeBudget{
		maxDownload: m.maxTotalDownload(), maxExtracted: m.maxExtracted(),
		maxEntry: m.maxEntry(), maxEntries: m.maxEntries(),
	}
	result := domain.ConfigMaterialization{Path: base, Skills: make([]domain.MaterializedSkill, 0, len(refs))}
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return domain.ConfigMaterialization{}, err
		}
		skill, err := m.materializeOne(ctx, base, ref, budget, client, rules)
		if err != nil {
			return domain.ConfigMaterialization{}, err
		}
		result.Skills = append(result.Skills, skill)
	}
	return result, nil
}

// TenantPathComponent returns a path-safe component for a tenant ID.
func TenantPathComponent(tenantID string) string {
	sum := sha256.Sum256([]byte(tenantID))
	return "t-" + hex.EncodeToString(sum[:])
}

func (m *Materializer) materializeOne(ctx context.Context, base string, ref domain.SkillRef, budget *materializeBudget, client *http.Client, rules []allowlistRule) (domain.MaterializedSkill, error) {
	if err := ctx.Err(); err != nil {
		return domain.MaterializedSkill{}, err
	}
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
	baseURL := m.registryBaseFor(image, rules)
	// Resolve and validate the credential before the cache lookup so a cached
	// artifact cannot bypass missing or mismatched credential references.
	credential, err := m.resolveRegistryCredential(ctx, ref.CredentialRef, baseURL)
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	if existing, ok, err := existingTarget(target, image.Digest); err != nil {
		return domain.MaterializedSkill{}, err
	} else if ok {
		return domain.MaterializedSkill{Name: name, Image: ref.Image, Digest: image.Digest, Path: existing}, nil
	}
	session := newFetchSession(m, client, rules, credential, image.Repository)
	escapedRepo := escapeRepository(image.Repository)
	manifest, err := m.fetchPinnedManifest(ctx, session, baseURL, escapedRepo, image.Digest, budget)
	if err != nil {
		return domain.MaterializedSkill{}, err
	}

	staging, err := os.MkdirTemp(base, ".staging-")
	if err != nil {
		return domain.MaterializedSkill{}, errors.New("create skill staging directory failed")
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = forceRemoveAll(staging)
		}
	}()
	seen := make(map[string]string)
	for _, layer := range manifest.Layers {
		if err := ctx.Err(); err != nil {
			return domain.MaterializedSkill{}, err
		}
		blobURL := baseURL + "/v2/" + escapedRepo + "/blobs/" + layer.Digest
		blob, err := session.get(ctx, blobURL, "application/octet-stream", budget, m.maxBlob(), "blob")
		if err != nil {
			return domain.MaterializedSkill{}, err
		}
		if int64(len(blob)) != layer.Size {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: blob size does not match manifest", domain.ErrSkillInvalidArtifact)
		}
		if err := verifyDigest(blob, layer.Digest); err != nil {
			return domain.MaterializedSkill{}, fmt.Errorf("%w: blob digest mismatch", domain.ErrSkillDigestMismatch)
		}
		if err := extractLayer(ctx, blob, staging, seen, budget, m.maxEntry(), m.maxExtracted(), m.maxEntries()); err != nil {
			return domain.MaterializedSkill{}, err
		}
	}
	markerBytes, err := json.Marshal(marker{Digest: image.Digest, Image: ref.Image})
	if err != nil {
		return domain.MaterializedSkill{}, err
	}
	markerPath := filepath.Join(staging, markerFileName)
	if err := os.WriteFile(markerPath, markerBytes, 0o600); err != nil {
		return domain.MaterializedSkill{}, errors.New("write skill marker failed")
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
		return domain.MaterializedSkill{}, errors.New("install materialized skill failed")
	}
	cleanup = false
	return domain.MaterializedSkill{Name: name, Image: ref.Image, Digest: image.Digest, Path: target}, nil
}

func (m *Materializer) fetchPinnedManifest(ctx context.Context, session *fetchSession, baseURL, escapedRepo, digest string, budget *materializeBudget) (ociManifest, error) {
	manifestURL := baseURL + "/v2/" + escapedRepo + "/manifests/" + digest
	raw, err := session.get(ctx, manifestURL, acceptManifest, budget, m.maxManifest(), "manifest")
	if err != nil {
		return ociManifest{}, err
	}
	if err := verifyDigest(raw, digest); err != nil {
		return ociManifest{}, fmt.Errorf("%w: manifest digest mismatch", domain.ErrSkillDigestMismatch)
	}
	return m.resolveManifest(ctx, session, baseURL, escapedRepo, digest, raw, budget, 0)
}

func (m *Materializer) resolveManifest(ctx context.Context, session *fetchSession, baseURL, escapedRepo, digest string, raw []byte, budget *materializeBudget, depth int) (ociManifest, error) {
	if depth > maxManifestDepth {
		return ociManifest{}, fmt.Errorf("%w: manifest index nesting is too deep", domain.ErrSkillInvalidArtifact)
	}
	var manifest ociManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return ociManifest{}, fmt.Errorf("%w: manifest is not valid JSON", domain.ErrSkillInvalidArtifact)
	}
	if manifest.SchemaVersion != 2 {
		return ociManifest{}, fmt.Errorf("%w: manifest must be schemaVersion 2", domain.ErrSkillInvalidArtifact)
	}
	mediaType := strings.ToLower(manifest.MediaType)
	isIndex := len(manifest.Manifests) > 0 || strings.Contains(mediaType, "image.index") ||
		strings.Contains(mediaType, "manifest.list")
	if isIndex {
		if len(manifest.Layers) > 0 || len(manifest.Manifests) == 0 {
			return ociManifest{}, fmt.Errorf("%w: invalid manifest index", domain.ErrSkillInvalidArtifact)
		}
		selected, err := selectManifestDescriptor(manifest.Manifests)
		if err != nil {
			return ociManifest{}, err
		}
		if !blobDigestPattern.MatchString(selected.Digest) {
			return ociManifest{}, fmt.Errorf("%w: indexed manifest digest is invalid", domain.ErrSkillInvalidArtifact)
		}
		if selected.Size <= 0 {
			return ociManifest{}, fmt.Errorf("%w: indexed manifest size is missing or zero", domain.ErrSkillInvalidArtifact)
		}
		if selected.Size > m.maxManifest() {
			return ociManifest{}, fmt.Errorf("%w: indexed manifest exceeds size limit", domain.ErrSkillSizeLimit)
		}
		childURL := baseURL + "/v2/" + escapedRepo + "/manifests/" + selected.Digest
		childBytes, err := session.get(ctx, childURL, acceptManifest, budget, m.maxManifest(), "manifest")
		if err != nil {
			return ociManifest{}, err
		}
		if int64(len(childBytes)) != selected.Size {
			return ociManifest{}, fmt.Errorf("%w: indexed manifest size does not match descriptor", domain.ErrSkillInvalidArtifact)
		}
		if err := verifyDigest(childBytes, selected.Digest); err != nil {
			return ociManifest{}, fmt.Errorf("%w: indexed manifest digest mismatch", domain.ErrSkillDigestMismatch)
		}
		return m.resolveManifest(ctx, session, baseURL, escapedRepo, selected.Digest, childBytes, budget, depth+1)
	}
	if len(manifest.Layers) == 0 {
		return ociManifest{}, fmt.Errorf("%w: manifest must contain at least one layer", domain.ErrSkillInvalidArtifact)
	}
	if len(manifest.Layers) > 64 {
		return ociManifest{}, fmt.Errorf("%w: too many manifest layers", domain.ErrSkillSizeLimit)
	}
	for _, layer := range manifest.Layers {
		if !blobDigestPattern.MatchString(layer.Digest) {
			return ociManifest{}, fmt.Errorf("%w: layer digest is invalid", domain.ErrSkillInvalidArtifact)
		}
		if layer.Size <= 0 {
			return ociManifest{}, fmt.Errorf("%w: layer size is missing or zero", domain.ErrSkillInvalidArtifact)
		}
		if layer.Size > m.maxBlob() {
			return ociManifest{}, fmt.Errorf("%w: layer exceeds blob size limit", domain.ErrSkillSizeLimit)
		}
	}
	manifest.raw = raw
	manifest.digest = digest
	return manifest, nil
}

func selectManifestDescriptor(descriptors []descriptor) (descriptor, error) {
	if len(descriptors) == 0 {
		return descriptor{}, fmt.Errorf("%w: manifest index has no entries", domain.ErrSkillInvalidArtifact)
	}
	var linuxCandidate *descriptor
	for i := range descriptors {
		platform := descriptors[i].Platform
		if platform == nil {
			continue
		}
		if platform.OS == "linux" && platform.Architecture == "amd64" {
			return descriptors[i], nil
		}
		if platform.OS == "linux" && linuxCandidate == nil {
			linuxCandidate = &descriptors[i]
		}
	}
	if linuxCandidate != nil {
		return *linuxCandidate, nil
	}
	return descriptors[0], nil
}

func (m *Materializer) registryBase(image domain.SkillImage) string {
	return m.registryBaseFor(image, nil)
}

func (m *Materializer) registryBaseFor(image domain.SkillImage, rules []allowlistRule) string {
	if m.RegistryURL != "" {
		return strings.TrimRight(m.RegistryURL, "/")
	}
	host := registryHost(image.Registry)
	if hostPort, _, err := net.SplitHostPort(host); err == nil {
		for _, rule := range rules {
			if rule.scheme == "http" && rule.matchesHostPort(hostPort, effectivePort(mustParseURL("http://"+host))) {
				return "http://" + host
			}
		}
	} else {
		for _, rule := range rules {
			if rule.scheme == "http" && strings.EqualFold(rule.host, host) &&
				(rule.port == "" || rule.port == "80") {
				return "http://" + host
			}
		}
	}
	return "https://" + host
}

func mustParseURL(raw string) *url.URL {
	parsed, err := url.Parse(raw)
	if err != nil {
		return &url.URL{Scheme: "http"}
	}
	return parsed
}

func (m *Materializer) resolveRegistryCredential(ctx context.Context, ref, baseURL string) (*Credential, error) {
	registryURL, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid registry URL", domain.ErrSkillRegistryForbidden)
	}
	return m.resolveCredential(ctx, ref, registryURL)
}

func (m *Materializer) resolveCredential(ctx context.Context, ref string, registryURL *url.URL) (*Credential, error) {
	if ref == "" {
		return nil, nil
	}
	var credential Credential
	if m.ResolveCredential != nil {
		resolved, ok, err := m.ResolveCredential(ctx, ref)
		if err != nil || !ok {
			return nil, domain.ErrSkillCredentialUnavailable
		}
		credential = resolved
	} else {
		resolved, ok := m.Credentials[ref]
		if !ok {
			return nil, domain.ErrSkillCredentialUnavailable
		}
		credential = resolved
	}
	normalized := normalizeCredential(&credential)
	if normalized == nil {
		return nil, nil
	}
	scope, err := parseCredentialHost(normalized.Host)
	if err != nil || !scope.matchesURL(registryURL) {
		return nil, domain.ErrSkillCredentialUnavailable
	}
	return normalized, nil
}

func escapeRepository(repository string) string {
	segments := strings.Split(repository, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/")
}

func verifyDigest(data []byte, expected string) error {
	sum := sha256.Sum256(data)
	actual := "sha256:" + hex.EncodeToString(sum[:])
	if actual != expected {
		return domain.ErrSkillDigestMismatch
	}
	return nil
}

var errBoundedStream = fmt.Errorf("%w: layer stream exceeds uncompressed limit", domain.ErrSkillSizeLimit)

type boundedReader struct {
	reader    io.Reader
	remaining int64
}

func (b *boundedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.remaining < 0 {
		return 0, errBoundedStream
	}
	// Allow probing one byte past the remaining budget so a stream that ends
	// exactly at the limit is accepted while an extra byte is rejected.
	if int64(len(p)) > b.remaining+1 {
		p = p[:b.remaining+1]
	}
	n, err := b.reader.Read(p)
	b.remaining -= int64(n)
	if b.remaining < 0 {
		return n, errBoundedStream
	}
	return n, err
}

func extractLayer(ctx context.Context, blob []byte, staging string, seen map[string]string, budget *materializeBudget, maxEntry, maxExtracted int64, maxEntries int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var reader io.Reader = bytes.NewReader(blob)
	if len(blob) >= 2 && blob[0] == 0x1f && blob[1] == 0x8b {
		gzipReader, err := gzip.NewReader(bytes.NewReader(blob))
		if err != nil {
			return fmt.Errorf("%w: invalid gzip layer", domain.ErrSkillInvalidArtifact)
		}
		gzipReader.Multistream(false)
		defer gzipReader.Close()
		reader = gzipReader
	}
	remainingExtracted := maxExtracted - budget.extracted
	if remainingExtracted < 0 {
		remainingExtracted = 0
	}
	streamLimit := remainingExtracted + int64(maxEntries)*2048 + 4096
	reader = &boundedReader{reader: reader, remaining: streamLimit}
	archive := tar.NewReader(reader)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if errors.Is(err, errBoundedStream) || errors.Is(err, domain.ErrSkillSizeLimit) {
				return errBoundedStream
			}
			return fmt.Errorf("%w: invalid tar layer", domain.ErrSkillInvalidArtifact)
		}
		budget.entries++
		if budget.entries > maxEntries {
			return fmt.Errorf("%w: archive has too many entries", domain.ErrSkillSizeLimit)
		}
		cleaned, err := safeEntryPath(header.Name)
		if err != nil {
			return err
		}
		if cleaned == "." {
			if header.Typeflag != tar.TypeDir {
				return fmt.Errorf("%w: root entry must be a directory", domain.ErrSkillUnsafeArchive)
			}
			continue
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
				return errors.New("create skill directory failed")
			}
			continue
		}
		if header.Size < 0 || header.Size > maxEntry {
			return fmt.Errorf("%w: file exceeds per-entry size limit", domain.ErrSkillSizeLimit)
		}
		if header.Size > maxExtracted-budget.extracted {
			return fmt.Errorf("%w: extracted content exceeds limit", domain.ErrSkillSizeLimit)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return errors.New("create skill parent directory failed")
		}
		file, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return errors.New("create skill file failed")
		}
		buffer := make([]byte, 32<<10)
		remaining := header.Size
		copyErr := error(nil)
		for remaining > 0 {
			if err := ctx.Err(); err != nil {
				copyErr = err
				break
			}
			chunk := int64(len(buffer))
			if chunk > remaining {
				chunk = remaining
			}
			n, readErr := archive.Read(buffer[:chunk])
			if n > 0 {
				if _, writeErr := file.Write(buffer[:n]); writeErr != nil {
					copyErr = errors.New("write skill file failed")
					break
				}
				remaining -= int64(n)
			}
			if readErr != nil {
				if remaining == 0 && errors.Is(readErr, io.EOF) {
					break
				}
				if errors.Is(readErr, io.EOF) {
					copyErr = fmt.Errorf("%w: truncated skill file", domain.ErrSkillInvalidArtifact)
				} else if errors.Is(readErr, errBoundedStream) || errors.Is(readErr, domain.ErrSkillSizeLimit) {
					copyErr = errBoundedStream
				} else {
					copyErr = fmt.Errorf("%w: invalid tar layer", domain.ErrSkillInvalidArtifact)
				}
				break
			}
		}
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return errors.New("close skill file failed")
		}
		budget.extracted += header.Size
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
	if IsCacheMarker(cleaned) {
		return "", fmt.Errorf("%w: reserved entry name", domain.ErrSkillUnsafeArchive)
	}
	return cleaned, nil
}

func makeReadOnly(root string) error {
	var dirs []string
	err := filepath.WalkDir(root, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return errors.New("inspect materialized skill failed")
		}
		if entry.IsDir() {
			dirs = append(dirs, current)
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink in materialized output", domain.ErrSkillUnsafeArchive)
		}
		if err := os.Chmod(current, 0o444); err != nil {
			return errors.New("secure materialized skill failed")
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i], 0o555); err != nil {
			return errors.New("secure materialized skill failed")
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
		return "", false, errors.New("inspect materialized skill failed")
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

func cleanupStaleStaging(base string, maxAge time.Duration) {
	if maxAge <= 0 {
		maxAge = defaultStagingMaxAge
	}
	entries, err := os.ReadDir(base)
	if err != nil {
		return
	}
	now := time.Now()
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), ".staging-") {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			continue
		}
		if now.Sub(info.ModTime()) >= maxAge {
			_ = forceRemoveAll(filepath.Join(base, entry.Name()))
		}
	}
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
