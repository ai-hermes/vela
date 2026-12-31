// Package configbundle builds control-plane revision layers for Actor mounts.
package configbundle

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/skills"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	schemaVersion = 1
	// Increase when a new encoder changes the layer bytes for identical inputs.
	builderVersion   = 1
	maxSkillBytes    = 64 << 20
	maxRevisionBytes = 65 << 20
	tenantPAXKey     = "io.vela.tenant"
)

// Bundle contains an uncompressed OCI layer and its revision manifest.
// DiffID is the SHA-256 digest of Layer. ContentKey identifies the reuse tuple.
type Bundle struct {
	Layer      []byte
	Manifest   []byte
	DiffID     string
	ContentKey string
	tenantPath string

	UnpackedBytes int64
	Ready         bool
}

// TenantPath returns the registry path component derived during the build.
func (b Bundle) TenantPath() string { return b.tenantPath }

type manifest struct {
	SchemaVersion int             `json:"schemaVersion"`
	ConfigDigest  string          `json:"configDigest"`
	Skills        []manifestSkill `json:"skills"`
}

type manifestSkill struct {
	Name   string `json:"name"`
	Image  string `json:"image"`
	Digest string `json:"digest"`
	Path   string `json:"path"`
}

// Builder records each successful build through Store.RecordConfigBundle.
type Builder struct {
	Record func(context.Context, db.UpsertConfigBundleParams) (db.VelaConfigBundle, error)
}

// Build takes saved JCS bytes and the result of a successful Materialize call
// for the same tenant and revision. The local skill trees must remain immutable
// during the build. The tar contains only the revision and its tenant envelope.
func (b *Builder) Build(ctx context.Context, tenantID string, canonical []byte, configDigest string, materialized domain.ConfigMaterialization) (Bundle, error) {
	if err := ctx.Err(); err != nil {
		return Bundle{}, err
	}
	if b.Record == nil {
		return Bundle{}, fmt.Errorf("config bundle store is required")
	}
	if tenantID == "" || !utf8.ValidString(tenantID) {
		return Bundle{}, fmt.Errorf("%w: valid tenant ID required", domain.ErrInvalidConfig)
	}
	config, err := domain.NormalizeAgentConfig(canonical, uuid.Nil)
	if err != nil || config.Digest != configDigest || !bytes.Equal(config.Canonical, canonical) {
		return Bundle{}, fmt.Errorf("%w: config bytes or digest do not match saved JCS", domain.ErrInvalidConfig)
	}
	m, err := revisionManifest(config, materialized.Skills)
	if err != nil {
		return Bundle{}, err
	}
	manifestJSON, err := json.Marshal(m)
	if err != nil {
		return Bundle{}, err
	}

	root := "revisions/sha256-" + strings.TrimPrefix(configDigest, "sha256:")
	// TODO(#176): replace the unsalted tenant marker with a tenant envelope that resists enumeration.
	tenantHash := digest(tenantID)
	configEntry := fileEntry(root+"/config.json", canonical)
	configEntry.header.PAXRecords = map[string]string{tenantPAXKey: tenantHash}
	entries := []archiveEntry{dirEntry("revisions"), dirEntry(root), configEntry, fileEntry(root+"/manifest.json", manifestJSON)}
	nonSkillBytes := int64(len(canonical) + len(manifestJSON) + len(tenantPAXKey) + len(tenantHash))
	skillBudget := int64(maxSkillBytes)
	if len(m.Skills) > 0 {
		entries = append(entries, dirEntry(root+"/skills"))
	}
	digests := make([]string, 0, len(m.Skills))
	for _, skill := range materialized.Skills {
		digests = append(digests, skill.Digest)
		err := collectSkill(ctx, skill.Path, root+"/skills/"+skill.Name, &entries, &skillBudget)
		if err != nil {
			return Bundle{}, err
		}
	}
	unpackedBytes := nonSkillBytes + (maxSkillBytes - skillBudget)
	if err := checkRevisionSize(unpackedBytes); err != nil {
		return Bundle{}, err
	}
	slices.Sort(digests)
	keyJSON, err := json.Marshal([]any{tenantID, configDigest, digests, schemaVersion})
	if err != nil {
		return Bundle{}, err
	}
	layer, skillContentDigest, err := writeLayer(ctx, entries, root+"/skills/")
	if err != nil {
		return Bundle{}, err
	}

	bundle := Bundle{Layer: layer, Manifest: manifestJSON, DiffID: digest(layer), ContentKey: digest(keyJSON), tenantPath: skills.TenantPathComponent(tenantID), UnpackedBytes: unpackedBytes}
	recorded, err := b.Record(ctx, db.UpsertConfigBundleParams{
		TenantID: tenantID, ConfigDigest: configDigest, SchemaVersion: schemaVersion, ContentKey: bundle.ContentKey, LayerDiffID: bundle.DiffID,
		BuilderVersion: builderVersion, SkillContentDigest: pgtype.Text{String: skillContentDigest, Valid: true},
	})
	if err != nil {
		return Bundle{}, fmt.Errorf("record config bundle: %w", err)
	}
	bundle.Ready = recorded.Status == "ready"
	return bundle, nil
}

func checkRevisionSize(extractedBytes int64) error {
	if extractedBytes > maxRevisionBytes {
		return fmt.Errorf("%w: revision exceeds extracted size limit", domain.ErrSkillSizeLimit)
	}
	return nil
}

func digest[T string | []byte](data T) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data)))
}

func revisionManifest(config domain.NormalizedAgentConfig, materialized []domain.MaterializedSkill) (manifest, error) {
	result := manifest{SchemaVersion: schemaVersion, ConfigDigest: config.Digest, Skills: make([]manifestSkill, 0, len(config.Config.Skills))}
	expected := make(map[string]string, len(config.Config.Skills))
	for _, ref := range config.Config.Skills {
		expected[domain.EffectiveSkillName(ref)] = ref.Image
	}
	for _, skill := range materialized {
		if !domain.ValidSkillName(skill.Name) {
			return manifest{}, fmt.Errorf("%w: materialized skill name is not a DNS-1123 label", domain.ErrInvalidSkillReference)
		}
		pinned, err := domain.ParseSkillImage(skill.Image)
		if err != nil || pinned.Digest != skill.Digest || expected[skill.Name] != skill.Image {
			return manifest{}, fmt.Errorf("%w: unexpected materialized skill or digest", domain.ErrConfigConflict)
		}
		delete(expected, skill.Name)
		result.Skills = append(result.Skills, manifestSkill{skill.Name, skill.Image, skill.Digest, "skills/" + skill.Name})
	}
	if len(expected) != 0 {
		return manifest{}, domain.ErrSkillsNotMaterialized
	}
	slices.SortFunc(result.Skills, func(a, b manifestSkill) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

type archiveEntry struct {
	header tar.Header
	data   []byte
	source string
	info   fs.FileInfo
}

func dirEntry(name string) archiveEntry {
	return archiveEntry{header: tar.Header{Name: name + "/", Typeflag: tar.TypeDir, Mode: 0o555}}
}

func fileEntry(name string, data []byte) archiveEntry {
	return archiveEntry{header: tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o444, Size: int64(len(data))}, data: data}
}

func collectSkill(ctx context.Context, source, target string, entries *[]archiveEntry, budget *int64) error {
	if !filepath.IsAbs(source) || filepath.Clean(source) != source {
		return fmt.Errorf("%w: invalid materialized skill root", domain.ErrSkillUnsafeArchive)
	}
	return filepath.WalkDir(source, func(current string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return fmt.Errorf("%w: could not inspect materialized skill", domain.ErrSkillInvalidArtifact)
		}
		relative, err := filepath.Rel(source, current)
		relative = filepath.ToSlash(relative)
		// A whiteout name would be interpreted as a deletion when applied as an OCI layer.
		if err != nil || !fs.ValidPath(relative) || strings.ContainsAny(relative, "\\\x00") ||
			strings.HasPrefix(entry.Name(), ".wh.") || (relative == "." && !entry.IsDir()) ||
			(!entry.IsDir() && !entry.Type().IsRegular()) {
			return fmt.Errorf("%w: invalid path or entry type in materialized skill", domain.ErrSkillUnsafeArchive)
		}
		if skills.IsCacheMarker(relative) {
			if !entry.Type().IsRegular() {
				return fmt.Errorf("%w: invalid materialized skill marker", domain.ErrSkillUnsafeArchive)
			}
			return nil
		}
		name := path.Join(target, relative)
		if entry.IsDir() {
			*entries = append(*entries, dirEntry(name))
			return nil
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			return fmt.Errorf("%w: could not inspect materialized file", domain.ErrSkillInvalidArtifact)
		}
		if info.Size() < 0 || info.Size() > *budget {
			return fmt.Errorf("%w: skills exceed extracted size limit", domain.ErrSkillSizeLimit)
		}
		*budget -= info.Size()
		item := fileEntry(name, nil)
		item.header.Size, item.source, item.info = info.Size(), current, info
		*entries = append(*entries, item)
		return nil
	})
}

func writeLayer(ctx context.Context, entries []archiveEntry, skillRoot string) ([]byte, string, error) {
	slices.SortFunc(entries, func(a, b archiveEntry) int { return strings.Compare(a.header.Name, b.header.Name) })
	var output bytes.Buffer
	archive := tar.NewWriter(&output)
	skillHash := sha256.New()
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		entry.header.ModTime = time.Unix(0, 0).UTC()
		entry.header.Format = tar.FormatPAX
		if err := archive.WriteHeader(&entry.header); err != nil {
			return nil, "", fmt.Errorf("write revision layer header: %w", err)
		}
		var payload io.Writer = archive
		if name, ok := strings.CutPrefix(entry.header.Name, skillRoot); ok && name != "" {
			// Frame logical paths and payload lengths independently of tar metadata.
			fmt.Fprintf(skillHash, "%q %d %d\n", name, entry.header.Typeflag, entry.header.Size)
			payload = io.MultiWriter(archive, skillHash)
		}
		if err := entry.writeTo(payload); err != nil {
			return nil, "", err
		}
	}
	if err := archive.Close(); err != nil {
		return nil, "", fmt.Errorf("finish revision layer: %w", err)
	}
	return output.Bytes(), fmt.Sprintf("sha256:%x", skillHash.Sum(nil)), nil
}

func (entry archiveEntry) writeTo(payload io.Writer) error {
	if entry.source == "" {
		_, err := payload.Write(entry.data)
		return err
	}
	file, err := os.Open(entry.source)
	if err != nil {
		return fmt.Errorf("%w: could not open materialized file", domain.ErrSkillInvalidArtifact)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != entry.header.Size || !os.SameFile(entry.info, info) {
		return fmt.Errorf("%w: materialized file changed during build", domain.ErrSkillUnsafeArchive)
	}
	if _, err := io.CopyN(payload, file, entry.header.Size); err != nil {
		return fmt.Errorf("%w: could not read materialized file", domain.ErrSkillInvalidArtifact)
	}
	return nil
}
