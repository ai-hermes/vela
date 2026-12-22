package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	MaxConfigBytes          = 128 << 10
	MaxConfigPromptBytes    = 64 << 10
	MaxConfigInstrBytes     = 64 << 10
	MaxConfigModelBytes     = 16 << 10
	MaxConfigToolBytes      = 16 << 10
	MaxConfigApprovalBytes  = 8 << 10
	MaxConfigMetadataBytes  = 4 << 10
	MaxConfigSkills         = 16
	MaxConfigAliases        = 64
	MaxSkillImageLength     = 512
	MaxRevisionIDLength     = 128
	MaxRejectedReasonLength = 1024
)

const (
	ConfigRevisionStatusDraft           = "draft"
	ConfigRevisionStatusPendingApproval = "pending_approval"
	ConfigRevisionStatusActive          = "active"
	ConfigRevisionStatusRejected        = "rejected"
	ConfigRevisionStatusArchived        = "archived"
)

var (
	ErrInvalidConfig              = errors.New("invalid agent config")
	ErrInvalidRevisionID          = errors.New("invalid revisionId")
	ErrInvalidAlias               = errors.New("invalid subagent alias")
	ErrConfigConflict             = errors.New("config revision conflicts with an existing revision")
	ErrConfigTransition           = errors.New("invalid config revision status transition")
	ErrNoActiveConfigRevision     = errors.New("agent has no active config revision")
	ErrAliasNotFound              = errors.New("subagent alias not found")
	ErrSkillsNotMaterialized      = errors.New("config revision skills have not been materialized")
	ErrInvalidSkillReference      = errors.New("invalid skill reference")
	ErrSkillDigestMismatch        = errors.New("skill digest mismatch")
	ErrSkillSizeLimit             = errors.New("skill artifact exceeds size limit")
	ErrSkillUnsafeArchive         = errors.New("skill archive contains an unsafe entry")
	ErrSkillInvalidArtifact       = errors.New("invalid skill artifact")
	ErrSkillCredentialUnavailable = errors.New("skill credential is unavailable")
)

var (
	revisionIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	labelPattern      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	credentialPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	registryPattern   = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?(?::[0-9]{1,5})?$`)
	repoSegment       = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*$`)
	digestPattern     = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// SkillRef is one digest-pinned OCI skill reference declared by a config
// revision. CredentialRef names a credential in the materializer's resolver;
// the resolved secret is never persisted, logged or returned.
type SkillRef struct {
	Image         string `json:"image"`
	Name          string `json:"name,omitempty"`
	CredentialRef string `json:"credentialRef,omitempty"`
}

// SkillImage is a parsed digest-pinned OCI image reference.
type SkillImage struct {
	Registry   string
	Repository string
	Digest     string
}

// AgentConfig is the validated shape of a revision's canonical config.
type AgentConfig struct {
	Prompt         string            `json:"prompt,omitempty"`
	Instructions   string            `json:"instructions,omitempty"`
	ModelParams    json.RawMessage   `json:"modelParams,omitempty"`
	ToolConfig     json.RawMessage   `json:"toolConfig,omitempty"`
	ApprovalConfig json.RawMessage   `json:"approvalConfig,omitempty"`
	Skills         []SkillRef        `json:"skills,omitempty"`
	Subagents      map[string]string `json:"subagents,omitempty"`
	Metadata       json.RawMessage   `json:"metadata,omitempty"`
}

// NormalizedAgentConfig is the result of validating and canonicalizing a
// revision config.
type NormalizedAgentConfig struct {
	Canonical json.RawMessage
	Digest    string
	Config    AgentConfig
	Aliases   map[string]uuid.UUID
}

type SubagentAlias struct {
	Alias         string    `json:"alias"`
	TargetAgentID uuid.UUID `json:"targetAgentId"`
}

type MaterializedSkill struct {
	Name   string `json:"name,omitempty"`
	Image  string `json:"image"`
	Digest string `json:"digest"`
	Path   string `json:"path"`
}

// ConfigMaterialization is the metadata recorded when a revision is
// activated after its skills have been materialized read-only.
type ConfigMaterialization struct {
	Path   string
	Skills []MaterializedSkill
}

type ConfigRevision struct {
	ID                 uuid.UUID           `json:"-"`
	TenantID           string              `json:"tenantId"`
	AgentID            uuid.UUID           `json:"agentId"`
	RevisionID         string              `json:"revisionId"`
	Digest             string              `json:"digest"`
	Status             string              `json:"status"`
	Config             json.RawMessage     `json:"config"`
	CreatedBy          string              `json:"createdBy"`
	CreatedAt          time.Time           `json:"createdAt"`
	UpdatedAt          time.Time           `json:"updatedAt"`
	ActivatedAt        *time.Time          `json:"activatedAt,omitempty"`
	RejectedReason     *string             `json:"rejectedReason,omitempty"`
	RejectedAt         *time.Time          `json:"rejectedAt,omitempty"`
	ArchivedAt         *time.Time          `json:"archivedAt,omitempty"`
	MaterializedPath   *string             `json:"materializedPath,omitempty"`
	MaterializedAt     *time.Time          `json:"materializedAt,omitempty"`
	MaterializedSkills []MaterializedSkill `json:"materializedSkills,omitempty"`
	Aliases            []SubagentAlias     `json:"aliases,omitempty"`
}

func ValidRevisionID(value string) bool {
	return len(value) <= MaxRevisionIDLength && revisionIDPattern.MatchString(value)
}

func ValidAliasName(value string) bool {
	return len(value) <= 64 && labelPattern.MatchString(value)
}

func ValidSkillName(value string) bool {
	return len(value) <= 64 && labelPattern.MatchString(value)
}

// ParseSkillImage parses "<registry>/<repository>@sha256:<hex>". The digest
// must be present and pinned; tags alone are rejected.
func ParseSkillImage(image string) (SkillImage, error) {
	if image == "" || len(image) > MaxSkillImageLength || strings.TrimSpace(image) != image ||
		strings.Contains(image, "://") || strings.Count(image, "@") != 1 {
		return SkillImage{}, fmt.Errorf("%w: image must be registry/repository@sha256:<digest>", ErrInvalidSkillReference)
	}
	name, digest, _ := strings.Cut(image, "@")
	if !digestPattern.MatchString(digest) {
		return SkillImage{}, fmt.Errorf("%w: digest must be pinned sha256", ErrInvalidSkillReference)
	}
	registry, repository, ok := strings.Cut(name, "/")
	if !ok || registry == "" || repository == "" || !registryPattern.MatchString(registry) {
		return SkillImage{}, fmt.Errorf("%w: invalid registry or repository", ErrInvalidSkillReference)
	}
	if len(repository) > 255 || strings.HasPrefix(repository, "/") || strings.HasSuffix(repository, "/") {
		return SkillImage{}, fmt.Errorf("%w: invalid repository", ErrInvalidSkillReference)
	}
	for _, segment := range strings.Split(repository, "/") {
		if !repoSegment.MatchString(segment) {
			return SkillImage{}, fmt.Errorf("%w: invalid repository segment", ErrInvalidSkillReference)
		}
	}
	return SkillImage{Registry: registry, Repository: repository, Digest: digest}, nil
}

// DefaultSkillName derives the effective skill name from the repository's
// last path segment. It is sanitized to a DNS-1123 label.
func DefaultSkillName(image SkillImage) string {
	segments := strings.Split(image.Repository, "/")
	name := strings.ToLower(segments[len(segments)-1])
	var builder strings.Builder
	lastDash := false
	for _, r := range name {
		valid := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if valid {
			builder.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash && builder.Len() > 0 {
			builder.WriteByte('-')
			lastDash = true
		}
	}
	result := strings.Trim(builder.String(), "-")
	if len(result) > 63 {
		result = strings.Trim(result[:63], "-")
	}
	if result == "" {
		result = "skill"
	}
	return result
}

// EffectiveSkillName returns the declared name or the derived default.
func EffectiveSkillName(ref SkillRef) string {
	if ref.Name != "" {
		return ref.Name
	}
	parsed, err := ParseSkillImage(ref.Image)
	if err != nil {
		return "skill"
	}
	return DefaultSkillName(parsed)
}

// CanonicalJSON parses arbitrary JSON rejecting duplicate object keys and
// re-encodes it with recursively sorted object keys and no insignificant
// whitespace (HTML escaping disabled). Numbers keep their lexical form.
func CanonicalJSON(raw []byte) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	value, err := decodeCanonicalValue(decoder)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("unexpected trailing JSON")
		}
		return nil, err
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buffer.Bytes(), []byte("\n")), nil
}

func decodeCanonicalValue(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return token, nil
	}
	switch delim {
	case '{':
		object := make(map[string]any)
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyToken.(string)
			if !ok {
				return nil, errors.New("invalid JSON object key")
			}
			if _, duplicate := object[key]; duplicate {
				return nil, errors.New("duplicate JSON object key")
			}
			value, err := decodeCanonicalValue(decoder)
			if err != nil {
				return nil, err
			}
			object[key] = value
		}
		end, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		if end != json.Delim('}') {
			return nil, errors.New("invalid JSON object")
		}
		return object, nil
	case '[':
		array := make([]any, 0)
		for decoder.More() {
			value, err := decodeCanonicalValue(decoder)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		end, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		if end != json.Delim(']') {
			return nil, errors.New("invalid JSON array")
		}
		return array, nil
	default:
		return nil, errors.New("invalid JSON delimiter")
	}
}

// NormalizeAgentConfig canonicalizes, validates and digests a revision
// config. Agent-scoped alias self-targets are rejected here; alias target
// existence in the tenant is verified by the store.
func NormalizeAgentConfig(raw json.RawMessage, agentID uuid.UUID) (NormalizedAgentConfig, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: config is required", ErrInvalidConfig)
	}
	if len(raw) > MaxConfigBytes {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: config exceeds %d bytes", ErrInvalidConfig, MaxConfigBytes)
	}
	canonical, err := CanonicalJSON(raw)
	if err != nil {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: config is not valid JSON: %v", ErrInvalidConfig, err)
	}
	if len(canonical) > MaxConfigBytes {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: config exceeds %d bytes", ErrInvalidConfig, MaxConfigBytes)
	}
	if len(canonical) == 0 || canonical[0] != '{' {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: config must be a JSON object", ErrInvalidConfig)
	}
	var config AgentConfig
	decoder := json.NewDecoder(bytes.NewReader(canonical))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if err := ensureEOF(decoder); err != nil {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if len(config.Prompt) > MaxConfigPromptBytes || len(config.Instructions) > MaxConfigInstrBytes {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: prompt or instructions exceed bounds", ErrInvalidConfig)
	}
	if err := validateJSONObject("modelParams", config.ModelParams, MaxConfigModelBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if err := validateJSONObject("toolConfig", config.ToolConfig, MaxConfigToolBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if err := validateJSONObject("approvalConfig", config.ApprovalConfig, MaxConfigApprovalBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if err := validateJSONObject("metadata", config.Metadata, MaxConfigMetadataBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if len(config.Skills) > MaxConfigSkills {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: too many skills (max %d)", ErrInvalidConfig, MaxConfigSkills)
	}
	skillNames := make(map[string]struct{}, len(config.Skills))
	for i, skill := range config.Skills {
		parsed, err := ParseSkillImage(skill.Image)
		if err != nil {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: skills[%d]: %v", ErrInvalidConfig, i, err)
		}
		if skill.Name != "" && !ValidSkillName(skill.Name) {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: skills[%d].name must be a DNS-1123 label", ErrInvalidConfig, i)
		}
		if skill.CredentialRef != "" && !credentialPattern.MatchString(skill.CredentialRef) {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: skills[%d].credentialRef is invalid", ErrInvalidConfig, i)
		}
		name := skill.Name
		if name == "" {
			name = DefaultSkillName(parsed)
		}
		if _, duplicate := skillNames[name]; duplicate {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: duplicate skill name %q", ErrInvalidConfig, name)
		}
		skillNames[name] = struct{}{}
	}
	if len(config.Subagents) > MaxConfigAliases {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: too many subagent aliases (max %d)", ErrInvalidConfig, MaxConfigAliases)
	}
	aliases := make(map[string]uuid.UUID, len(config.Subagents))
	for alias, target := range config.Subagents {
		if !ValidAliasName(alias) {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: alias %q must be a DNS-1123 label", ErrInvalidAlias, alias)
		}
		targetID, err := uuid.Parse(target)
		if err != nil {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: alias %q target must be an agent UUID", ErrInvalidAlias, alias)
		}
		if agentID != uuid.Nil && targetID == agentID {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: alias %q cannot target its own agent", ErrInvalidAlias, alias)
		}
		aliases[alias] = targetID
	}
	sum := sha256.Sum256(canonical)
	return NormalizedAgentConfig{
		Canonical: canonical,
		Digest:    "sha256:" + hex.EncodeToString(sum[:]),
		Config:    config,
		Aliases:   aliases,
	}, nil
}

func ensureEOF(decoder *json.Decoder) error {
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected trailing JSON")
		}
		return err
	}
	return nil
}

func validateJSONObject(name string, raw json.RawMessage, max int) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if len(raw) > max {
		return fmt.Errorf("%w: %s exceeds %d bytes", ErrInvalidConfig, name, max)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return fmt.Errorf("%w: %s must be a JSON object", ErrInvalidConfig, name)
	}
	return nil
}

// DecodeAgentConfig decodes an already-canonical revision config without
// re-validating target agents.
func DecodeAgentConfig(raw json.RawMessage) (AgentConfig, error) {
	var config AgentConfig
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return AgentConfig{}, err
	}
	return config, nil
}
