package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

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
	MaxAliasLength          = 64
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
	ErrRestoreSource              = errors.New("config revision is not restorable")
	ErrRestoreConflict            = errors.New("idempotency key conflict")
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
	ErrSkillRegistryForbidden     = errors.New("skill registry destination is not allowed")
	ErrApprovalPrincipal          = errors.New("pending approval requires a different admin principal")
)

var (
	revisionIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	labelPattern      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	aliasPattern      = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`)
	credentialPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	registryPattern   = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?(?::[0-9]{1,5})?$`)
	repoSegment       = regexp.MustCompile(`^[a-z0-9]+(?:[._-][a-z0-9]+)*$`)
	digestPattern     = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// ConfigReference identifies one immutable Agent config revision on the Actor wire.
type ConfigReference struct {
	RevisionID string `json:"revisionId"`
	Digest     string `json:"digest"`
}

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
	RunBudget      json.RawMessage   `json:"runBudget,omitempty"`
	ToolConfig     json.RawMessage   `json:"toolConfig,omitempty"`
	ApprovalConfig json.RawMessage   `json:"approvalConfig,omitempty"`
	Skills         []SkillRef        `json:"skills,omitempty"`
	Subagents      map[string]string `json:"subagents,omitempty"`
	Metadata       json.RawMessage   `json:"metadata,omitempty"`
	MCPServers     json.RawMessage   `json:"mcpServers,omitempty"`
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

type ConfigRevisionFilter struct {
	CursorTime *time.Time
	CursorID   *uuid.UUID
}

type MaterializedSkill struct {
	Name   string `json:"name,omitempty"`
	Image  string `json:"image"`
	Digest string `json:"digest"`
	// Path is internal to the materializer and is never serialized or returned.
	Path string `json:"-"`
}

// ConfigMaterialization is the metadata recorded when a revision is
// activated after its skills have been materialized read-only.
type ConfigMaterialization struct {
	ReadyBundle *ConfigBundleReference
	Path        string
	Skills      []MaterializedSkill

	SkillLicenseDecisions []SkillLicenseAuditDecision `json:"-"`
}

// SkillLicenseAuditDecision contains only evidence safe for the internal audit chain.
type SkillLicenseAuditDecision struct {
	Image         string `json:"image"`
	LeafDigest    string `json:"leafDigest"`
	Source        string `json:"source"`
	SPDXID        string `json:"spdxId,omitempty"`
	PolicyVersion string `json:"policyVersion"`
	Decision      string `json:"decision"`
	ReasonCode    string `json:"reasonCode"`
}

type ConfigBundleReference struct {
	ContentKey, DiffID string
}

type ConfigRevision struct {
	RestoredFrom       string              `json:"restoredFrom,omitempty"`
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
	MaterializedAt     *time.Time          `json:"materializedAt,omitempty"`
	MaterializedSkills []MaterializedSkill `json:"materializedSkills,omitempty"`
	Aliases            []SubagentAlias     `json:"aliases,omitempty"`
}

func ValidRevisionID(value string) bool {
	return value != "active" && len(value) <= MaxRevisionIDLength && revisionIDPattern.MatchString(value)
}

func ValidAliasName(value string) bool {
	return len(value) <= MaxAliasLength && aliasPattern.MatchString(value)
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
	if strings.EqualFold(registry, "docker.io") || strings.EqualFold(registry, "index.docker.io") {
		// Docker Hub official images live under library/; accept the short
		// form and normalize it to the canonical repository path.
		if !strings.Contains(repository, "/") {
			repository = "library/" + repository
		}
		if len(repository) > 255 {
			return SkillImage{}, fmt.Errorf("%w: invalid repository", ErrInvalidSkillReference)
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

// CanonicalJSON parses JSON and re-encodes it according to RFC 8785 (JCS):
// object keys are sorted by UTF-16 code units, numbers use ECMAScript
// Number::toString formatting, strings use minimal JSON escaping without
// HTML escaping, and no insignificant whitespace is emitted. Duplicate object
// keys, invalid UTF-8 and unpaired surrogates are rejected.
func CanonicalJSON(raw []byte) ([]byte, error) {
	return canonicalJSON(jcsParser{data: raw}, nil)
}

// CanonicalAuditAttrs preserves exact unsafe integer literals as decimal strings.
func CanonicalAuditAttrs(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return []byte("{}"), nil
	}
	// Reserve one nesting level for the enclosing audit row.
	attrs, err := canonicalJSON(jcsParser{data: raw, depth: 1, auditIntegers: true}, nil)
	if err == nil && attrs[0] != '{' {
		return nil, errors.New("audit attrs must be an object")
	}
	return attrs, err
}

func canonicalJSON(parser jcsParser, validate func(any) error) ([]byte, error) {
	if !utf8.Valid(parser.data) {
		return nil, errors.New("JSON is not valid UTF-8")
	}
	value, err := parser.parseDocument()
	if err != nil {
		return nil, err
	}
	if validate != nil {
		if err := validate(value); err != nil {
			return nil, err
		}
	}
	var buffer bytes.Buffer
	if err := writeJCSValue(&buffer, value); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

type jcsParser struct {
	data          []byte
	pos, depth    int
	auditIntegers bool
	revision      bool
}

var errDuplicateJSONKey = errors.New("duplicate JSON object key")

func (p *jcsParser) parseDocument() (any, error) {
	value, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	p.skipSpace()
	if p.pos != len(p.data) {
		return nil, errors.New("unexpected trailing JSON")
	}
	return value, nil
}

func (p *jcsParser) skipSpace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *jcsParser) parseValue() (any, error) {
	p.skipSpace()
	if p.pos >= len(p.data) {
		return nil, errors.New("unexpected end of JSON")
	}
	switch p.data[p.pos] {
	case '{':
		return p.parseObject()
	case '[':
		return p.parseArray()
	case '"':
		return p.parseString()
	case 't':
		if bytes.HasPrefix(p.data[p.pos:], []byte("true")) {
			p.pos += 4
			return true, nil
		}
		return nil, errors.New("invalid JSON literal")
	case 'f':
		if bytes.HasPrefix(p.data[p.pos:], []byte("false")) {
			p.pos += 5
			return false, nil
		}
		return nil, errors.New("invalid JSON literal")
	case 'n':
		if bytes.HasPrefix(p.data[p.pos:], []byte("null")) {
			p.pos += 4
			return nil, nil
		}
		return nil, errors.New("invalid JSON literal")
	default:
		if p.data[p.pos] == '-' || (p.data[p.pos] >= '0' && p.data[p.pos] <= '9') {
			return p.parseNumber()
		}
		return nil, errors.New("invalid JSON value")
	}
}

func (p *jcsParser) parseObject() (any, error) {
	p.depth++
	if p.depth > 512 {
		return nil, errors.New("JSON nesting is too deep")
	}
	defer func() { p.depth-- }()
	p.pos++ // {
	object := make(map[string]any)
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == '}' {
		p.pos++
		return object, nil
	}
	for {
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != '"' {
			return nil, errors.New("invalid JSON object key")
		}
		key, err := p.parseString()
		if err != nil {
			return nil, err
		}
		mcpServers := p.revision && p.depth == 1 && strings.EqualFold(key, "mcpServers")
		if _, duplicate := object[key]; duplicate {
			if mcpServers {
				return nil, ErrInvalidMCPServers
			}
			return nil, errDuplicateJSONKey
		}
		p.skipSpace()
		if p.pos >= len(p.data) || p.data[p.pos] != ':' {
			return nil, errors.New("invalid JSON object")
		}
		p.pos++
		value, err := p.parseValue()
		if err != nil {
			if mcpServers && err == errDuplicateJSONKey {
				return nil, ErrInvalidMCPServers
			}
			return nil, err
		}
		object[key] = value
		p.skipSpace()
		if p.pos >= len(p.data) {
			return nil, errors.New("invalid JSON object")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return object, nil
		default:
			return nil, errors.New("invalid JSON object")
		}
	}
}

func (p *jcsParser) parseArray() (any, error) {
	p.depth++
	if p.depth > 512 {
		return nil, errors.New("JSON nesting is too deep")
	}
	defer func() { p.depth-- }()
	p.pos++ // [
	array := make([]any, 0)
	p.skipSpace()
	if p.pos < len(p.data) && p.data[p.pos] == ']' {
		p.pos++
		return array, nil
	}
	for {
		value, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		array = append(array, value)
		p.skipSpace()
		if p.pos >= len(p.data) {
			return nil, errors.New("invalid JSON array")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return array, nil
		default:
			return nil, errors.New("invalid JSON array")
		}
	}
}

func (p *jcsParser) parseString() (string, error) {
	p.pos++ // opening quote
	var builder strings.Builder
	for p.pos < len(p.data) {
		current := p.data[p.pos]
		switch {
		case current == '"':
			p.pos++
			return builder.String(), nil
		case current == '\\':
			p.pos++
			if p.pos >= len(p.data) {
				return "", errors.New("unterminated JSON escape")
			}
			escape := p.data[p.pos]
			p.pos++
			switch escape {
			case '"', '\\', '/':
				builder.WriteByte(escape)
			case 'b':
				builder.WriteByte('\b')
			case 'f':
				builder.WriteByte('\f')
			case 'n':
				builder.WriteByte('\n')
			case 'r':
				builder.WriteByte('\r')
			case 't':
				builder.WriteByte('\t')
			case 'u':
				value, err := p.parseHex4()
				if err != nil {
					return "", err
				}
				if value >= 0xD800 && value <= 0xDBFF {
					if p.pos+2 > len(p.data) || p.data[p.pos] != '\\' || p.data[p.pos+1] != 'u' {
						return "", errors.New("unpaired UTF-16 surrogate")
					}
					p.pos += 2
					low, err := p.parseHex4()
					if err != nil {
						return "", err
					}
					if low < 0xDC00 || low > 0xDFFF {
						return "", errors.New("unpaired UTF-16 surrogate")
					}
					builder.WriteRune(utf16.DecodeRune(rune(value), rune(low)))
				} else if value >= 0xDC00 && value <= 0xDFFF {
					return "", errors.New("unpaired UTF-16 surrogate")
				} else {
					builder.WriteRune(rune(value))
				}
			default:
				return "", errors.New("invalid JSON escape")
			}
		case current < 0x20:
			return "", errors.New("unescaped control character in JSON string")
		case current < utf8.RuneSelf:
			builder.WriteByte(current)
			p.pos++
		default:
			r, size := utf8.DecodeRune(p.data[p.pos:])
			if r == utf8.RuneError && size == 1 {
				return "", errors.New("invalid UTF-8 in JSON string")
			}
			builder.WriteRune(r)
			p.pos += size
		}
	}
	return "", errors.New("unterminated JSON string")
}

func (p *jcsParser) parseHex4() (uint16, error) {
	if p.pos+4 > len(p.data) {
		return 0, errors.New("truncated unicode escape")
	}
	var value uint16
	for i := 0; i < 4; i++ {
		c := p.data[p.pos+i]
		value <<= 4
		switch {
		case c >= '0' && c <= '9':
			value |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			value |= uint16(c-'a') + 10
		case c >= 'A' && c <= 'F':
			value |= uint16(c-'A') + 10
		default:
			return 0, errors.New("invalid unicode escape")
		}
	}
	p.pos += 4
	return value, nil
}

func (p *jcsParser) parseNumber() (any, error) {
	start := p.pos
	if p.data[p.pos] == '-' {
		p.pos++
	}
	if p.pos >= len(p.data) {
		return nil, errors.New("invalid JSON number")
	}
	if p.data[p.pos] == '0' {
		p.pos++
		if p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			return nil, errors.New("leading zero in JSON number")
		}
	} else if p.data[p.pos] >= '1' && p.data[p.pos] <= '9' {
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
	} else {
		return nil, errors.New("invalid JSON number")
	}
	if p.pos < len(p.data) && p.data[p.pos] == '.' {
		p.pos++
		if p.pos >= len(p.data) || p.data[p.pos] < '0' || p.data[p.pos] > '9' {
			return nil, errors.New("invalid JSON number fraction")
		}
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
	}
	if p.pos < len(p.data) && (p.data[p.pos] == 'e' || p.data[p.pos] == 'E') {
		p.pos++
		if p.pos < len(p.data) && (p.data[p.pos] == '+' || p.data[p.pos] == '-') {
			p.pos++
		}
		if p.pos >= len(p.data) || p.data[p.pos] < '0' || p.data[p.pos] > '9' {
			return nil, errors.New("invalid JSON number exponent")
		}
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
	}
	number := json.Number(p.data[start:p.pos])
	if p.auditIntegers && !strings.ContainsAny(string(number), ".eE") {
		n, err := number.Int64()
		if err != nil || n < -maxSafeInteger || n > maxSafeInteger {
			return string(number), nil
		}
	}
	return number, nil
}

func writeJCSValue(buffer *bytes.Buffer, value any) error {
	switch typed := value.(type) {
	case nil:
		buffer.WriteString("null")
	case bool:
		if typed {
			buffer.WriteString("true")
		} else {
			buffer.WriteString("false")
		}
	case string:
		writeJCSString(buffer, typed)
	case json.Number:
		number, err := strconv.ParseFloat(string(typed), 64)
		if err != nil || math.IsInf(number, 0) || math.IsNaN(number) {
			return errors.New("JSON number is outside IEEE-754 double range")
		}
		formatted, err := formatJCSNumber(number)
		if err != nil {
			return err
		}
		buffer.WriteString(formatted)
	case []any:
		buffer.WriteByte('[')
		for i, item := range typed {
			if i > 0 {
				buffer.WriteByte(',')
			}
			if err := writeJCSValue(buffer, item); err != nil {
				return err
			}
		}
		buffer.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sortUTF16Strings(keys)
		buffer.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				buffer.WriteByte(',')
			}
			writeJCSString(buffer, key)
			buffer.WriteByte(':')
			if err := writeJCSValue(buffer, typed[key]); err != nil {
				return err
			}
		}
		buffer.WriteByte('}')
	default:
		return fmt.Errorf("unsupported JSON value %T", value)
	}
	return nil
}

func sortUTF16Strings(values []string) {
	// Insertion sort is fine for config object keys and avoids allocating
	// UTF-16 slices for every comparison in the common small-object case.
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && compareUTF16(values[j], values[j-1]) < 0; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

func compareUTF16(a, b string) int {
	left := utf16.Encode([]rune(a))
	right := utf16.Encode([]rune(b))
	limit := len(left)
	if len(right) < limit {
		limit = len(right)
	}
	for i := 0; i < limit; i++ {
		if left[i] != right[i] {
			if left[i] < right[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(left) < len(right):
		return -1
	case len(left) > len(right):
		return 1
	default:
		return 0
	}
}

func writeJCSString(buffer *bytes.Buffer, value string) {
	buffer.WriteByte('"')
	const hexDigits = "0123456789abcdef"
	for _, r := range value {
		switch r {
		case '"':
			buffer.WriteString(`\"`)
		case '\\':
			buffer.WriteString(`\\`)
		case '\b':
			buffer.WriteString(`\b`)
		case '\f':
			buffer.WriteString(`\f`)
		case '\n':
			buffer.WriteString(`\n`)
		case '\r':
			buffer.WriteString(`\r`)
		case '\t':
			buffer.WriteString(`\t`)
		default:
			if r < 0x20 {
				buffer.WriteString(`\u00`)
				buffer.WriteByte(hexDigits[(r>>4)&0xf])
				buffer.WriteByte(hexDigits[r&0xf])
			} else {
				buffer.WriteRune(r)
			}
		}
	}
	buffer.WriteByte('"')
}

// formatJCSNumber formats an IEEE-754 double using the ECMAScript
// Number::toString algorithm required by RFC 8785 section 3.2.2.3.
func formatJCSNumber(value float64) (string, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return "", errors.New("non-finite JSON number")
	}
	if value == 0 {
		return "0", nil
	}
	negative := math.Signbit(value)
	if negative {
		value = -value
	}
	raw := strconv.FormatFloat(value, 'e', -1, 64)
	mantissa, exponentPart, ok := strings.Cut(raw, "e")
	if !ok {
		return "", errors.New("cannot format JSON number")
	}
	digits := strings.Replace(mantissa, ".", "", 1)
	exponent, err := strconv.Atoi(exponentPart)
	if err != nil {
		return "", errors.New("cannot format JSON number")
	}
	k := len(digits)
	n := exponent + 1
	var output string
	switch {
	case k <= n && n <= 21:
		output = digits + strings.Repeat("0", n-k)
	case 0 < n && n <= 21:
		output = digits[:n] + "." + digits[n:]
	case -6 < n && n <= 0:
		output = "0." + strings.Repeat("0", -n) + digits
	default:
		exponent = n - 1
		mantissaPart := digits
		if k > 1 {
			mantissaPart = digits[:1] + "." + digits[1:]
		}
		sign := "+"
		if exponent < 0 {
			sign = "-"
			exponent = -exponent
		}
		output = mantissaPart + "e" + sign + strconv.Itoa(exponent)
	}
	if negative {
		output = "-" + output
	}
	return output, nil
}

// NormalizeAgentConfig canonicalizes, validates and digests a revision
// config. Agent-scoped alias self-targets are rejected here; alias target
// existence in the tenant is verified by the store.
func NormalizeAgentConfig(raw json.RawMessage, agentID uuid.UUID) (NormalizedAgentConfig, error) {
	canonical, err := canonicalRevisionConfig(raw)
	if err != nil {
		return NormalizedAgentConfig{}, err
	}
	config, err := decodeAgentConfig(canonical)
	if err != nil {
		return NormalizedAgentConfig{}, err
	}
	if len(config.Prompt) > MaxConfigPromptBytes || len(config.Instructions) > MaxConfigInstrBytes {
		return NormalizedAgentConfig{}, fmt.Errorf("%w: prompt or instructions exceed bounds", ErrInvalidConfig)
	}
	if err := validateJSONObject("modelParams", config.ModelParams, MaxConfigModelBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if len(config.RunBudget) > 0 {
		// Check the original numeric values before JCS rounds them to doubles.
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
		for key := range fields {
			if key != "runBudget" && strings.EqualFold(key, "runBudget") {
				return NormalizedAgentConfig{}, fmt.Errorf("%w: unknown field %q", ErrInvalidConfig, key)
			}
		}
		if _, err := ParseRevisionRunBudget(fields["runBudget"]); err != nil {
			return NormalizedAgentConfig{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
	}
	if err := validateToolPolicy(config.ToolConfig, config.ApprovalConfig); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if err := validateJSONObject("metadata", config.Metadata, MaxConfigMetadataBytes); err != nil {
		return NormalizedAgentConfig{}, err
	}
	if err := validateConfigSkills(config.Skills); err != nil {
		return NormalizedAgentConfig{}, err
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
	return NormalizedAgentConfig{
		Canonical: canonical,
		Digest:    revisionConfigDigest(canonical),
		Config:    config,
		Aliases:   aliases,
	}, nil
}

func validateConfigSkills(skills []SkillRef) error {
	if len(skills) > MaxConfigSkills {
		return fmt.Errorf("%w: too many skills (max %d)", ErrInvalidConfig, MaxConfigSkills)
	}
	skillNames := make(map[string]struct{}, len(skills))
	for i, skill := range skills {
		parsed, err := ParseSkillImage(skill.Image)
		if err != nil {
			return fmt.Errorf("%w: skills[%d]: %v", ErrInvalidConfig, i, err)
		}
		if skill.Name != "" && !ValidSkillName(skill.Name) {
			return fmt.Errorf("%w: skills[%d].name must be a DNS-1123 label", ErrInvalidConfig, i)
		}
		if skill.CredentialRef != "" && !credentialPattern.MatchString(skill.CredentialRef) {
			return fmt.Errorf("%w: skills[%d].credentialRef is invalid", ErrInvalidConfig, i)
		}
		name := skill.Name
		if name == "" {
			name = DefaultSkillName(parsed)
		}
		if _, duplicate := skillNames[name]; duplicate {
			return fmt.Errorf("%w: duplicate skill name %q", ErrInvalidConfig, name)
		}
		skillNames[name] = struct{}{}
	}
	return nil
}

func validateJSONObject(name string, raw json.RawMessage, max int) error {
	_, err := decodeConfigJSONObject(name, raw, max)
	return err
}

func decodeConfigJSONObject(name string, raw json.RawMessage, max int) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	if len(raw) > max {
		return nil, fmt.Errorf("%w: %s exceeds %d bytes", ErrInvalidConfig, name, max)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrInvalidConfig, name)
	}
	return object, nil
}

func canonicalRevisionConfig(raw []byte) ([]byte, error) {
	if len(raw) > MaxConfigBytes {
		return nil, ErrInvalidConfig
	}
	canonical, err := canonicalJSON(jcsParser{data: raw, revision: true}, validateMCPServers)
	if err == ErrInvalidMCPServers {
		return nil, err
	}
	if err != nil || len(canonical) > MaxConfigBytes {
		return nil, ErrInvalidConfig
	}
	return canonical, nil
}

func revisionConfigDigest(canonical []byte) string {
	sum := sha256.Sum256(canonical)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// DecodeAgentConfig checks stored JCS bytes and MCP safety without applying
// creation-time policy validation.
func DecodeAgentConfig(raw json.RawMessage) (AgentConfig, error) {
	canonical, err := canonicalRevisionConfig(raw)
	if err != nil {
		return AgentConfig{}, err
	}
	if !bytes.Equal(canonical, raw) {
		return AgentConfig{}, ErrInvalidConfig
	}
	return decodeAgentConfig(raw)
}

// VerifyAgentConfigSnapshot verifies the digest and skill references before
// a saved revision is materialized.
func VerifyAgentConfigSnapshot(raw json.RawMessage, digest string) (AgentConfig, error) {
	config, err := DecodeAgentConfig(raw)
	if err != nil || revisionConfigDigest(raw) != digest || validateConfigSkills(config.Skills) != nil {
		return AgentConfig{}, ErrInvalidConfig
	}
	return config, nil
}

func decodeAgentConfig(raw []byte) (AgentConfig, error) {
	var config AgentConfig
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return AgentConfig{}, ErrInvalidConfig
	}
	return config, nil
}
