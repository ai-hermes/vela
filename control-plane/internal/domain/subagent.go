package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	DefaultSubagentMaxDepth    = 5
	DefaultSubagentMaxFanout   = 8
	DefaultSubagentMaxCalls    = 32
	DefaultSubagentMaxDuration = time.Hour
	DefaultSubagentMaxTokens   = int64(1_000_000)

	MaxCallAgentAliasRunes  = 64
	MaxCallAgentPromptRunes = 32768
	MaxCallAgentArtifacts   = 64
	MaxArtifactRefBytes     = 2048
)

// SubagentCode is the closed set of error codes returned to a parent runtime
// when a subagent_call is rejected before a child request is created.
type SubagentCode string

const (
	SubagentCodeForbidden      SubagentCode = "forbidden"
	SubagentCodeCycle          SubagentCode = "cycle"
	SubagentCodeDepthExceeded  SubagentCode = "depth_exceeded"
	SubagentCodeBudgetExceeded SubagentCode = "budget_exceeded"
)

// SubagentCodes lists the finite metric label set for dispatch rejections.
func SubagentCodes() []string {
	return []string{
		string(SubagentCodeForbidden),
		string(SubagentCodeCycle),
		string(SubagentCodeDepthExceeded),
		string(SubagentCodeBudgetExceeded),
	}
}

var (
	ErrInvalidCallAgentArguments = errors.New("invalid call_agent arguments")
	// ErrSubagentTargetUnavailable marks a retryable target-resolution
	// failure (deleted/disabled target Agent, missing binding, or dedicated
	// aggregate not provisioned). The subagent wait stays open so its
	// deadline applies and later observations can retry dispatch.
	ErrSubagentTargetUnavailable = errors.New("subagent target unavailable")
)

// SubagentLimits are the configured bounds for the subagent call tree. They
// are inherited implicitly through request lineage and the persisted budget
// columns (root_request_id, call_path, budget_tokens, budget_deadline_at).
type SubagentLimits struct {
	MaxDepth    int
	MaxFanout   int
	MaxCalls    int
	MaxDuration time.Duration
	MaxTokens   int64
}

// DefaultSubagentLimits returns the bounded default call-tree limits.
func DefaultSubagentLimits() SubagentLimits {
	return SubagentLimits{
		MaxDepth:    DefaultSubagentMaxDepth,
		MaxFanout:   DefaultSubagentMaxFanout,
		MaxCalls:    DefaultSubagentMaxCalls,
		MaxDuration: DefaultSubagentMaxDuration,
		MaxTokens:   DefaultSubagentMaxTokens,
	}
}

// ArtifactRef is the normalized §7.2 artifact reference shape. Only the fixed
// wire fields are retained; call_agent validation drops unknown/ill-typed
// optional fields instead of being stricter than the §4.5 schema.
type ArtifactRef struct {
	URI       string `json:"uri"`
	MediaType string `json:"mediaType,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      *int64 `json:"size,omitempty"`
	Digest    string `json:"digest,omitempty"`
}

// CallAgentArguments is the validated call_agent tool argument subset the
// control plane needs for dispatch: target alias, prompt, and optional
// artifact references propagated to the child request.
type CallAgentArguments struct {
	Agent         string
	Prompt        string
	Artifacts     []ArtifactRef
	ArtifactsJSON json.RawMessage
}

// ParseCallAgentArguments validates the fixed call_agent argument schema
// (agent and prompt required, no unknown top-level fields, size bounds) so a
// malformed pending resolves immediately as a tool error instead of creating a
// child request. Alias format is left to the active-revision alias resolver so
// an invalid alias format maps to the same forbidden rejection as an unknown
// alias.
func ParseCallAgentArguments(raw json.RawMessage) (CallAgentArguments, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return CallAgentArguments{}, fmt.Errorf("%w: arguments are required", ErrInvalidCallAgentArguments)
	}
	var wire struct {
		Agent     *string         `json:"agent"`
		Prompt    *string         `json:"prompt"`
		Artifacts json.RawMessage `json:"artifacts"`
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return CallAgentArguments{}, fmt.Errorf("%w: %v", ErrInvalidCallAgentArguments, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return CallAgentArguments{}, fmt.Errorf("%w: trailing JSON", ErrInvalidCallAgentArguments)
	}
	if wire.Agent == nil || utf8.RuneCountInString(*wire.Agent) > MaxCallAgentAliasRunes {
		return CallAgentArguments{}, fmt.Errorf("%w: agent is required and bounded", ErrInvalidCallAgentArguments)
	}
	if wire.Prompt == nil || utf8.RuneCountInString(*wire.Prompt) > MaxCallAgentPromptRunes {
		return CallAgentArguments{}, fmt.Errorf("%w: prompt is required and bounded", ErrInvalidCallAgentArguments)
	}
	artifacts, artifactsJSON, err := parseCallAgentArtifacts(wire.Artifacts)
	if err != nil {
		return CallAgentArguments{}, err
	}
	return CallAgentArguments{
		Agent: *wire.Agent, Prompt: *wire.Prompt,
		Artifacts: artifacts, ArtifactsJSON: artifactsJSON,
	}, nil
}

func parseCallAgentArtifacts(raw json.RawMessage) ([]ArtifactRef, json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil, nil
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return nil, nil, fmt.Errorf("%w: artifacts must be an array", ErrInvalidCallAgentArguments)
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, nil, fmt.Errorf("%w: artifacts must be an array", ErrInvalidCallAgentArguments)
	}
	if len(items) > MaxCallAgentArtifacts {
		return nil, nil, fmt.Errorf("%w: artifacts must contain at most %d items", ErrInvalidCallAgentArguments, MaxCallAgentArtifacts)
	}
	artifacts := make([]ArtifactRef, 0, len(items))
	for index, rawItem := range items {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(rawItem, &object); err != nil || object == nil {
			return nil, nil, fmt.Errorf("%w: artifacts[%d] must be an object", ErrInvalidCallAgentArguments, index)
		}
		uriRaw, ok := object["uri"]
		if !ok {
			return nil, nil, fmt.Errorf("%w: artifacts[%d].uri is required", ErrInvalidCallAgentArguments, index)
		}
		var uri string
		if err := json.Unmarshal(uriRaw, &uri); err != nil || uri == "" {
			return nil, nil, fmt.Errorf("%w: artifacts[%d].uri must be a non-empty string", ErrInvalidCallAgentArguments, index)
		}
		ref := ArtifactRef{URI: uri}
		ref.MediaType = optionalArtifactString(object, "mediaType")
		ref.Name = optionalArtifactString(object, "name")
		ref.Digest = optionalArtifactString(object, "digest")
		if sizeRaw, ok := object["size"]; ok {
			var value float64
			if err := json.Unmarshal(sizeRaw, &value); err == nil && value >= 0 && value == math.Trunc(value) && value <= math.MaxInt64 {
				size := int64(value)
				ref.Size = &size
			}
		}
		serialized, err := json.Marshal(ref)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: artifacts[%d] is not serializable", ErrInvalidCallAgentArguments, index)
		}
		if len(serialized) > MaxArtifactRefBytes {
			return nil, nil, fmt.Errorf("%w: artifacts[%d] exceeds %d bytes", ErrInvalidCallAgentArguments, index, MaxArtifactRefBytes)
		}
		artifacts = append(artifacts, ref)
	}
	normalized, err := json.Marshal(artifacts)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: normalize artifacts: %v", ErrInvalidCallAgentArguments, err)
	}
	return artifacts, normalized, nil
}

func optionalArtifactString(object map[string]json.RawMessage, field string) string {
	raw, ok := object[field]
	if !ok {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return value
}

// ValidateResultArtifacts validates and normalizes the §7.2 artifact
// references carried by a child terminal result before they are injected into
// the parent wait resolution payload. Unlike call_agent's lenient normalization
// (which drops unsupported optional fields), a result payload is strict:
// unknown fields, invalid field types, empty uri, >64 items and >2 KiB per
// serialized reference are rejected.
func ValidateResultArtifacts(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, fmt.Errorf("artifacts must be an array")
	}
	if len(items) > MaxCallAgentArtifacts {
		return nil, fmt.Errorf("artifacts must contain at most %d items", MaxCallAgentArtifacts)
	}
	refs := make([]ArtifactRef, 0, len(items))
	for index, rawItem := range items {
		ref, err := validateResultArtifact(rawItem)
		if err != nil {
			return nil, fmt.Errorf("artifacts[%d]: %w", index, err)
		}
		refs = append(refs, ref)
	}
	normalized, err := json.Marshal(refs)
	if err != nil {
		return nil, fmt.Errorf("normalize artifacts: %v", err)
	}
	return normalized, nil
}

func validateResultArtifact(rawItem json.RawMessage) (ArtifactRef, error) {
	var wire struct {
		URI       *string `json:"uri"`
		MediaType *string `json:"mediaType"`
		Name      *string `json:"name"`
		Size      *int64  `json:"size"`
		Digest    *string `json:"digest"`
	}
	decoder := json.NewDecoder(bytes.NewReader(rawItem))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return ArtifactRef{}, fmt.Errorf("is invalid: %v", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return ArtifactRef{}, fmt.Errorf("has trailing JSON")
	}
	if wire.URI == nil || *wire.URI == "" {
		return ArtifactRef{}, fmt.Errorf("uri must be a non-empty string")
	}
	if wire.Size != nil && *wire.Size < 0 {
		return ArtifactRef{}, fmt.Errorf("size must be non-negative")
	}
	ref := ArtifactRef{URI: *wire.URI}
	if wire.MediaType != nil {
		ref.MediaType = *wire.MediaType
	}
	if wire.Name != nil {
		ref.Name = *wire.Name
	}
	if wire.Size != nil {
		value := *wire.Size
		ref.Size = &value
	}
	if wire.Digest != nil {
		ref.Digest = *wire.Digest
	}
	serialized, err := json.Marshal(ref)
	if err != nil {
		return ArtifactRef{}, fmt.Errorf("is not serializable")
	}
	if len(serialized) > MaxArtifactRefBytes {
		return ArtifactRef{}, fmt.Errorf("exceeds %d bytes", MaxArtifactRefBytes)
	}
	return ref, nil
}

// SanitizeResultArtifacts applies the same §7.2 shape/bounds as
// ValidateResultArtifacts per item, but drops invalid entries instead of
// failing the whole result. Settlement must never retry forever because a
// child emitted an invalid optional artifacts list; the parent wait still
// resolves as result with output/usage and the valid artifact subset (or no
// artifacts when none survive).
func SanitizeResultArtifacts(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil
	}
	refs := make([]ArtifactRef, 0, len(items))
	for _, rawItem := range items {
		if len(refs) >= MaxCallAgentArtifacts {
			break
		}
		ref, err := validateResultArtifact(rawItem)
		if err != nil {
			continue
		}
		refs = append(refs, ref)
	}
	if len(refs) == 0 {
		return nil
	}
	normalized, err := json.Marshal(refs)
	if err != nil {
		return nil
	}
	return normalized
}

// TokenUsage sums reported inputTokens + outputTokens from a v2 §7.1 usage[]
// document (terminal result or GET observation). Negative values are ignored
// so malformed usage can never refund/erase already-charged tree budget.
func TokenUsage(raw json.RawMessage) int64 {
	var document struct {
		Usage []struct {
			InputTokens  int64 `json:"inputTokens"`
			OutputTokens int64 `json:"outputTokens"`
		} `json:"usage"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &document) != nil {
		return 0
	}
	var total int64
	for _, item := range document.Usage {
		if item.InputTokens > 0 {
			total += item.InputTokens
		}
		if item.OutputTokens > 0 {
			total += item.OutputTokens
		}
	}
	return total
}

// SubagentLineageError reports a parent_wait_id collision whose existing child
// cannot be reused (or is an anomalous pre-existing row). The observation
// transaction rolls back so the reconciler retries instead of reusing another
// request's child, and the reconciler audits the lineage mismatch.
type SubagentLineageError struct {
	WaitID          uuid.UUID
	PendingID       string
	ParentRequestID uuid.UUID
	TenantID        string
	ExistingChildID uuid.UUID
}

func (e *SubagentLineageError) Error() string {
	if e.ExistingChildID != uuid.Nil {
		return fmt.Sprintf("existing subagent child lineage mismatch for wait %s parent %s: child %s already exists",
			e.WaitID, e.ParentRequestID, e.ExistingChildID)
	}
	return fmt.Sprintf("existing subagent child lineage mismatch for wait %s parent %s", e.WaitID, e.ParentRequestID)
}

// SubagentDispatched reports a child request created in the same transaction
// as its parent subagent_call wait.
type SubagentDispatched struct {
	WaitID          uuid.UUID
	PendingID       string
	ChildRequestID  uuid.UUID
	ChildRequestKey string
	TargetAgentID   uuid.UUID
}

// SubagentRejection reports a subagent_call wait resolved immediately as an
// error (no child request was created) in the committed observation
// transaction.
type SubagentRejection struct {
	WaitID    uuid.UUID
	PendingID string
	Kind      string
	Code      SubagentCode
}
