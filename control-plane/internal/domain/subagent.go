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

	SubagentArtifactsPromptPrefix = "\n\n[vela:artifacts]\n"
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

var ErrInvalidCallAgentArguments = errors.New("invalid call_agent arguments")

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

// SubagentChildPrompt returns the child request prompt with the normalized
// artifact references appended in a documented, model-visible block. The child
// request also stores the references in its artifacts column.
func SubagentChildPrompt(prompt string, artifactsJSON json.RawMessage) string {
	trimmed := bytes.TrimSpace(artifactsJSON)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("[]")) {
		return prompt
	}
	return prompt + SubagentArtifactsPromptPrefix + string(trimmed)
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
// error (no child request was created). Resolved is true only after the wait
// transition committed in the observation transaction so audits reflect the
// actual outcome.
type SubagentRejection struct {
	WaitID    uuid.UUID
	PendingID string
	Kind      string
	Name      string
	Code      SubagentCode
	Message   string
	Resolved  bool
}
