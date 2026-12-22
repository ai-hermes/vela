package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	DefaultSubagentMaxDepth    = 5
	DefaultSubagentMaxFanout   = 8
	DefaultSubagentMaxCalls    = 32
	DefaultSubagentMaxDuration = time.Hour

	MaxCallAgentAliasRunes  = 64
	MaxCallAgentPromptRunes = 32768
)

var ErrInvalidCallAgentArguments = errors.New("invalid call_agent arguments")

// SubagentLimits are the environment-configured bounds for the subagent call
// tree. They are inherited implicitly through request lineage: every child
// shares the root request (root_request_id), ancestor path (call_path) and
// root creation time (duration anchor).
type SubagentLimits struct {
	MaxDepth    int
	MaxFanout   int
	MaxCalls    int
	MaxDuration time.Duration
}

// SubagentLimitsFromEnv reads and validates the CONTROL_SUBAGENT_* limits.
// Defaults are bounded (depth 5, fanout 8, calls 32, duration 1h).
func SubagentLimitsFromEnv() (SubagentLimits, error) {
	limits := SubagentLimits{
		MaxDepth:    DefaultSubagentMaxDepth,
		MaxFanout:   DefaultSubagentMaxFanout,
		MaxCalls:    DefaultSubagentMaxCalls,
		MaxDuration: DefaultSubagentMaxDuration,
	}
	var err error
	if limits.MaxDepth, err = positiveEnvInt("CONTROL_SUBAGENT_MAX_DEPTH", limits.MaxDepth); err != nil {
		return SubagentLimits{}, err
	}
	if limits.MaxFanout, err = positiveEnvInt("CONTROL_SUBAGENT_MAX_FANOUT", limits.MaxFanout); err != nil {
		return SubagentLimits{}, err
	}
	if limits.MaxCalls, err = positiveEnvInt("CONTROL_SUBAGENT_MAX_CALLS", limits.MaxCalls); err != nil {
		return SubagentLimits{}, err
	}
	if limits.MaxDuration, err = positiveEnvDuration("CONTROL_SUBAGENT_MAX_DURATION", limits.MaxDuration); err != nil {
		return SubagentLimits{}, err
	}
	return limits, nil
}

func positiveEnvInt(name string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func positiveEnvDuration(name string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

// CallAgentArguments is the validated call_agent tool argument subset the
// control plane needs for dispatch. Artifact references are validated and
// normalized by the runtime per v2 §4.5; only agent and prompt are interpreted
// here.
type CallAgentArguments struct {
	Agent  string
	Prompt string
}

// ParseCallAgentArguments validates the fixed call_agent argument schema
// (agent and prompt required, no unknown top-level fields, size bounds) so a
// malformed pending resolves immediately as a tool error instead of creating a
// child request.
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
	if wire.Agent == nil || !ValidAliasName(*wire.Agent) {
		return CallAgentArguments{}, fmt.Errorf("%w: agent must be a valid alias", ErrInvalidCallAgentArguments)
	}
	if wire.Prompt == nil || utf8.RuneCountInString(*wire.Prompt) > MaxCallAgentPromptRunes {
		return CallAgentArguments{}, fmt.Errorf("%w: prompt is required and bounded", ErrInvalidCallAgentArguments)
	}
	return CallAgentArguments{Agent: *wire.Agent, Prompt: *wire.Prompt}, nil
}

// SubagentWaitID derives a deterministic wait id for a subagent_call pending.
// It keeps subagent waits addressable by tests and operators without changing
// the uniqueness contract of (request_uuid, pending_id).
func SubagentWaitID(requestUUID uuid.UUID, pendingID string) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("vela:subagent-wait:"+requestUUID.String()+":"+pendingID))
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
// error (no child request was created).
type SubagentRejection struct {
	WaitID    uuid.UUID
	PendingID string
	Kind      string
	Name      string
	Code      string
	Message   string
}
