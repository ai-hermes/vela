package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const (
	ToolCallEvent = "tool.call"

	maxToolFilterEntries    = 64
	maxToolSelectorBytes    = 128
	maxArgumentSummaryBytes = 512
)

var (
	// Keep selector syntax and limits aligned with domain's S1 allow/deny lists.
	toolSelectorName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)
	toolSelectorMCP  = regexp.MustCompile(`^mcp:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?/(?:[A-Za-z0-9][A-Za-z0-9_-]*|\*)$`)

	ErrInvalidToolFilter       = errors.New("invalid tool.call toolFilter")
	ErrInvalidToolCallApproval = errors.New("tool.call approval payload must be an empty object")
)

// ToolCallHook supplies the subscription metadata expected at admission and evaluation.
type ToolCallHook struct {
	domain.PolicyHook
	ToolFilter []string
	Generation int64
}

// ToolCallPin is the control-plane snapshot. Send only Instruction to the runtime.
type ToolCallPin struct {
	HookID      uuid.UUID
	Generation  int64
	Instruction ToolCallInstruction
}

type ToolCallInstruction struct {
	MatchAll  bool     `json:"matchAll,omitempty"`
	Selectors []string `json:"selectors,omitempty"`
}

// BuildToolCallPin selects the most specific subscription before applying its
// filter. An empty filter on the selected hook suppresses the tenant default.
func BuildToolCallPin(tenantID string, agentID uuid.UUID, candidates []ToolCallHook) (*ToolCallPin, error) {
	var selected *ToolCallHook
	for i := range candidates {
		hook := &candidates[i]
		if hook.TenantID != tenantID || !hook.subscribesToToolCall() || (hook.AgentID != nil && *hook.AgentID != agentID) {
			continue
		}
		if selected == nil || toolCallHookPrecedes(hook, selected) {
			selected = hook
		}
	}
	if selected == nil || (selected.ToolFilter != nil && len(selected.ToolFilter) == 0) {
		return nil, nil
	}
	pin := &ToolCallPin{HookID: selected.ID, Generation: selected.Generation}
	if selected.ToolFilter == nil {
		pin.Instruction.MatchAll = true
		return pin, nil
	}
	if err := ValidateToolFilter(selected.ToolFilter); err != nil {
		return nil, err
	}
	pin.Instruction.Selectors = slices.Clone(selected.ToolFilter)
	slices.Sort(pin.Instruction.Selectors)
	return pin, nil
}

func (h *ToolCallHook) subscribesToToolCall() bool {
	return h.Enabled && slices.Contains(h.Events, ToolCallEvent)
}

// Match the existing ResolvePolicyHook ordering for the supplied candidates.
func toolCallHookPrecedes(hook, selected *ToolCallHook) bool {
	if (hook.AgentID == nil) != (selected.AgentID == nil) {
		return hook.AgentID != nil
	}
	if order := hook.CreatedAt.Compare(selected.CreatedAt); order != 0 {
		return order < 0
	}
	return bytes.Compare(hook.ID[:], selected.ID[:]) < 0
}

// ValidateToolFilter applies the D12 A constraints shared with S1 allow/deny
// lists: at most maxToolFilterEntries selectors, each at most
// maxToolSelectorBytes, non-empty syntax per toolSelectorName/toolSelectorMCP,
// and no duplicates.
func ValidateToolFilter(selectors []string) error {
	if len(selectors) > maxToolFilterEntries {
		return fmt.Errorf("%w: at most %d entries", ErrInvalidToolFilter, maxToolFilterEntries)
	}
	seen := make(map[string]struct{}, len(selectors))
	for i, selector := range selectors {
		if len(selector) > maxToolSelectorBytes ||
			(!toolSelectorName.MatchString(selector) && !toolSelectorMCP.MatchString(selector)) {
			return fmt.Errorf("%w: invalid selector at index %d", ErrInvalidToolFilter, i)
		}
		if _, duplicate := seen[selector]; duplicate {
			return fmt.Errorf("%w: duplicate selector at index %d", ErrInvalidToolFilter, i)
		}
		seen[selector] = struct{}{}
	}
	return nil
}

// Matches uses only registered identities. A wildcard applies to the canonical
// MCP server segment, while exact selectors also match registered aliases.
func (p ToolCallInstruction) Matches(canonical string, aliases ...string) bool {
	if p.MatchAll {
		return true
	}
	mcpAddress, isMCP := strings.CutPrefix(canonical, "mcp:")
	server, tool, hasTool := strings.Cut(mcpAddress, "/")
	for _, selector := range p.Selectors {
		if prefix, wildcard := strings.CutSuffix(selector, "/*"); wildcard {
			if isMCP && hasTool && prefix == "mcp:"+server && toolSelectorName.MatchString(tool) {
				return true
			}
			continue
		}
		if selector == canonical || slices.Contains(aliases, selector) {
			return true
		}
	}
	return false
}

// ValidateHook checks the pinned version before evaluation or callback authentication.
// A missing hook represents a deleted subscription.
func (p ToolCallPin) ValidateHook(current *ToolCallHook) error {
	if current == nil || current.ID != p.HookID || current.Generation != p.Generation || !current.subscribesToToolCall() {
		return &EvalError{Kind: "policy_unavailable"}
	}
	return nil
}

type ToolCallArgumentSummary struct {
	ArgumentSummary string `json:"argumentSummary"`
	Truncated       bool   `json:"truncated"`
}

// SummarizeToolCallArguments projects the authenticated pending arguments using
// trusted schema fields. A nil allowlist means the schema is unknown or dynamic.
func SummarizeToolCallArguments(
	arguments json.RawMessage, allowedFields map[string]struct{},
) (ToolCallArgumentSummary, error) {
	fields := map[string]json.RawMessage{}
	if len(arguments) > 0 {
		if err := json.Unmarshal(arguments, &fields); err != nil || fields == nil {
			return ToolCallArgumentSummary{}, errors.New("tool.call arguments must be an object")
		}
	}
	if allowedFields == nil {
		return ToolCallArgumentSummary{ArgumentSummary: fmt.Sprintf("%d arguments", len(fields))}, nil
	}
	keys := make([]string, 0, min(len(fields), len(allowedFields)))
	for key := range maps.Keys(allowedFields) {
		if _, present := fields[key]; present {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)

	var summary strings.Builder
	for _, key := range keys {
		key = strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return -1
			}
			return r
		}, key)
		key = strings.Join(strings.Fields(key), " ")
		if key == "" {
			continue
		}
		if summary.Len() > 0 {
			summary.WriteString(", ")
		}
		summary.WriteString(key)
		summary.WriteString("=[REDACTED]")
		if summary.Len() > maxArgumentSummaryBytes {
			text := summary.String()
			end := maxArgumentSummaryBytes
			for !utf8.RuneStart(text[end]) {
				end--
			}
			return ToolCallArgumentSummary{ArgumentSummary: text[:end], Truncated: true}, nil
		}
	}
	return ToolCallArgumentSummary{ArgumentSummary: summary.String()}, nil
}

// ValidateToolCallApproval applies D10 to approval payloads for evaluated calls.
func ValidateToolCallApproval(evaluated bool, payload json.RawMessage) error {
	if !evaluated {
		return nil
	}
	const jsonWhitespace = " \t\n\r"
	payload = bytes.Trim(payload, jsonWhitespace)
	if len(payload) < 2 || payload[0] != '{' || payload[len(payload)-1] != '}' ||
		len(bytes.Trim(payload[1:len(payload)-1], jsonWhitespace)) != 0 {
		return ErrInvalidToolCallApproval
	}
	return nil
}
