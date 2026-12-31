package domain

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	maxToolPolicyEntries = 64
	maxToolNameBytes     = 128
)

var toolNameSegment = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

func validateToolPolicy(toolConfig, approvalConfig json.RawMessage) error {
	tools, err := decodeConfigJSONObject("toolConfig", toolConfig, MaxConfigToolBytes)
	if err != nil {
		return err
	}
	allow, err := decodeToolList("toolConfig.allow", tools["allow"], true)
	if err != nil {
		return err
	}
	deny, err := decodeToolList("toolConfig.deny", tools["deny"], true)
	if err != nil {
		return err
	}
	for i, name := range deny {
		if slices.Contains(allow, name) {
			return fmt.Errorf("%w: toolConfig.deny[%d] also appears in toolConfig.allow", ErrInvalidConfig, i)
		}
	}

	approval, err := decodeConfigJSONObject("approvalConfig", approvalConfig, MaxConfigApprovalBytes)
	if err != nil {
		return err
	}
	_, err = decodeToolList("approvalConfig.tools", approval["tools"], false)
	return err
}

func decodeToolList(path string, raw json.RawMessage, allowWildcard bool) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil || entries == nil {
		return nil, fmt.Errorf("%w: %s must be an array", ErrInvalidConfig, path)
	}
	if len(entries) > maxToolPolicyEntries {
		return nil, fmt.Errorf("%w: %s allows at most %d entries", ErrInvalidConfig, path, maxToolPolicyEntries)
	}
	names := make([]string, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for i, entry := range entries {
		var name *string
		if err := json.Unmarshal(entry, &name); err != nil || name == nil {
			return nil, fmt.Errorf("%w: %s[%d] must be a string", ErrInvalidConfig, path, i)
		}
		if len(*name) > maxToolNameBytes {
			return nil, fmt.Errorf("%w: %s[%d] exceeds %d bytes", ErrInvalidConfig, path, i, maxToolNameBytes)
		}
		if !validToolName(*name, allowWildcard) {
			return nil, fmt.Errorf("%w: %s[%d] has an invalid tool name", ErrInvalidConfig, path, i)
		}
		if _, duplicate := seen[*name]; duplicate {
			return nil, fmt.Errorf("%w: %s[%d] duplicates an earlier entry", ErrInvalidConfig, path, i)
		}
		seen[*name] = struct{}{}
		names[i] = *name
	}
	return names, nil
}

func validToolName(name string, allowWildcard bool) bool {
	address, isMCP := strings.CutPrefix(name, "mcp:")
	if !isMCP {
		return toolNameSegment.MatchString(name)
	}
	server, tool, ok := strings.Cut(address, "/")
	return ok && labelPattern.MatchString(server) &&
		(toolNameSegment.MatchString(tool) || (allowWildcard && tool == "*"))
}
