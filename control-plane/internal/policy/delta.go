package policy

import (
	"strings"
	"unicode/utf8"
)

const (
	maxDeltaNameRunes    = 200
	maxDeltaSummaryRunes = 512
)

// PermissionDelta describes the tenant input action being evaluated. The
// control plane computes it and sends it in the hook request body so the hook
// can decide with full action context; it never contains raw arguments or
// payload. Hook responses cannot widen or override permissions.
type PermissionDelta struct {
	// Kind is the input action kind: approve, reject, or message.
	Kind string `json:"kind"`
	// Target is the runtime pending id for targeted inputs (omitted for a
	// no-target message).
	Target string `json:"target,omitempty"`
	// Pending describes the target submission_input wait (omitted when the
	// action has no target).
	Pending *PermissionDeltaPending `json:"pending,omitempty"`
	// Overrides is true when an approve payload carries replacement arguments.
	Overrides bool `json:"overrides"`
}

// PermissionDeltaPending is the safe metadata about the target pending input.
// It never includes arguments/payload.
type PermissionDeltaPending struct {
	Kind    string `json:"kind"`
	Name    string `json:"name,omitempty"`
	Summary string `json:"summary,omitempty"`
}

// PendingTargetInfo is the safe subset of a target wait used to build the
// permission delta.
type PendingTargetInfo struct {
	Kind    string
	Name    string
	Summary string
}

// BuildPermissionDelta constructs the request-body permission delta for one
// input action. All values are safe metadata; arguments are represented only
// by the boolean Overrides flag.
func BuildPermissionDelta(kind, target string, hasTarget, overrides bool, pending *PendingTargetInfo) PermissionDelta {
	delta := PermissionDelta{Kind: kind, Overrides: overrides}
	if hasTarget {
		delta.Target = target
		if pending != nil {
			targetInfo := &PermissionDeltaPending{
				Kind: strings.TrimSpace(pending.Kind),
			}
			targetInfo.Name = sanitizeBounded(pending.Name, maxDeltaNameRunes)
			targetInfo.Summary = sanitizeBounded(pending.Summary, maxDeltaSummaryRunes)
			delta.Pending = targetInfo
		}
	} else {
		delta.Target = ""
	}
	return delta
}

func sanitizeBounded(value string, limit int) string {
	value = strings.Join(strings.Fields(value), " ")
	if utf8.RuneCountInString(value) <= limit {
		return value
	}
	return string([]rune(value)[:limit])
}

// SanitizeReason bounds a policy reason for JSON/audit fields without logging
// any request payload.
func SanitizeReason(value string) string {
	return sanitizeBounded(value, 512)
}
