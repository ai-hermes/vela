// Package audit emits structured security and operations audit events through
// the existing slog logger. It never logs credentials, tokens, prompts, or
// certificate material; callers pass only safe identifiers and summaries.
package audit

import (
	"log/slog"
	"strings"
)

const (
	// ResultSuccess marks a completed state change.
	ResultSuccess = "success"
	// ResultFailure marks an attempted state change that failed.
	ResultFailure = "failure"
	// ResultDenied marks a request rejected by authorization or policy.
	ResultDenied = "denied"
)

// Log writes one audit event. Fixed fields are audit=true, audit_event, and
// audit_result; remaining attrs are passed through as structured fields.
// A nil logger falls back to slog.Default().
func Log(logger *slog.Logger, event, result string, attrs ...any) {
	if logger == nil {
		logger = slog.Default()
	}
	args := make([]any, 0, 6+len(attrs))
	args = append(args, "audit", true, "audit_event", event, "audit_result", result)
	args = append(args, filterReserved(attrs)...)
	if result == ResultFailure || result == ResultDenied {
		logger.Warn("audit", args...)
		return
	}
	logger.Info("audit", args...)
}

// filterReserved prevents callers from accidentally overwriting the fixed
// audit envelope fields with arbitrary attrs.
func filterReserved(attrs []any) []any {
	if len(attrs) == 0 {
		return nil
	}
	filtered := make([]any, 0, len(attrs))
	for i := 0; i+1 < len(attrs); i += 2 {
		key, ok := attrs[i].(string)
		if ok && (key == "audit" || key == "audit_event" || key == "audit_result") {
			continue
		}
		filtered = append(filtered, attrs[i], attrs[i+1])
	}
	return filtered
}

// Error returns a bounded single-line error summary safe for audit fields.
func Error(err error) string {
	if err == nil {
		return ""
	}
	text := strings.Join(strings.Fields(err.Error()), " ")
	runes := []rune(text)
	const maxRunes = 512
	if len(runes) > maxRunes {
		text = string(runes[:maxRunes])
	}
	return text
}
