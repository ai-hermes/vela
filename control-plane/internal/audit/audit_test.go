package audit

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestLogEmitsStructuredAuditFields(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	Log(logger, "tenant.create", ResultSuccess, "tenant_id", "acme", "actor_name", "agent-a")
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid JSON log: %v (%s)", err, buf.String())
	}
	if entry["audit"] != true || entry["audit_event"] != "tenant.create" || entry["audit_result"] != "success" {
		t.Fatalf("unexpected envelope: %#v", entry)
	}
	if entry["tenant_id"] != "acme" || entry["actor_name"] != "agent-a" {
		t.Fatalf("attrs were not passed through: %#v", entry)
	}
	if strings.Contains(buf.String(), "secret") {
		t.Fatal("unexpected sensitive content")
	}
}

func TestLogDoesNotAllowReservedFieldOverride(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	Log(logger, "api_key.revoke", ResultFailure,
		"audit", false, "audit_event", "spoofed", "audit_result", "success", "key_id", "k1")
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["audit"] != true || entry["audit_event"] != "api_key.revoke" || entry["audit_result"] != "failure" {
		t.Fatalf("reserved audit fields were overridden: %#v", entry)
	}
	if entry["key_id"] != "k1" {
		t.Fatalf("non-reserved attr lost: %#v", entry)
	}
}

func TestLogHandlesNilLoggerAndFailureLevel(t *testing.T) {
	// Must not panic when callers have no configured logger.
	Log(nil, "auth.denied", ResultDenied, "status", 401)
}

func TestErrorSummaryIsBoundedAndSingleLine(t *testing.T) {
	if got := Error(nil); got != "" {
		t.Fatalf("nil error summary = %q", got)
	}
	long := errors.New(strings.Repeat("x", 900) + "\nsecond line")
	summary := Error(long)
	if strings.Contains(summary, "\n") {
		t.Fatalf("summary contains newline: %q", summary)
	}
	if len([]rune(summary)) > 512 {
		t.Fatalf("summary length = %d", len([]rune(summary)))
	}
}
