package api

import (
	"strings"
	"testing"
)

func TestParseAggregateID(t *testing.T) {
	valid := []string{"a", "0", "default", "team-a", "a-b-c", "run-2026-01", "a1", "1a2"}
	for _, value := range valid {
		value := value
		got, ok := parseAggregateID(&value)
		if !ok || got != value {
			t.Fatalf("parseAggregateID(%q) = %q, %v; want valid", value, got, ok)
		}
	}
	maxLabel := strings.Repeat("a", 63)
	if got, ok := parseAggregateID(&maxLabel); !ok || got != maxLabel {
		t.Fatalf("63-character DNS-1123 label rejected: %q, %v", got, ok)
	}
	if got, ok := parseAggregateID(nil); !ok || got != "default" {
		t.Fatalf("omitted aggregateId = %q, %v; want default", got, ok)
	}

	invalid := []string{
		"",
		"A",
		"Team-A",
		"-lead",
		"trail-",
		"a.b",
		"a_b",
		"a:b",
		"has space",
		"a/b",
		"中文",
		maxLabel + "z",
	}
	for _, value := range invalid {
		value := value
		if got, ok := parseAggregateID(&value); ok {
			t.Fatalf("parseAggregateID(%q) = %q; want invalid", value, got)
		}
	}
}
