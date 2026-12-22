package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSubagentLimitsDefaultsOverridesAndValidation(t *testing.T) {
	for _, name := range []string{
		"CONTROL_SUBAGENT_MAX_DEPTH", "CONTROL_SUBAGENT_MAX_FANOUT",
		"CONTROL_SUBAGENT_MAX_CALLS", "CONTROL_SUBAGENT_MAX_DURATION",
	} {
		t.Setenv(name, "")
	}
	limits, err := SubagentLimitsFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if limits.MaxDepth != 5 || limits.MaxFanout != 8 || limits.MaxCalls != 32 ||
		limits.MaxDuration != time.Hour {
		t.Fatalf("defaults = %+v", limits)
	}
	t.Setenv("CONTROL_SUBAGENT_MAX_DEPTH", "3")
	t.Setenv("CONTROL_SUBAGENT_MAX_FANOUT", "4")
	t.Setenv("CONTROL_SUBAGENT_MAX_CALLS", "9")
	t.Setenv("CONTROL_SUBAGENT_MAX_DURATION", "2m")
	limits, err = SubagentLimitsFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if limits.MaxDepth != 3 || limits.MaxFanout != 4 || limits.MaxCalls != 9 ||
		limits.MaxDuration != 2*time.Minute {
		t.Fatalf("overrides = %+v", limits)
	}
	for _, item := range []struct {
		name  string
		value string
	}{
		{"CONTROL_SUBAGENT_MAX_DEPTH", "0"},
		{"CONTROL_SUBAGENT_MAX_DEPTH", "abc"},
		{"CONTROL_SUBAGENT_MAX_FANOUT", "-1"},
		{"CONTROL_SUBAGENT_MAX_CALLS", "1.5"},
		{"CONTROL_SUBAGENT_MAX_DURATION", "0s"},
		{"CONTROL_SUBAGENT_MAX_DURATION", "soon"},
	} {
		t.Run(item.name+"="+item.value, func(t *testing.T) {
			t.Setenv(item.name, item.value)
			if _, err := SubagentLimitsFromEnv(); err == nil {
				t.Fatalf("invalid %s=%q accepted", item.name, item.value)
			}
		})
	}
}

func TestParseCallAgentArgumentsValidation(t *testing.T) {
	args, err := ParseCallAgentArguments(json.RawMessage(`{"agent":"analyst","prompt":"summarize","artifacts":[{"uri":"s3://bucket/key"}]}`))
	if err != nil || args.Agent != "analyst" || args.Prompt != "summarize" {
		t.Fatalf("valid args = %+v err=%v", args, err)
	}
	longPrompt := strings.Repeat("x", MaxCallAgentPromptRunes)
	if _, err := ParseCallAgentArguments(json.RawMessage(`{"agent":"analyst","prompt":"` + longPrompt + `"}`)); err != nil {
		t.Fatalf("prompt at max length rejected: %v", err)
	}
	tooLong := strings.Repeat("x", MaxCallAgentPromptRunes+1)
	for _, raw := range []string{
		``,
		`null`,
		`[]`,
		`{}`,
		`{"agent":"analyst"}`,
		`{"prompt":"hi"}`,
		`{"agent":1,"prompt":"hi"}`,
		`{"agent":"Bad_Alias","prompt":"hi"}`,
		`{"agent":"` + strings.Repeat("a", 65) + `","prompt":"hi"}`,
		`{"agent":"analyst","prompt":"hi","extra":true}`,
		`{"agent":"analyst","prompt":"hi"} {}`,
		`{"agent":"analyst","prompt":"` + tooLong + `"}`,
	} {
		if _, err := ParseCallAgentArguments(json.RawMessage(raw)); !errors.Is(err, ErrInvalidCallAgentArguments) {
			t.Fatalf("raw %q err = %v, want ErrInvalidCallAgentArguments", raw, err)
		}
	}
}
