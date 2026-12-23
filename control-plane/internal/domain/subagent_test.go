package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestSubagentDefaultLimits(t *testing.T) {
	limits := DefaultSubagentLimits()
	if limits.MaxDepth != 5 || limits.MaxFanout != 8 || limits.MaxCalls != 32 ||
		limits.MaxDuration.String() != "1h0m0s" || limits.MaxTokens != 1_000_000 {
		t.Fatalf("defaults = %+v", limits)
	}
}

func TestParseCallAgentArgumentsValidationAndArtifacts(t *testing.T) {
	args, err := ParseCallAgentArguments(json.RawMessage(`{"agent":"analyst","prompt":"summarize","artifacts":[{"uri":"s3://bucket/key","mediaType":"text/plain","name":"x.txt","size":12,"digest":"sha256:abc","unknown":true},{"uri":"https://example.test/a","size":"bad","mediaType":7}]}`))
	if err != nil || args.Agent != "analyst" || args.Prompt != "summarize" {
		t.Fatalf("valid args = %+v err=%v", args, err)
	}
	if len(args.Artifacts) != 2 || args.Artifacts[0].URI != "s3://bucket/key" ||
		args.Artifacts[0].Name != "x.txt" || args.Artifacts[0].Size == nil || *args.Artifacts[0].Size != 12 ||
		args.Artifacts[1].URI != "https://example.test/a" || args.Artifacts[1].MediaType != "" ||
		args.Artifacts[1].Size != nil {
		t.Fatalf("normalized artifacts = %+v", args.Artifacts)
	}
	prompt := SubagentChildPrompt(args.Prompt, args.ArtifactsJSON)
	if !strings.Contains(prompt, "s3://bucket/key") || !strings.HasPrefix(prompt, "summarize"+SubagentArtifactsPromptPrefix) {
		t.Fatalf("child prompt = %q", prompt)
	}
	if got := SubagentChildPrompt("plain", json.RawMessage(`[]`)); got != "plain" {
		t.Fatalf("empty artifacts changed prompt: %q", got)
	}

	// Alias format is validated by the active-revision resolver (forbidden),
	// so the parser only bounds the string length.
	if parsed, err := ParseCallAgentArguments(json.RawMessage(`{"agent":"Bad_Alias","prompt":"hi"}`)); err != nil || parsed.Agent != "Bad_Alias" {
		t.Fatalf("bad alias format should reach resolver: parsed=%+v err=%v", parsed, err)
	}
	longPrompt := strings.Repeat("x", MaxCallAgentPromptRunes)
	if _, err := ParseCallAgentArguments(json.RawMessage(`{"agent":"analyst","prompt":"` + longPrompt + `"}`)); err != nil {
		t.Fatalf("prompt at max length rejected: %v", err)
	}
	tooLong := strings.Repeat("x", MaxCallAgentPromptRunes+1)
	tooManyArtifacts := `[` + strings.TrimSuffix(strings.Repeat(`{"uri":"s3://b/k"},`, MaxCallAgentArtifacts+1), ",") + `]`
	largeArtifact := `[{"uri":"s3://bucket/` + strings.Repeat("a", MaxArtifactRefBytes) + `"}]`
	for _, raw := range []string{
		``,
		`null`,
		`[]`,
		`{}`,
		`{"agent":"analyst"}`,
		`{"prompt":"hi"}`,
		`{"agent":1,"prompt":"hi"}`,
		`{"agent":"` + strings.Repeat("a", 65) + `","prompt":"hi"}`,
		`{"agent":"analyst","prompt":"hi","extra":true}`,
		`{"agent":"analyst","prompt":"hi"} {}`,
		`{"agent":"analyst","prompt":"` + tooLong + `"}`,
		`{"agent":"analyst","prompt":"hi","artifacts":null}`,
		`{"agent":"analyst","prompt":"hi","artifacts":{}}`,
		`{"agent":"analyst","prompt":"hi","artifacts":[{"name":"missing-uri"}]}`,
		`{"agent":"analyst","prompt":"hi","artifacts":[{"uri":""}]}`,
		`{"agent":"analyst","prompt":"hi","artifacts":` + tooManyArtifacts + `}`,
		`{"agent":"analyst","prompt":"hi","artifacts":` + largeArtifact + `}`,
	} {
		if _, err := ParseCallAgentArguments(json.RawMessage(raw)); !errors.Is(err, ErrInvalidCallAgentArguments) {
			t.Fatalf("raw %q err = %v, want ErrInvalidCallAgentArguments", raw, err)
		}
	}
}
