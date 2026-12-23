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
	if strings.Contains(args.Prompt, "[vela:artifacts]") {
		t.Fatalf("prompt was mutated with artifact markers: %q", args.Prompt)
	}
	if !strings.Contains(string(args.ArtifactsJSON), "s3://bucket/key") {
		t.Fatalf("artifacts JSON = %s", args.ArtifactsJSON)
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

func TestValidateResultArtifactsBoundsAndShape(t *testing.T) {
	valid := `[{"uri":"s3://bucket/report.pdf","mediaType":"application/pdf","name":"report.pdf","size":12,"digest":"sha256:abc"}]`
	normalized, err := ValidateResultArtifacts(json.RawMessage(valid))
	if err != nil || !strings.Contains(string(normalized), "s3://bucket/report.pdf") {
		t.Fatalf("valid artifacts = %s err=%v", normalized, err)
	}
	if got, err := ValidateResultArtifacts(nil); err != nil || got != nil {
		t.Fatalf("empty artifacts = %s err=%v", got, err)
	}
	if got, err := ValidateResultArtifacts(json.RawMessage(`null`)); err != nil || got != nil {
		t.Fatalf("null artifacts = %s err=%v", got, err)
	}
	tooMany := `[` + strings.TrimSuffix(strings.Repeat(`{"uri":"s3://b/k"},`, MaxCallAgentArtifacts+1), ",") + `]`
	large := `[{"uri":"s3://bucket/` + strings.Repeat("a", MaxArtifactRefBytes) + `"}]`
	for _, raw := range []string{
		`{}`,
		`[{"name":"missing-uri"}]`,
		`[{"uri":""}]`,
		`[{"uri":"s3://b/k","unknown":true}]`,
		`[{"uri":"s3://b/k","size":-1}]`,
		tooMany,
		large,
	} {
		if _, err := ValidateResultArtifacts(json.RawMessage(raw)); err == nil {
			t.Fatalf("raw %q accepted, want validation error", raw)
		}
	}
}
func TestSanitizeResultArtifactsDropsInvalidEntries(t *testing.T) {
	tooMany := `[` + strings.TrimSuffix(strings.Repeat(`{"uri":"s3://b/k"},`, MaxCallAgentArtifacts+1), ",") + `]`
	large := `[{"uri":"s3://bucket/` + strings.Repeat("a", MaxArtifactRefBytes) + `"}]`
	if got := SanitizeResultArtifacts(json.RawMessage(tooMany)); got == nil {
		t.Fatal("too-many list should keep valid subset")
	}
	var refs []ArtifactRef
	if err := json.Unmarshal(SanitizeResultArtifacts(json.RawMessage(tooMany)), &refs); err != nil ||
		len(refs) != MaxCallAgentArtifacts {
		t.Fatalf("too-many sanitized len=%d err=%v", len(refs), err)
	}
	for _, raw := range []string{large, `[{"uri":""}]`, `[{"uri":"s3://b/k","unknown":true}]`, `{}`, `null`, ``} {
		if got := SanitizeResultArtifacts(json.RawMessage(raw)); len(got) != 0 {
			t.Fatalf("raw %q sanitized to %s, want empty", raw, got)
		}
	}
	mixed := `[{"uri":"s3://bucket/ok","name":"ok"},{"uri":""},` + large[1:len(large)-1] + `]`
	got := SanitizeResultArtifacts(json.RawMessage(mixed))
	if err := json.Unmarshal(got, &refs); err != nil || len(refs) != 1 || refs[0].URI != "s3://bucket/ok" {
		t.Fatalf("mixed sanitized = %s err=%v", got, err)
	}
}

func TestTokenUsageIgnoresNegativeValues(t *testing.T) {
	raw := json.RawMessage(`{"usage":[{"model":"m","inputTokens":10,"outputTokens":5},{"model":"n","inputTokens":-100,"outputTokens":0}]}`)
	if got := TokenUsage(raw); got != 15 {
		t.Fatalf("TokenUsage = %d, want 15", got)
	}
	if got := TokenUsage(json.RawMessage(`{}`)); got != 0 {
		t.Fatalf("empty TokenUsage = %d, want 0", got)
	}
}
