package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestNormalizeAgentConfigCanonicalDigestAndValidation(t *testing.T) {
	agentID := uuid.New()
	targetID := uuid.New()
	first := json.RawMessage(`{
		"prompt": "hello",
		"metadata": {"b": 2, "a": {"y": true, "x": 1}},
		"skills": [{"image": "registry.example/skills/demo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],
		"subagents": {"analyst": "` + targetID.String() + `"}
	}`)
	second := json.RawMessage(`{"subagents":{"analyst":"` + targetID.String() + `"},"skills":[{"image":"registry.example/skills/demo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}],"metadata":{"a":{"x":1,"y":true},"b":2},"prompt":"hello"}`)
	one, err := NormalizeAgentConfig(first, agentID)
	if err != nil {
		t.Fatal(err)
	}
	two, err := NormalizeAgentConfig(second, agentID)
	if err != nil {
		t.Fatal(err)
	}
	if one.Digest != two.Digest || string(one.Canonical) != string(two.Canonical) {
		t.Fatalf("canonical digest mismatch: %s vs %s", one.Digest, two.Digest)
	}
	if !strings.HasPrefix(one.Digest, "sha256:") || len(one.Digest) != len("sha256:")+64 {
		t.Fatalf("unexpected digest %q", one.Digest)
	}
	if one.Aliases["analyst"] != targetID {
		t.Fatalf("alias target = %v, want %v", one.Aliases["analyst"], targetID)
	}
	if one.Config.Skills[0].Image == "" {
		t.Fatal("skill reference missing")
	}

	cases := []struct {
		name string
		raw  string
	}{
		{"unknown field", `{"prompt":"x","unknown":1}`},
		{"duplicate key", `{"prompt":"a","prompt":"b"}`},
		{"not object", `[]`},
		{"skill without digest", `{"skills":[{"image":"registry/repo:tag"}]}`},
		{"duplicate derived skill name", `{"skills":[{"image":"registry/a/demo@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},{"image":"registry/b/demo@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}`},
		{"self alias", `{"subagents":{"self":"` + agentID.String() + `"}}`},
		{"invalid alias", `{"subagents":{"Bad_Alias":"` + targetID.String() + `"}}`},
		{"invalid alias target", `{"subagents":{"analyst":"not-a-uuid"}}`},
		{"model params not object", `{"modelParams":[1,2]}`},
	}
	for _, tc := range cases {
		if _, err := NormalizeAgentConfig(json.RawMessage(tc.raw), agentID); !errors.Is(err, ErrInvalidConfig) && !errors.Is(err, ErrInvalidAlias) {
			t.Errorf("%s: err = %v, want invalid config/alias", tc.name, err)
		}
	}
	if _, err := NormalizeAgentConfig(json.RawMessage(`{"prompt":"`+strings.Repeat("a", MaxConfigPromptBytes+1)+`"}`), agentID); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("oversized prompt err = %v", err)
	}
}

func TestParseSkillImage(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	valid := []string{
		"registry/skills/demo@" + digest,
		"127.0.0.1:5000/ns/repo@" + digest,
		"registry.example.com/repo@" + digest,
	}
	for _, image := range valid {
		if _, err := ParseSkillImage(image); err != nil {
			t.Errorf("ParseSkillImage(%q) = %v", image, err)
		}
	}
	invalid := []string{
		"", "registry/repo", "registry/repo:tag", "https://registry/repo@" + digest,
		"registry/repo@sha256:abc", "registry/../repo@" + digest, "registry/Repo@" + digest,
		"registry/repo@" + strings.ToUpper(digest), "registry//repo@" + digest,
	}
	for _, image := range invalid {
		if _, err := ParseSkillImage(image); !errors.Is(err, ErrInvalidSkillReference) {
			t.Errorf("ParseSkillImage(%q) err = %v, want invalid", image, err)
		}
	}
}
