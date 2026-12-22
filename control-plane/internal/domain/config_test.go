package domain

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"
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
	normalized := map[string]struct {
		registry   string
		repository string
	}{
		"docker.io/alpine@" + digest:           {"docker.io", "library/alpine"},
		"docker.io/library/alpine@" + digest:   {"docker.io", "library/alpine"},
		"index.docker.io/alpine@" + digest:     {"index.docker.io", "library/alpine"},
		"DOCKER.IO/busybox@" + digest:          {"DOCKER.IO", "library/busybox"},
		"docker.io/org/repo@" + digest:         {"docker.io", "org/repo"},
		"ghcr.io/org/repo@" + digest:           {"ghcr.io", "org/repo"},
		"registry.example/alpine@" + digest:    {"registry.example", "alpine"},
		"registry.example/library/x@" + digest: {"registry.example", "library/x"},
	}
	for image, want := range normalized {
		got, err := ParseSkillImage(image)
		if err != nil {
			t.Errorf("ParseSkillImage(%q) = %v", image, err)
			continue
		}
		if got.Registry != want.registry || got.Repository != want.repository {
			t.Errorf("ParseSkillImage(%q) = {%q,%q}, want {%q,%q}", image, got.Registry, got.Repository, want.registry, want.repository)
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

func TestCanonicalJSONRFC8785Vectors(t *testing.T) {
	sample := []byte(`{
		"numbers": [333333333.33333329, 1E30, 4.50, 2e-3, 0.000000000000000000000000001],
		"string": "\u20ac$\u000f\u000aA'\u0042\u0022\u005c\\\"\/",
		"literals": [null, true, false]
	}`)
	got, err := CanonicalJSON(sample)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"literals":[null,true,false],"numbers":[333333333.3333333,1e+30,4.5,0.002,1e-27],"string":"€$\u000f\nA'B\"\\\\\"/"}`
	if string(got) != want {
		t.Fatalf("RFC 8785 sample mismatch:\n got: %s\nwant: %s", got, want)
	}

	// UTF-16 code-unit key ordering differs from Unicode code point order for
	// astral characters vs U+FB33.
	sorting := []byte(`{"\u20ac":1,"\r":2,"\ufb33":3,"1":4,"\u0080":5,"\ud83d\ude00":6,"\u00f6":7}`)
	got, err = CanonicalJSON(sorting)
	if err != nil {
		t.Fatal(err)
	}
	wantSorting := "{\"\\r\":2,\"1\":4,\"\u0080\":5,\"ö\":7,\"€\":1,\"😀\":6,\"\ufb33\":3}"
	if string(got) != wantSorting {
		t.Fatalf("UTF-16 key sort mismatch:\n got: %s\nwant: %s", got, wantSorting)
	}

	for _, invalid := range []string{
		`{"prompt":"a","prompt":"b"}`,
		`{"a":"\ud800"}`,
		`{"a":"\udc00"}`,
		`{"a":01}`,
		`{"a":1} trailing`,
	} {
		if _, err := CanonicalJSON([]byte(invalid)); err == nil {
			t.Errorf("CanonicalJSON(%s) accepted invalid JSON", invalid)
		}
	}
	if _, err := CanonicalJSON([]byte{0xff, 0xfe}); err == nil {
		t.Fatal("invalid UTF-8 accepted")
	}
}

func TestJCSNumberFormattingRFC8785Vectors(t *testing.T) {
	vectors := []struct {
		bits string
		want string
	}{
		{"0000000000000000", "0"},
		{"8000000000000000", "0"},
		{"0000000000000001", "5e-324"},
		{"8000000000000001", "-5e-324"},
		{"7fefffffffffffff", "1.7976931348623157e+308"},
		{"ffefffffffffffff", "-1.7976931348623157e+308"},
		{"4340000000000000", "9007199254740992"},
		{"c340000000000000", "-9007199254740992"},
		{"4430000000000000", "295147905179352830000"},
		{"44b52d02c7e14af5", "9.999999999999997e+22"},
		{"44b52d02c7e14af6", "1e+23"},
		{"44b52d02c7e14af7", "1.0000000000000001e+23"},
		{"444b1ae4d6e2ef4e", "999999999999999700000"},
		{"444b1ae4d6e2ef4f", "999999999999999900000"},
		{"444b1ae4d6e2ef50", "1e+21"},
		{"444b1ae4d6e2ef51", "1.0000000000000001e+21"},
		{"3eb0c6f7a0b5ed8d", "0.000001"},
		{"3eb0c6f7a0b5ed8c", "9.999999999999997e-7"},
		{"3ff0000000000000", "1"},
		{"bff0000000000000", "-1"},
		{"3fe0000000000000", "0.5"},
	}
	for _, vector := range vectors {
		bits, err := strconv.ParseUint(vector.bits, 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		got, err := formatJCSNumber(math.Float64frombits(bits))
		if err != nil {
			t.Fatalf("formatJCSNumber(%s): %v", vector.bits, err)
		}
		if got != vector.want {
			t.Errorf("formatJCSNumber(%s) = %q, want %q", vector.bits, got, vector.want)
		}
	}
}

func TestConfigValidationReservedRevisionAndAliasLength(t *testing.T) {
	if ValidRevisionID("active") {
		t.Fatal("reserved revisionId \"active\" accepted")
	}
	if ValidRevisionID("Active") == false {
		t.Fatal("non-reserved mixed-case revisionId rejected")
	}
	alias64 := strings.Repeat("a", 64)
	alias65 := strings.Repeat("a", 65)
	if !ValidAliasName(alias64) {
		t.Fatal("64-character alias rejected")
	}
	if ValidAliasName(alias65) {
		t.Fatal("65-character alias accepted")
	}
	agentID := uuid.New()
	targetID := uuid.New()
	if _, err := NormalizeAgentConfig(json.RawMessage(`{"subagents":{"`+alias64+`":"`+targetID.String()+`"}}`), agentID); err != nil {
		t.Fatalf("64-character alias config rejected: %v", err)
	}
	if _, err := NormalizeAgentConfig(json.RawMessage(`{"subagents":{"`+alias65+`":"`+targetID.String()+`"}}`), agentID); !errors.Is(err, ErrInvalidAlias) {
		t.Fatalf("65-character alias error = %v", err)
	}
}
