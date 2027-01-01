package domain

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestNormalizeAgentConfigToolPolicy(t *testing.T) {
	raw := json.RawMessage(`{
		"toolConfig": {"deny": ["mcp:memory/delete"], "Allow": null,
			"allow": ["read", "mcp:memory/*"], "extension": {"b": 2.0, "a": "<"}},
		"approvalConfig": {"tools": ["mcp:memory/write"], "future": [null, 4]}
	}`)
	want := `{"approvalConfig":{"future":[null,4],"tools":["mcp:memory/write"]},"toolConfig":{"Allow":null,"allow":["read","mcp:memory/*"],"deny":["mcp:memory/delete"],"extension":{"a":"<","b":2}}}`
	normalized, err := NormalizeAgentConfig(raw, uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(want)))
	if string(normalized.Canonical) != want || normalized.Digest != digest {
		t.Fatalf("canonical config = %s, digest = %s", normalized.Canonical, normalized.Digest)
	}

	valid := []string{
		`{}`,
		`{"toolConfig":{},"approvalConfig":{}}`,
		`{"toolConfig":{"allow":[],"deny":[]},"approvalConfig":{"tools":[]}}`,
		`{"toolConfig":{"deny":["mcp:memory/*"]},"approvalConfig":{"tools":["call_agent","mcp:memory/write"]}}`,
		`{"toolConfig":{"allow":["mcp:` + strings.Repeat("s", 63) + `/` + strings.Repeat("t", 60) + `"]}}`,
	}
	for _, config := range valid {
		if _, err := NormalizeAgentConfig(json.RawMessage(config), uuid.Nil); err != nil {
			t.Errorf("NormalizeAgentConfig(%s): %v", config, err)
		}
	}
}

func TestNormalizeAgentConfigRejectsInvalidToolPolicy(t *testing.T) {
	tests := []struct {
		name   string
		config string
		path   string
	}{
		{"null object", `{"toolConfig":null}`, "toolConfig"},
		{"array object", `{"approvalConfig":[]}`, "approvalConfig"},
		{"case-sensitive known fields", `{"toolConfig":{"Allow":[],"allow":null}}`, "toolConfig.allow"},
		{"wrong list type", `{"toolConfig":{"deny":"read"}}`, "toolConfig.deny"},
		{"wrong entry type", `{"approvalConfig":{"tools":[true]}}`, "approvalConfig.tools[0]"},
		{"null entry", `{"approvalConfig":{"tools":[null]}}`, "approvalConfig.tools[0]"},
		{"empty name", `{"toolConfig":{"allow":[""]}}`, "toolConfig.allow[0]"},
		{"invalid tool name", `{"approvalConfig":{"tools":["read file"]}}`, "approvalConfig.tools[0]"},
		{"invalid server name", `{"toolConfig":{"allow":["mcp:-server/read"]}}`, "toolConfig.allow[0]"},
		{"missing MCP tool", `{"toolConfig":{"allow":["mcp:memory/"]}}`, "toolConfig.allow[0]"},
		{"invalid wildcard server", `{"toolConfig":{"deny":["mcp:*/read"]}}`, "toolConfig.deny[0]"},
		{"partial wildcard", `{"toolConfig":{"allow":["mcp:memory/read*"]}}`, "toolConfig.allow[0]"},
		{"approval wildcard", `{"approvalConfig":{"tools":["mcp:memory/*"]}}`, "approvalConfig.tools[0]"},
		{"duplicate approval", `{"approvalConfig":{"tools":["read","\u0072ead"]}}`, "approvalConfig.tools[1]"},
		{"duplicate deny", `{"toolConfig":{"deny":["mcp:memory/*","mcp:memory/*"]}}`, "toolConfig.deny[1]"},
		{"exact conflict", `{"toolConfig":{"allow":["read"],"deny":["write","read"]}}`, "toolConfig.deny[1]"},
		{"wildcard conflict", `{"toolConfig":{"allow":["mcp:memory/*"],"deny":["mcp:memory/*"]}}`, "toolConfig.deny[0]"},
		{"name too long", `{"toolConfig":{"allow":["` + strings.Repeat("a", 129) + `"]}}`, "toolConfig.allow[0]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertInvalidToolPolicy(t, tt.config, tt.path)
		})
	}
}

func TestNormalizeAgentConfigToolPolicyBounds(t *testing.T) {
	names := make([]string, 65)
	for i := range names {
		names[i] = fmt.Sprintf("%q", fmt.Sprintf("tool_%d", i))
	}
	atLimit := `{"approvalConfig":{"tools":[` + strings.Join(names[:64], ",") + `]}}`
	if _, err := NormalizeAgentConfig(json.RawMessage(atLimit), uuid.Nil); err != nil {
		t.Fatal(err)
	}
	assertInvalidToolPolicy(t, `{"approvalConfig":{"tools":[`+strings.Join(names, ",")+`]}}`, "approvalConfig.tools")

	for field, limit := range map[string]int{"toolConfig": 16 << 10, "approvalConfig": 8 << 10} {
		const empty = `{"future":""}`
		atLimit := `{"` + field + `": { "future": "` + strings.Repeat("a", limit-len(empty)) + `" }}`
		if _, err := NormalizeAgentConfig(json.RawMessage(atLimit), uuid.Nil); err != nil {
			t.Fatalf("%s at byte limit: %v", field, err)
		}
		overLimit := `{"` + field + `": {"future":"` + strings.Repeat("a", limit-len(empty)+1) + `"}}`
		assertInvalidToolPolicy(t, overLimit, field)
	}
}

func TestNormalizeAgentConfigToolPolicyPreservesUnknownFields(t *testing.T) {
	raw := json.RawMessage(`{
		"toolConfig": {"Allow": ["read file"], "future": {"allow": null, "deny": 4}},
		"approvalConfig": {"Future": [null, true], "tools": ["mcp:memory/write"]}
	}`)
	want := `{"approvalConfig":{"Future":[null,true],"tools":["mcp:memory/write"]},"toolConfig":{"Allow":["read file"],"future":{"allow":null,"deny":4}}}`
	normalized, err := NormalizeAgentConfig(raw, uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(normalized.Canonical) != want {
		t.Fatalf("canonical config = %s, want %s", normalized.Canonical, want)
	}
	if normalized.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(want))) {
		t.Fatalf("digest = %s", normalized.Digest)
	}

	base, err := NormalizeAgentConfig(json.RawMessage(`{"toolConfig":{"future":{"allow":null,"deny":4}}}`), uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := NormalizeAgentConfig(json.RawMessage(`{"toolConfig":{"future":{"allow":null,"deny":5}}}`), uuid.Nil)
	if err != nil {
		t.Fatal(err)
	}
	if base.Digest == changed.Digest {
		t.Fatalf("unknown field change did not change digest: %s", base.Digest)
	}
}

func assertInvalidToolPolicy(t *testing.T, config, path string) {
	t.Helper()
	_, err := NormalizeAgentConfig(json.RawMessage(config), uuid.Nil)
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), path) {
		t.Fatalf("error = %v, want ErrInvalidConfig at %s", err, path)
	}
}
