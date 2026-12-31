package domain

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestMCPServersCanonicalDigest(t *testing.T) {
	const want = `{"mcpServers":{"a":{"auth":{"audience":"provider:memory"},"maxRetries":0,"transport":"http","url":"https://a.test:443/"},"b":{"auth":{"credentialRef":"ref-1"},"timeoutMs":60000,"transport":"http","url":"https://b.test/mcp/v1"}}}`
	const reordered = `{"mcpServers":{"b":{"url":"https://b.test/mcp/v1","transport":"http","timeoutMs":60000,"auth":{"credentialRef":"ref-1"}},"a":{"url":"https://a.test:443/","transport":"http","maxRetries":0,"auth":{"audience":"provider:memory"}}}}`
	digests := make(map[string]bool)
	for _, canonical := range []string{`{}`, `{"mcpServers":{}}`, want, strings.Replace(want, `,"timeoutMs":60000`, "", 1)} {
		input := canonical
		if canonical == want {
			input = reordered
		}
		normalized, err := NormalizeAgentConfig(json.RawMessage(input), uuid.Nil)
		expected := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(canonical)))
		if err != nil || string(normalized.Canonical) != canonical || normalized.Digest != expected || digests[expected] {
			t.Fatalf("unexpected canonical config or digest: %s %s (%v)", normalized.Canonical, normalized.Digest, err)
		}
		digests[expected] = true
		config, err := DecodeAgentConfig(normalized.Canonical)
		if err != nil || string(config.MCPServers) != string(normalized.Config.MCPServers) ||
			(len(config.MCPServers) == 0) != (canonical == `{}`) {
			t.Fatalf("unexpected MCP snapshot readback: %s (%v)", config.MCPServers, err)
		}
	}
}

func TestMCPServersRejectInvalidConfig(t *testing.T) {
	const endpoint = `{"transport":"http","url":"https://a.test/mcp"}`
	for _, raw := range []string{
		`{"MCPServers":{}}`, `{"mcpServers":null}`, `{"mcpServers":[]}`, `{"mcpServers":{},"mcpServers":{}}`,
		`{"mcpServers":{"a":null}}`, `{"mcpServers":{"A":` + endpoint + `}}`,
		`{"mcpServers":{"a":` + endpoint + `,"\u0061":` + endpoint + `}}`,
		`{"mcpServers":{"sk-abcdefghijklmnop":` + endpoint + `}}`,
		`{"mcpServers":{"a":{"url":"https://a.test/mcp"}}}`,
		`{"mcpServers":{"a":` + strings.Replace(endpoint, `"http"`, `"sse"`, 1) + `}}`,
		`{"mcpServers":{"a":` + strings.Replace(endpoint, `"http"`, `[]`, 1) + `}}`,
	} {
		if _, err := NormalizeAgentConfig(json.RawMessage(raw), uuid.Nil); err != ErrInvalidMCPServers {
			t.Errorf("expected fixed MCP error for %s, got %v", raw, err)
		}
	}
	for _, field := range []string{
		`"timeoutMs":1.0`, `"timeoutMs":5e3`, `"timeoutMs":60001`, `"timeoutMs":0`,
		`"maxRetries":-0`, `"maxRetries":2`, `"maxRetries":1.00000000000000001`, `"maxRetries":1e500`,
		`"auth":null`, `"auth":{}`, `"auth":{"credentialRef":null}`, `"auth":{"credentialRef":"ok","audience":"provider:x"}`,
		`"auth":{"credentialRef":"gHp_ABCDEFGHIJKLMNOP"}`, `"auth":{"credentialRef":"eyJheader.payload.signature"}`,
		`"auth":{"audience":"provider:sk-abcdefghijklmnop"}`, `"auth":{"Audience":"provider:a"}`,
		`"transport":"http"`, `"Url":"https://a.test/mcp"`, `"headers":{}`, `"accessToken":"synthetic"`,
	} {
		raw := `{"mcpServers":{"a":` + strings.TrimSuffix(endpoint, "}") + `,` + field + `}}}`
		if _, err := NormalizeAgentConfig(json.RawMessage(raw), uuid.Nil); err != ErrInvalidMCPServers {
			t.Errorf("expected fixed MCP error for %s, got %v", field, err)
		}
	}
	entries := make([]string, 0, MaxMCPServers+1)
	for i := range MaxMCPServers + 1 {
		entries = append(entries, fmt.Sprintf(`"s%d":%s`, i, endpoint))
		raw := json.RawMessage(`{"mcpServers":{` + strings.Join(entries, ",") + `}}`)
		if _, err := NormalizeAgentConfig(raw, uuid.Nil); (i < MaxMCPServers && err != nil) ||
			(i == MaxMCPServers && err != ErrInvalidMCPServers) {
			t.Fatalf("server count %d: %v", i+1, err)
		}
	}
}

func TestMCPURL(t *testing.T) {
	for _, url := range []string{
		"http://a.test/", "HTTPS://a.test/", "https://a.test", "https://a.test/?", "https://a.test/#",
		"https://@a.test/", "https://a.test./", "https://127.0.0.1/", "https://[::1]/", "https://localhost/",
		"https://a.test:0001/", "https://a.test:+1/", "https://a.test:0/", "https://a.test:65536/",
		"https://A.test/", "https://a.test/.", "https://a.test/..", "https://a.test//mcp", "https://a.test/mcp/",
		"https://a.test/%2e", "https://a.test/路径", "https://a.test/x\\y", "https://a.test/ Bearer abc",
		"https://a.test/xoxb-abcdefghijklmnop", "https://sk-abcdefghijklmnop.test/",
	} {
		if validMCPURL(url) {
			t.Errorf("accepted invalid URL %q", url)
		}
	}
}
