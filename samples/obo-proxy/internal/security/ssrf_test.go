package security

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestValidateTokenEndpointURL(t *testing.T) {
	valid := []string{"https://idp.example.com/token", "https://idp.example.com:8443/oauth/token"}
	for _, raw := range valid {
		if err := ValidateTokenEndpointURL(raw); err != nil {
			t.Errorf("ValidateTokenEndpointURL(%q) = %v, want nil", raw, err)
		}
	}
	invalid := []string{
		"http://idp.example.com/token",
		"https://user:pass@idp.example.com/token",
		"https://idp.example.com/token#frag",
		"",
		"idp.example.com/token",
		"ftp://idp.example.com/token",
	}
	for _, raw := range invalid {
		if err := ValidateTokenEndpointURL(raw); err == nil {
			t.Errorf("ValidateTokenEndpointURL(%q) = nil, want error", raw)
		}
	}
}

// TestNewTokenClientBlocksForbiddenIPs dials loopback/metadata/link-local
// addresses without an allowlist and asserts the egress guard rejects them.
func TestNewTokenClientBlocksForbiddenIPs(t *testing.T) {
	blocked := []string{
		"http://127.0.0.1:8080/",
		"http://localhost:8080/",
		"http://169.254.169.254/",
		"http://10.0.0.1/",
		"http://192.168.1.1/",
		"http://[::1]:8080/",
	}
	client := NewTokenClient(nil, 2*time.Second)
	for _, raw := range blocked {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, raw, nil)
		resp, err := client.Do(req)
		_ = resp
		if err == nil {
			t.Errorf("client.Do(%q) succeeded, want dial-time block", raw)
		}
	}
}

// TestNewTokenClientNoProxyEnv ensures the transport ignores proxy environment.
func TestNewTokenClientNoProxyEnv(t *testing.T) {
	orig, had := os.LookupEnv("HTTP_PROXY")
	os.Setenv("HTTP_PROXY", "http://127.0.0.1:9999")
	defer func() {
		if had {
			os.Setenv("HTTP_PROXY", orig)
		} else {
			os.Unsetenv("HTTP_PROXY")
		}
	}()

	client := NewTokenClient(nil, time.Second)
	tr, ok := client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type %T", client.Transport)
	}
	if tr.Proxy != nil {
		t.Fatalf("Proxy must be nil (must not inherit proxy env)")
	}
}

// TestNewTokenClientNoRedirects verifies the client does not follow redirects.
func TestNewTokenClientNoRedirects(t *testing.T) {
	var redirected bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected = true
	}))
	defer target.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer server.Close()

	// Allowlist the test server's loopback host:port so the first hop is
	// permitted; the redirect target is a different port and is not allowlisted,
	// so it must not be reached.
	client := NewTokenClient([]string{"127.0.0.1:" + portOf(t, server.URL)}, 2*time.Second)
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("client.Get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want %d (redirect must not be followed)", resp.StatusCode, http.StatusFound)
	}
	if redirected {
		t.Fatalf("redirect target was reached; client followed a redirect")
	}
}

// TestNewTokenClientAllowsListedHost permits a loopback target when its exact
// host:port is allowlisted.
func TestNewTokenClientAllowsListedHost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer server.Close()

	client := NewTokenClient([]string{"127.0.0.1:" + portOf(t, server.URL)}, 2*time.Second)
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("client.Get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

func portOf(t *testing.T, raw string) string {
	t.Helper()
	i := strings.LastIndex(raw, ":")
	if i < 0 {
		t.Fatalf("no port in %q", raw)
	}
	return raw[i+1:]
}
