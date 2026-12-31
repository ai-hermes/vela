package skills

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/netguard"
)

var errBlockedRegistryAddress = errors.New("blocked registry IP address")

type allowlistRule struct {
	scheme string // "" means https only; "http" explicitly allows insecure HTTP
	host   string
	port   string // "" matches any port for the host
}

func parseAllowlistRule(raw string, fromRegistryURL bool) (allowlistRule, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return allowlistRule{}, errors.New("empty registry allowlist entry")
	}
	if strings.Contains(raw, "://") {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Hostname() == "" {
			return allowlistRule{}, errors.New("invalid registry allowlist entry")
		}
		scheme := strings.ToLower(parsed.Scheme)
		if scheme != "https" && scheme != "http" {
			return allowlistRule{}, errors.New("registry allowlist entries must use http or https")
		}
		if parsed.Path != "" && parsed.Path != "/" || parsed.RawQuery != "" || parsed.Fragment != "" {
			return allowlistRule{}, errors.New("registry allowlist entry must be an origin")
		}
		port := parsed.Port()
		if port == "" {
			if fromRegistryURL {
				port = defaultPort(scheme)
			}
		}
		return allowlistRule{scheme: scheme, host: strings.ToLower(parsed.Hostname()), port: port}, nil
	}
	parsed, err := url.Parse("https://" + raw)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Hostname() == "" ||
		(parsed.Path != "" && parsed.Path != "/") || parsed.RawQuery != "" || parsed.Fragment != "" {
		return allowlistRule{}, errors.New("invalid registry allowlist entry")
	}
	return allowlistRule{scheme: "", host: strings.ToLower(parsed.Hostname()), port: parsed.Port()}, nil
}

func defaultPort(scheme string) string {
	if scheme == "http" {
		return "80"
	}
	return "443"
}

func effectivePort(parsed *url.URL) string {
	if port := parsed.Port(); port != "" {
		return port
	}
	return defaultPort(strings.ToLower(parsed.Scheme))
}

func (rule allowlistRule) matches(host, port, scheme string) bool {
	if !strings.EqualFold(rule.host, host) {
		return false
	}
	if rule.port != "" && rule.port != port {
		return false
	}
	if scheme == "http" {
		return rule.scheme == "http"
	}
	return scheme == "https" && (rule.scheme == "" || rule.scheme == "https")
}

func (rule allowlistRule) matchesHostPort(host, port string) bool {
	if !strings.EqualFold(rule.host, host) {
		return false
	}
	return rule.port == "" || rule.port == port
}

func (m *Materializer) effectiveAllowlist() ([]allowlistRule, error) {
	rules := make([]allowlistRule, 0, len(m.RegistryAllowlist)+1)
	for _, raw := range m.RegistryAllowlist {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		rule, err := parseAllowlistRule(raw, false)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	if strings.TrimSpace(m.RegistryURL) != "" {
		// RegistryURL is an explicit test/internal override; its exact origin is
		// auto-allowlisted (and may use HTTP/private addresses only for that
		// origin) so fake registries can run on loopback.
		rule, err := parseAllowlistRule(m.RegistryURL, true)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func (m *Materializer) validateRequestURL(parsed *url.URL, rules []allowlistRule) error {
	if parsed == nil || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil {
		return domain.ErrSkillRegistryForbidden
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return domain.ErrSkillRegistryForbidden
	}
	host := strings.ToLower(parsed.Hostname())
	port := effectivePort(parsed)
	if len(rules) > 0 {
		for _, rule := range rules {
			if rule.matches(host, port, scheme) {
				return nil
			}
		}
		return domain.ErrSkillRegistryForbidden
	}
	if scheme != "https" {
		return domain.ErrSkillRegistryForbidden
	}
	return nil
}

func (m *Materializer) allowPrivateForHostPort(host, port string, rules []allowlistRule) bool {
	for _, rule := range rules {
		if rule.matchesHostPort(host, port) {
			return true
		}
	}
	return false
}

func isForbiddenIP(ip net.IP) bool { return netguard.IsForbiddenIP(ip) }

func isAlwaysBlockedIP(ip net.IP) bool { return netguard.IsAlwaysBlockedIP(ip) }

func blockedRegistryAddress(ip net.IP, allowPrivate bool) bool {
	return netguard.BlockedIP(ip, allowPrivate)
}

const defaultRegistryRequestTimeout = 5 * time.Minute

// RegistryWriteClient shares the skills transport and confines write credentials to one origin.
type RegistryWriteClient struct {
	origin url.URL
	client *http.Client
	auth   string
}

func NewRegistryWriteClient(origin *url.URL, allowlist []string, credential Credential) (*RegistryWriteClient, error) {
	m := Materializer{RegistryAllowlist: allowlist}
	rules, err := m.effectiveAllowlist()
	if err != nil || m.validateRequestURL(origin, rules) != nil {
		return nil, domain.ErrSkillRegistryForbidden
	}
	scope, err := parseCredentialHost(credential.Host)
	if err != nil || !scope.matchesURL(origin) || credential.empty() {
		return nil, errors.New("registry write credential is missing or out of scope")
	}
	return &RegistryWriteClient{origin: *origin, client: m.newHTTPClient(rules), auth: basicOrStaticAuth(&credential)}, nil
}

func (c *RegistryWriteClient) Do(req *http.Request) (*http.Response, error) {
	if req.URL.User != nil || !sameOrigin(&c.origin, req.URL) {
		return nil, domain.ErrSkillRegistryForbidden
	}
	req.Header.Set("Authorization", c.auth)
	response, err := c.client.Do(req)
	if err != nil && !errors.Is(err, errBlockedRegistryAddress) {
		return nil, errors.New("registry write request failed")
	}
	return response, sanitizeNetworkError(err)
}

func (m *Materializer) newHTTPClient(rules []allowlistRule) *http.Client {
	// Dial, TLS and response-header phases keep their short transport
	// timeouts; the overall deadline is a separate, larger bound so slow but
	// bounded blob reads (up to MaxTotalDownloadBytes) do not stall forever.
	timeout := defaultRegistryRequestTimeout
	if m.HTTPClient != nil && m.HTTPClient.Timeout > 0 {
		timeout = m.HTTPClient.Timeout
	}
	if m.HTTPClient != nil && m.HTTPClient.Transport != nil {
		// Explicit test injection (for example an httptest TLS client transport).
		// URL allowlist/redirect checks and auth handling still run above this.
		client := *m.HTTPClient
		client.Timeout = timeout
		client.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		return &client
	}
	dialContext := func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, errBlockedRegistryAddress
		}
		allowPrivate := m.allowPrivateForHostPort(host, port, rules)
		dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		dialer.Control = func(_ string, resolvedAddress string, _ syscall.RawConn) error {
			resolvedHost, _, splitErr := net.SplitHostPort(resolvedAddress)
			if splitErr != nil {
				return errBlockedRegistryAddress
			}
			ip := net.ParseIP(resolvedHost)
			if ip == nil {
				return errBlockedRegistryAddress
			}
			if blockedRegistryAddress(ip, allowPrivate) {
				return errBlockedRegistryAddress
			}
			return nil
		}
		return dialer.DialContext(ctx, network, addr)
	}
	transport := &http.Transport{
		Proxy:                 nil, // never inherit HTTP_PROXY/HTTPS_PROXY etc.
		DialContext:           dialContext,
		ForceAttemptHTTP2:     false,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		IdleConnTimeout:       30 * time.Second,
		DisableCompression:    true,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func sanitizeNetworkError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, errBlockedRegistryAddress) {
		return domain.ErrSkillRegistryForbidden
	}
	return err
}

func canonicalRegistryHostname(host string) string {
	normalized := strings.ToLower(host)
	switch normalized {
	case "docker.io", "index.docker.io":
		return "registry-1.docker.io"
	default:
		return normalized
	}
}

func registryHost(registry string) string {
	host := strings.ToLower(registry)
	if name, port, err := net.SplitHostPort(host); err == nil {
		canonical := canonicalRegistryHostname(name)
		if canonical != name {
			return net.JoinHostPort(canonical, port)
		}
		return host
	}
	return canonicalRegistryHostname(host)
}

func isContextCanceled(ctx context.Context) error {
	return ctx.Err()
}
