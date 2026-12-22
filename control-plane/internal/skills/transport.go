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

var (
	nat64Prefix = [4]byte{0x00, 0x64, 0xff, 0x9b}
)

// embeddedIPv4 unwraps IPv4-mapped and well-known IPv4-embedded IPv6 forms
// (NAT64 64:ff9b::/96 and 6to4 2002::/16) so their IPv4 address is checked
// against the same forbidden ranges.
func embeddedIPv4(ip net.IP) net.IP {
	if ip == nil {
		return nil
	}
	if ipv4 := ip.To4(); ipv4 != nil {
		return ipv4
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return nil
	}
	if ipv6[0] == nat64Prefix[0] && ipv6[1] == nat64Prefix[1] &&
		ipv6[2] == nat64Prefix[2] && ipv6[3] == nat64Prefix[3] {
		zero := true
		for _, b := range ipv6[4:12] {
			if b != 0 {
				zero = false
				break
			}
		}
		if zero {
			return net.IPv4(ipv6[12], ipv6[13], ipv6[14], ipv6[15]).To4()
		}
	}
	if ipv6[0] == 0x20 && ipv6[1] == 0x02 {
		return net.IPv4(ipv6[2], ipv6[3], ipv6[4], ipv6[5]).To4()
	}
	return nil
}

func isForbiddenIPv4(ipv4 net.IP) bool {
	ipv4 = ipv4.To4()
	if ipv4 == nil {
		return true
	}
	switch {
	case ipv4[0] == 0:
		return true
	case ipv4[0] == 127:
		return true
	case ipv4[0] == 10:
		return true
	case ipv4[0] == 172 && ipv4[1]&0xf0 == 16:
		return true
	case ipv4[0] == 192 && ipv4[1] == 168:
		return true
	case ipv4[0] == 100 && ipv4[1]&0xc0 == 64: // 100.64.0.0/10 CGNAT
		return true
	case ipv4[0] == 169 && ipv4[1] == 254: // link-local / metadata
		return true
	case ipv4[0] == 198 && ipv4[1]&0xfe == 18: // 198.18.0.0/15 benchmarking
		return true
	case ipv4[0]&0xf0 == 224: // 224.0.0.0/4 multicast
		return true
	case ipv4[0]&0xf0 == 240: // 240.0.0.0/4 reserved + broadcast
		return true
	default:
		return false
	}
}

func isForbiddenIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ipv4 := embeddedIPv4(ip); ipv4 != nil {
		return isForbiddenIPv4(ipv4)
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return true
	}
	return ipv6.IsLoopback() || ipv6.IsPrivate() || ipv6.IsLinkLocalUnicast() ||
		ipv6.IsLinkLocalMulticast() || ipv6.IsUnspecified() || ipv6.IsMulticast()
}

// isAlwaysBlockedIP reports addresses that are never valid registry targets,
// even when the registry allowlist explicitly matches the host: unspecified,
// link-local (including cloud metadata), multicast and broadcast addresses.
func isAlwaysBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ipv4 := embeddedIPv4(ip); ipv4 != nil {
		ipv4 = ipv4.To4()
		return ipv4[0] == 0 || (ipv4[0] == 169 && ipv4[1] == 254) ||
			ipv4[0]&0xf0 == 224 || ipv4[0]&0xf0 == 240
	}
	ipv6 := ip.To16()
	if ipv6 == nil {
		return true
	}
	return ipv6.IsLinkLocalUnicast() || ipv6.IsLinkLocalMulticast() ||
		ipv6.IsUnspecified() || ipv6.IsMulticast()
}

func blockedRegistryAddress(ip net.IP, allowPrivate bool) bool {
	if ip == nil {
		return true
	}
	if isAlwaysBlockedIP(ip) {
		return true
	}
	return isForbiddenIP(ip) && !allowPrivate
}

const defaultRegistryRequestTimeout = 5 * time.Minute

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
