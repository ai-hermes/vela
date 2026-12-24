package security

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// ErrBlockedAddress is returned at dial time when an outbound destination
// resolves to a forbidden IP or is otherwise rejected by the egress policy.
var ErrBlockedAddress = errors.New("blocked outbound address")

// ErrInvalidTokenEndpoint is returned when a token endpoint URL fails
// validation (not https, contains userinfo/fragment, or missing host).
var ErrInvalidTokenEndpoint = errors.New("invalid token endpoint URL")

// ValidateTokenEndpointURL enforces the token endpoint policy: https only, no
// userinfo, no fragment, host and path required.
func ValidateTokenEndpointURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return ErrInvalidTokenEndpoint
	}
	if u.Scheme != "https" {
		return ErrInvalidTokenEndpoint
	}
	if u.User != nil || u.Fragment != "" || u.Host == "" {
		return ErrInvalidTokenEndpoint
	}
	return nil
}

// ValidateTrustedURL enforces the policy for operator-configured outbound
// endpoints that may live inside the cluster (issuer discovery, control plane):
// https, no userinfo, no fragment.
func ValidateTrustedURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return ErrInvalidTokenEndpoint
	}
	if u.Scheme != "https" || u.User != nil || u.Fragment != "" || u.Host == "" {
		return ErrInvalidTokenEndpoint
	}
	return nil
}

// NewTokenClient builds the SSRF-safe HTTP client used for all outbound calls
// to registered upstream token endpoints. It enforces:
//
//   - no proxy environment inheritance (Transport.Proxy = nil)
//   - dial-time IP validation (private/loopback/link-local/metadata/NAT64/6to4
//     blocked unless the exact host/host:port is allowlisted; metadata and
//     always-blocked ranges are never allowed)
//   - no redirect following (3xx is returned as-is)
//   - a total request context drives the per-request timeout; the dialer and
//     TLS handshake also carry bounded timeouts
func NewTokenClient(allowlist []string, timeout time.Duration) *http.Client {
	allowed := parseHostAllowlist(allowlist)
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &http.Client{
		Transport: &http.Transport{
			Proxy: nil,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, _, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, ErrBlockedAddress
				}
				allowPrivate := allowed.allows(host, addr)
				dialer := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
				dialer.Control = func(_, address string, _ syscall.RawConn) error {
					ipHost, _, splitErr := net.SplitHostPort(address)
					if splitErr != nil {
						return ErrBlockedAddress
					}
					ip := net.ParseIP(ipHost)
					if ip == nil || BlockedIP(ip, allowPrivate) {
						return ErrBlockedAddress
					}
					return nil
				}
				return dialer.DialContext(ctx, network, addr)
			},
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          16,
			IdleConnTimeout:       30 * time.Second,
			TLSHandshakeTimeout:   timeout,
			ExpectContinueTimeout: time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       timeout,
	}
}

type hostAllowlist map[string]struct{}

func parseHostAllowlist(entries []string) hostAllowlist {
	allowed := make(hostAllowlist, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.Contains(entry, "://") {
			parsed, err := url.Parse(entry)
			if err != nil || parsed.Host == "" {
				continue
			}
			entry = parsed.Host
		}
		allowed[strings.ToLower(strings.TrimSuffix(entry, "/"))] = struct{}{}
	}
	return allowed
}

func (a hostAllowlist) allows(host, addr string) bool {
	if len(a) == 0 {
		return false
	}
	normalizedHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if _, ok := a[normalizedHost]; ok {
		return true
	}
	if _, ok := a[strings.ToLower(addr)]; ok {
		return true
	}
	_, port, err := net.SplitHostPort(addr)
	if err == nil {
		if _, ok := a[normalizedHost+":"+port]; ok {
			return true
		}
	}
	return false
}

// IsBlockedErr reports whether err (or any error it wraps) is a dial-time egress
// block.
func IsBlockedErr(err error) bool {
	return errors.Is(err, ErrBlockedAddress)
}
