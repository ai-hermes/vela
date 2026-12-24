// Package callback contains the shared request callback validation, signing
// and guarded outbound HTTP client (docs/callbacks.md §2, §5.2, §5.3).
package callback

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/netguard"
)

const (
	EventHeader      = "X-Vela-Event"
	DeliveryHeader   = "X-Vela-Delivery-Id"
	EndpointIDHeader = "X-Vela-Endpoint-Id"
	TimestampHeader  = "X-Vela-Timestamp"
	SignatureHeader  = "X-Vela-Signature"

	EventTest        = "callback.test"
	DefaultTimeoutMS = 10000
	MinTimeoutMS     = 1000
	MaxTimeoutMS     = 30000

	maxResponseBytes = 64 << 10
)

var (
	EventCompleted = "request.completed"
	EventFailed    = "request.failed"
	EventWaiting   = "request.waiting"
)

// DefaultEvents returns the default subscription set (all deliverable request
// events, docs/callbacks.md §4).
func DefaultEvents() []string {
	return []string{EventCompleted, EventFailed, EventWaiting}
}

// ErrBlockedAddress is returned at dial time when a callback endpoint resolves
// to a private, loopback, link-local, unspecified, multicast, or shared
// address and the host is not explicitly allowlisted.
var ErrBlockedAddress = errors.New("blocked callback endpoint address")

// Error is a callback send failure with a safe low-cardinality kind.
type Error struct {
	Kind   string
	Status int
}

func (e *Error) Error() string {
	if e.Status > 0 {
		return fmt.Sprintf("callback send failed: %s (%d)", e.Kind, e.Status)
	}
	return "callback send failed: " + e.Kind
}

func ErrorKind(err error) string {
	var sendErr *Error
	if errors.As(err, &sendErr) {
		return sendErr.Kind
	}
	return "unknown"
}

// Delivery is one signed callback outbound request.
type Delivery struct {
	DeliveryID string
	EndpointID string
	URL        string
	TimeoutMS  int
	Event      string
	Body       []byte
	Secret     []byte
}

// Send posts one signed callback event to an HTTPS endpoint with the shared
// egress guards. Any 2xx response is success; redirects are never followed and
// non-2xx is http_status. The response body is drained up to 64 KiB and
// discarded.
func Send(ctx context.Context, client *http.Client, delivery Delivery) (int, error) {
	if !ValidateURL(delivery.URL) {
		return 0, &Error{Kind: "invalid_url"}
	}
	if len(delivery.Secret) == 0 {
		return 0, &Error{Kind: "secret_unavailable"}
	}
	if client == nil {
		client = NewHTTPClient(nil)
	}
	effective := *client
	effective.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	timeout := time.Duration(delivery.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = DefaultTimeoutMS * time.Millisecond
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, delivery.URL, bytes.NewReader(delivery.Body))
	if err != nil {
		return 0, &Error{Kind: "invalid_url"}
	}
	timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(EventHeader, delivery.Event)
	req.Header.Set(DeliveryHeader, delivery.DeliveryID)
	if delivery.EndpointID != "" {
		req.Header.Set(EndpointIDHeader, delivery.EndpointID)
	}
	req.Header.Set(TimestampHeader, timestamp)
	req.Header.Set(SignatureHeader, Sign(delivery.Secret, timestamp, delivery.Body))
	res, err := effective.Do(req)
	if err != nil {
		switch {
		case errors.Is(err, ErrBlockedAddress):
			return 0, &Error{Kind: "blocked"}
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded):
			return 0, &Error{Kind: "timeout"}
		default:
			return 0, &Error{Kind: "network"}
		}
	}
	defer res.Body.Close()
	_, readErr := io.Copy(io.Discard, io.LimitReader(res.Body, maxResponseBytes))
	if readErr != nil {
		if errors.Is(readErr, context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			return 0, &Error{Kind: "timeout", Status: res.StatusCode}
		}
		return 0, &Error{Kind: "network", Status: res.StatusCode}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return 0, &Error{Kind: "http_status", Status: res.StatusCode}
	}
	return res.StatusCode, nil
}

// Sign computes v1=<hex HMAC-SHA256(secret, timestamp + "." + rawBody)>,
// identical to Policy Hook outbound signing.
func Sign(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature checks an outbound v1 signature in constant time.
func VerifySignature(secret []byte, timestamp string, body []byte, signature string) bool {
	expected := Sign(secret, timestamp, body)
	return hmac.Equal([]byte(expected), []byte(signature))
}

// ValidateURL accepts only https URLs up to 2048 bytes without userinfo,
// fragments, or whitespace.
func ValidateURL(raw string) bool {
	if raw == "" || len(raw) > 2048 || strings.TrimSpace(raw) != raw || !strings.HasPrefix(raw, "https://") {
		return false
	}
	if strings.Contains(raw, "#") || strings.ContainsAny(raw, " \t\r\n") {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil {
		return false
	}
	if parsed.Hostname() == "" || parsed.Fragment != "" {
		return false
	}
	return true
}

// ValidateEventList validates configured callback event subscriptions. It
// rejects empty/unknown lists and deduplicates while preserving input order.
func ValidateEventList(events []string) ([]string, bool) {
	if len(events) == 0 || len(events) > 32 {
		return nil, false
	}
	seen := make(map[string]struct{}, len(events))
	result := make([]string, 0, len(events))
	for _, event := range events {
		switch event {
		case EventCompleted, EventFailed, EventWaiting:
		default:
			return nil, false
		}
		if _, duplicate := seen[event]; duplicate {
			continue
		}
		seen[event] = struct{}{}
		result = append(result, event)
	}
	return result, true
}

// NewHTTPClient builds the guarded outbound callback client: no proxy
// environment variables, no redirects, and dial-time rejection of forbidden
// addresses unless the host/host:port is explicitly allowlisted. Metadata and
// NAT64/6to4-embedded forbidden addresses are always rejected.
func NewHTTPClient(allowlist []string) *http.Client {
	return NewHTTPClientWithTLSConfig(allowlist, nil)
}

// NewHTTPClientWithTLSConfig builds the same guarded outbound callback client
// with a custom TLS configuration. Egress guards, allowlist handling and
// no-proxy behavior are unchanged.
func NewHTTPClientWithTLSConfig(allowlist []string, tlsConfig *tls.Config) *http.Client {
	return &http.Client{
		Transport:     newTransport(allowlist, tlsConfig),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func newTransport(allowlist []string, tlsConfig *tls.Config) *http.Transport {
	allowed := parseHostAllowlist(allowlist)
	return &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, ErrBlockedAddress
			}
			allowPrivate := allowed.allows(host, addr)
			dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
			dialer.Control = func(_, address string, _ syscall.RawConn) error {
				ipHost, _, splitErr := net.SplitHostPort(address)
				if splitErr != nil {
					return ErrBlockedAddress
				}
				ip := net.ParseIP(ipHost)
				if ip == nil || netguard.BlockedIP(ip, allowPrivate) {
					return ErrBlockedAddress
				}
				return nil
			}
			return dialer.DialContext(ctx, network, addr)
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig:       tlsConfig,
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
