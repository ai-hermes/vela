package policy

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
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
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

const (
	// Outbound hook requests: v1=<hex HMAC-SHA256(secret, timestamp + "." + body)>.
	SignatureHeader = "X-Vela-Signature"
	TimestampHeader = "X-Vela-Timestamp"
	EventHeader     = "X-Vela-Event"
	DeliveryHeader  = "X-Vela-Delivery-Id"
	HookIDHeader    = "X-Vela-Hook-Id"

	// Pending-decision callback requests:
	// v1=<hex HMAC-SHA256(secret, timestamp + "." + decisionId + "." + rawBody)>.
	CallbackSignatureHeader = "X-Vela-Policy-Signature"
	CallbackTimestampHeader = "X-Vela-Policy-Timestamp"

	// CallbackReplayWindow is the maximum accepted clock skew/replay window for
	// signed policy callbacks.
	CallbackReplayWindow = 5 * time.Minute

	maxHookResponseBytes = 64 << 10
	maxReasonRunes       = 1024
)

// ErrBlockedAddress is returned at dial time when a policy webhook resolves to
// a private, loopback, link-local, unspecified, multicast, or shared address
// and the host is not explicitly allowlisted.
var ErrBlockedAddress = errors.New("blocked policy webhook address")

// InputEvent is the safe metadata sent to a policy hook. It never contains the
// tenant input payload/arguments or hook secrets. PermissionDelta is computed
// by the control plane for this input action.
type InputEvent struct {
	Event           string          `json:"event"`
	ActionID        string          `json:"id"`
	TenantID        string          `json:"tenantId"`
	AgentID         string          `json:"agentId"`
	RequestID       string          `json:"requestId"`
	SubmissionID    *int64          `json:"submissionId,omitempty"`
	Actor           string          `json:"actor,omitempty"`
	HookID          string          `json:"hookId"`
	Kind            string          `json:"kind"`
	Target          string          `json:"target,omitempty"`
	IdempotencyKey  string          `json:"idempotencyKey"`
	RequestHash     string          `json:"requestHash"`
	Source          string          `json:"source"`
	ResolvedBy      string          `json:"resolvedBy,omitempty"`
	Timestamp       string          `json:"timestamp"`
	PermissionDelta PermissionDelta `json:"permissionDelta"`
}

// HookResponse is a validated policy hook response. Responses may only carry a
// decision and optional reason; any permission-widening field is rejected.
type HookResponse struct {
	Decision   string
	Reason     string
	StatusCode int
}

// EvalError describes a policy hook transport/protocol failure with a safe
// low-cardinality kind for audit and metrics.
type EvalError struct {
	Kind   string
	Status int
}

func (e *EvalError) Error() string {
	if e.Status > 0 {
		return fmt.Sprintf("policy hook evaluation failed: %s (%d)", e.Kind, e.Status)
	}
	return "policy hook evaluation failed: " + e.Kind
}

func EvalErrorKind(err error) string {
	var evalErr *EvalError
	if errors.As(err, &evalErr) {
		return evalErr.Kind
	}
	return "unknown"
}

// Sign computes the outbound v1 HMAC signature for timestamp + "." + body.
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

// SignCallback computes the pending-decision callback signature over
// timestamp + "." + decisionID + "." + rawBody.
func SignCallback(secret []byte, timestamp, decisionID string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(timestamp))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write([]byte(decisionID))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return "v1=" + hex.EncodeToString(mac.Sum(nil))
}

// VerifyCallbackSignature checks a callback signature in constant time.
func VerifyCallbackSignature(secret []byte, timestamp, decisionID string, body []byte, signature string) bool {
	expected := SignCallback(secret, timestamp, decisionID, body)
	return hmac.Equal([]byte(expected), []byte(signature))
}

// VerifyCallbackTimestamp parses a Unix-second timestamp header and enforces
// the replay window around now.
func VerifyCallbackTimestamp(timestamp string, now time.Time) bool {
	if timestamp == "" || len(timestamp) > 20 {
		return false
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return false
	}
	delta := now.UTC().Sub(time.Unix(seconds, 0).UTC())
	if delta < 0 {
		delta = -delta
	}
	return delta <= CallbackReplayWindow
}

// Evaluate calls one policy hook webhook with the safe request.input event
// (or policy.test for admin connectivity tests) and strictly validates the
// response JSON. Transport, timeout, non-2xx, malformed JSON, unknown fields
// and unknown decisions return *EvalError. Only https URLs are accepted.
func Evaluate(ctx context.Context, client *http.Client, hook domain.PolicyHook, secret []byte, event InputEvent) (HookResponse, error) {
	if !ValidateHookURL(hook.URL) {
		return HookResponse{}, &EvalError{Kind: "invalid_url"}
	}
	if len(secret) == 0 {
		return HookResponse{}, &EvalError{Kind: "secret_unavailable"}
	}
	if client == nil {
		client = NewHTTPClient(nil)
	}
	effective := *client
	effective.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	body, err := json.Marshal(event)
	if err != nil {
		return HookResponse{}, &EvalError{Kind: "invalid_request"}
	}
	timeout := time.Duration(hook.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, hook.URL, bytes.NewReader(body))
	if err != nil {
		return HookResponse{}, &EvalError{Kind: "invalid_url"}
	}
	timestamp := strconv.FormatInt(time.Now().UTC().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(EventHeader, event.Event)
	req.Header.Set(DeliveryHeader, event.ActionID)
	req.Header.Set(HookIDHeader, hook.ID.String())
	req.Header.Set(TimestampHeader, timestamp)
	req.Header.Set(SignatureHeader, Sign(secret, timestamp, body))
	res, err := effective.Do(req)
	if err != nil {
		switch {
		case errors.Is(err, ErrBlockedAddress):
			return HookResponse{}, &EvalError{Kind: "blocked"}
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded):
			return HookResponse{}, &EvalError{Kind: "timeout"}
		default:
			return HookResponse{}, &EvalError{Kind: "network"}
		}
	}
	defer res.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(res.Body, maxHookResponseBytes+1))
	if readErr != nil {
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			return HookResponse{}, &EvalError{Kind: "timeout", Status: res.StatusCode}
		}
		if errors.Is(readErr, context.Canceled) {
			return HookResponse{}, &EvalError{Kind: "network", Status: res.StatusCode}
		}
		return HookResponse{}, &EvalError{Kind: "network", Status: res.StatusCode}
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return HookResponse{}, &EvalError{Kind: "http_status", Status: res.StatusCode}
	}
	if len(raw) > maxHookResponseBytes {
		return HookResponse{}, &EvalError{Kind: "invalid_response", Status: res.StatusCode}
	}
	response, parseErr := parseHookResponse(raw)
	if parseErr != nil {
		kind := "invalid_response"
		var failure *parseFailure
		if errors.As(parseErr, &failure) {
			kind = failure.Kind
		}
		return HookResponse{}, &EvalError{Kind: kind, Status: res.StatusCode}
	}
	response.StatusCode = res.StatusCode
	return response, nil
}

type parseFailure struct{ Kind string }

func (e *parseFailure) Error() string { return e.Kind }

func parseHookResponse(raw []byte) (HookResponse, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return HookResponse{}, &parseFailure{Kind: "invalid_response"}
	}
	var envelope struct {
		Decision json.RawMessage `json:"decision"`
		Reason   json.RawMessage `json:"reason"`
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&envelope); err != nil {
		return HookResponse{}, &parseFailure{Kind: "invalid_response"}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return HookResponse{}, &parseFailure{Kind: "invalid_response"}
	}
	if len(envelope.Decision) == 0 {
		return HookResponse{}, &parseFailure{Kind: "invalid_decision"}
	}
	var decision string
	if err := json.Unmarshal(envelope.Decision, &decision); err != nil {
		return HookResponse{}, &parseFailure{Kind: "invalid_decision"}
	}
	switch decision {
	case "allow", "deny", "pending":
	default:
		return HookResponse{}, &parseFailure{Kind: "invalid_decision"}
	}
	response := HookResponse{Decision: decision}
	if len(envelope.Reason) > 0 && !bytes.Equal(bytes.TrimSpace(envelope.Reason), []byte("null")) {
		var reason string
		if err := json.Unmarshal(envelope.Reason, &reason); err != nil {
			return HookResponse{}, &parseFailure{Kind: "invalid_response"}
		}
		if utf8.RuneCountInString(reason) > maxReasonRunes {
			reason = string([]rune(reason)[:maxReasonRunes])
		}
		response.Reason = SanitizeReason(reason)
	}
	return response, nil
}

// ValidateDecision validates a policy callback body decision/reason.
func ValidateDecision(decision, reason string) (HookResponse, error) {
	switch decision {
	case "allow", "deny":
	default:
		return HookResponse{}, &EvalError{Kind: "invalid_decision"}
	}
	if utf8.RuneCountInString(reason) > maxReasonRunes {
		reason = string([]rune(reason)[:maxReasonRunes])
	}
	return HookResponse{Decision: decision, Reason: SanitizeReason(reason)}, nil
}

// ValidateHookURL validates the admin-supplied webhook URL. Only https URLs
// without userinfo are accepted.
func ValidateHookURL(raw string) bool {
	if raw == "" || len(raw) > 2048 || strings.TrimSpace(raw) != raw {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil {
		return false
	}
	if parsed.Hostname() == "" {
		return false
	}
	return true
}

// ValidateEventList validates configured hook event names.
func ValidateEventList(events []string) ([]string, bool) {
	if len(events) == 0 || len(events) > 8 {
		return nil, false
	}
	seen := make(map[string]struct{}, len(events))
	result := make([]string, 0, len(events))
	for _, event := range events {
		if event != "request.input" {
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

// NewHTTPClient builds the outbound policy webhook client: no proxy
// environment variables, no redirects, and dial-time rejection of private,
// loopback, link-local, unspecified, multicast, and shared addresses unless
// the host is explicitly allowlisted.
func NewHTTPClient(allowlist []string) *http.Client {
	return &http.Client{
		Transport:     newPolicyTransport(allowlist, nil),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func newPolicyTransport(allowlist []string, tlsConfig *tls.Config) *http.Transport {
	allowed := parseHostAllowlist(allowlist)
	return &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, ErrBlockedAddress
			}
			dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
			if !allowed.allows(host, addr) {
				dialer.Control = func(_, address string, _ syscall.RawConn) error {
					ipHost, _, splitErr := net.SplitHostPort(address)
					if splitErr != nil {
						return ErrBlockedAddress
					}
					ip := net.ParseIP(ipHost)
					if ip == nil {
						return ErrBlockedAddress
					}
					if v4 := ip.To4(); v4 != nil {
						ip = v4
					}
					if isBlockedIP(ip) {
						return ErrBlockedAddress
					}
					return nil
				}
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
	// Support allowlist entries for host:port even when the request uses the
	// default port (or vice versa) only when explicitly matching host:port.
	_, port, err := net.SplitHostPort(addr)
	if err == nil {
		if _, ok := a[normalizedHost+":"+port]; ok {
			return true
		}
	}
	return false
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	if v4 := ip.To4(); v4 != nil && v4[0] == 100 && v4[1]&0xc0 == 64 {
		// 100.64.0.0/10 shared address space.
		return true
	}
	return false
}
