package policy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestBuildPermissionDeltaIsSafeMetadata(t *testing.T) {
	delta := BuildPermissionDelta("approve", "pi_1", true, true, &PendingTargetInfo{
		Kind: "tool_approval", Name: "bash", Summary: "  approve   bash  ",
	})
	if delta.Kind != "approve" || delta.Target != "pi_1" || !delta.Overrides ||
		delta.Pending == nil || delta.Pending.Kind != "tool_approval" ||
		delta.Pending.Name != "bash" || delta.Pending.Summary != "approve bash" {
		t.Fatalf("delta = %+v", delta)
	}
	raw, _ := json.Marshal(delta)
	for _, forbidden := range []string{"arguments", "payload", "SECRET"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("permissionDelta contains forbidden field %q: %s", forbidden, raw)
		}
	}
	message := BuildPermissionDelta("message", "ignored", false, false, nil)
	if message.Target != "" || message.Pending != nil || message.Overrides {
		t.Fatalf("message delta = %+v", message)
	}
}

func TestKeyRingParseRotationAndDecrypt(t *testing.T) {
	key1Raw := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("1", 32)))
	key2Raw := hex.EncodeToString([]byte(strings.Repeat("2", 32)))
	if _, err := ParseSecretKey("short"); err == nil {
		t.Fatal("short key accepted")
	}
	if _, err := ParseSecretKey(base64.StdEncoding.EncodeToString(make([]byte, 31))); err == nil {
		t.Fatal("31-byte key accepted")
	}
	ring1, err := ParseKeyRing(key1Raw, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, version, err := ring1.Encrypt([]byte("hook-secret-v1"))
	if err != nil || version != 1 {
		t.Fatalf("encrypt v1: version=%d err=%v", version, err)
	}
	if strings.Contains(string(ciphertext), "hook-secret-v1") {
		t.Fatal("ciphertext contains plaintext secret")
	}
	rotated, err := ParseKeyRing(key2Raw, key1Raw, 2)
	if err != nil {
		t.Fatal(err)
	}
	if rotated.CurrentVersion() != 2 {
		t.Fatalf("current version = %d", rotated.CurrentVersion())
	}
	// Old ciphertext decrypts with the previous key during rotation.
	plain, err := rotated.Decrypt(ciphertext, 1)
	if err != nil || string(plain) != "hook-secret-v1" {
		t.Fatalf("decrypt previous version = %q err=%v", plain, err)
	}
	// New secrets are written with the current version.
	newCiphertext, newVersion, err := rotated.Encrypt([]byte("hook-secret-v2"))
	if err != nil || newVersion != 2 {
		t.Fatalf("encrypt v2: version=%d err=%v", newVersion, err)
	}
	if plain, err := rotated.Decrypt(newCiphertext, 2); err != nil || string(plain) != "hook-secret-v2" {
		t.Fatalf("decrypt current version = %q err=%v", plain, err)
	}
	if _, err := rotated.Decrypt(newCiphertext, 1); err == nil {
		t.Fatal("current ciphertext decrypted with previous key/version")
	}
	if _, err := rotated.Decrypt(ciphertext, 9); err == nil {
		t.Fatal("unknown key version decrypted")
	}
	var missing *KeyRing
	if _, _, err := missing.Encrypt([]byte("x")); err == nil {
		t.Fatal("missing key ring encrypted")
	}
	if _, err := ParseKeyRing(key2Raw, key1Raw, 1); err == nil {
		t.Fatal("previous key with version 1 accepted")
	}
	if _, err := ParseKeyRing("", "", 1); err == nil {
		t.Fatal("missing key accepted")
	}
}

func TestEvaluateSignsAndValidateStrictResponse(t *testing.T) {
	secret := []byte("hook-secret")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ts := r.Header.Get(TimestampHeader)
		sig := r.Header.Get(SignatureHeader)
		if ts == "" || !VerifySignature(secret, ts, body, sig) {
			t.Errorf("signature verification failed: ts=%q sig=%q", ts, sig)
		}
		if r.Header.Get(EventHeader) != "request.input" || r.Header.Get(DeliveryHeader) != "action-1" {
			t.Errorf("headers = %v", r.Header)
		}
		if r.Header.Get(HookIDHeader) == "" {
			t.Errorf("missing hook id header")
		}
		var received map[string]any
		_ = json.Unmarshal(body, &received)
		if _, leaked := received["payload"]; leaked {
			t.Errorf("event leaked payload: %s", body)
		}
		delta, ok := received["permissionDelta"].(map[string]any)
		if !ok || delta["kind"] != "approve" || delta["overrides"] != true {
			t.Errorf("missing request-body permissionDelta: %s", body)
		}
		if _, leaked := received["arguments"]; leaked {
			t.Errorf("event leaked arguments: %s", body)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"decision":"allow","reason":"ok"}`))
	}))
	defer server.Close()
	hook := testHook(t, server.URL, 1000)
	event := InputEvent{
		Event: "request.input", ActionID: "action-1", TenantID: "t1",
		AgentID: uuid.NewString(), RequestID: uuid.NewString(), HookID: hook.ID.String(),
		Kind: "approve", Target: "pi_1", IdempotencyKey: "k1", RequestHash: "hash1",
		Source: "user", Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		PermissionDelta: BuildPermissionDelta("approve", "pi_1", true, true, &PendingTargetInfo{Kind: "tool_approval", Name: "bash"}),
	}
	client := testClient(server, []string{serverHost(t, server.URL)})
	response, err := Evaluate(context.Background(), client, hook, secret, event)
	if err != nil {
		t.Fatal(err)
	}
	if response.Decision != "allow" || response.Reason != "ok" {
		t.Fatalf("response = %+v", response)
	}

	cases := []struct {
		name     string
		status   int
		body     string
		wantKind string
	}{
		{"deny", 200, `{"decision":"deny","reason":"no"}`, ""},
		{"pending", 200, `{"decision":"pending"}`, ""},
		{"unknown_decision", 200, `{"decision":"maybe"}`, "invalid_decision"},
		{"missing_decision", 200, `{}`, "invalid_decision"},
		{"unknown_field", 200, `{"decision":"allow","extra":1}`, "invalid_response"},
		{"response_delta_rejected", 200, `{"decision":"allow","permissionDelta":{"allowedKinds":["approve"]}}`, "invalid_response"},
		{"malformed_json", 200, `{`, "invalid_response"},
		{"trailing_json", 200, `{"decision":"allow"}{}`, "invalid_response"},
		{"server_error", 500, `{"decision":"allow"}`, "http_status"},
		{"oversize_response", 200, `{"decision":"allow","reason":"` + strings.Repeat("x", 70<<10) + `"}`, "invalid_response"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			}))
			defer s.Close()
			h := testHook(t, s.URL, 1000)
			c := testClient(s, []string{serverHost(t, s.URL)})
			response, err := Evaluate(context.Background(), c, h, secret, event)
			if test.wantKind == "" {
				if err != nil || response.Decision == "" {
					t.Fatalf("response=%+v err=%v", response, err)
				}
				return
			}
			if err == nil || EvalErrorKind(err) != test.wantKind {
				t.Fatalf("kind = %s err=%v want %s", EvalErrorKind(err), err, test.wantKind)
			}
		})
	}

	t.Run("timeout", func(t *testing.T) {
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(300 * time.Millisecond)
			_, _ = w.Write([]byte(`{"decision":"allow"}`))
		}))
		defer s.Close()
		h := testHook(t, s.URL, 100)
		c := testClient(s, []string{serverHost(t, s.URL)})
		_, err := Evaluate(context.Background(), c, h, secret, event)
		if EvalErrorKind(err) != "timeout" {
			t.Fatalf("timeout kind = %s err=%v", EvalErrorKind(err), err)
		}
	})
}

func TestEgressGuardsHTTPSBlockedAllowlistRedirectAndProxy(t *testing.T) {
	secret := []byte("hook-secret")
	event := InputEvent{
		Event: "request.input", ActionID: "action-1", TenantID: "t1",
		HookID: uuid.NewString(), Kind: "approve", Source: "user", Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		PermissionDelta: BuildPermissionDelta("approve", "pi_1", true, false, nil),
	}

	// HTTPS is mandatory: plaintext http is rejected before any request.
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("plaintext http hook was called")
	}))
	defer httpServer.Close()
	if ValidateHookURL(httpServer.URL) {
		t.Fatal("plaintext http URL accepted")
	}
	if _, err := Evaluate(context.Background(), nil, testHook(t, httpServer.URL, 1000), secret, event); EvalErrorKind(err) != "invalid_url" {
		t.Fatalf("http evaluate kind = %s err=%v", EvalErrorKind(err), err)
	}

	// Private/loopback IP is blocked at dial time even for https unless allowlisted.
	blockedServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"decision":"allow"}`))
	}))
	defer blockedServer.Close()
	if _, err := Evaluate(context.Background(), NewHTTPClient(nil), testHook(t, blockedServer.URL, 1000), secret, event); EvalErrorKind(err) != "blocked" {
		t.Fatalf("blocked loopback kind = %s err=%v", EvalErrorKind(err), err)
	}
	// Hostname resolving to loopback is also rejected at dial time (after DNS).
	parsedBlocked, _ := url.Parse(blockedServer.URL)
	parsedBlocked.Host = net.JoinHostPort("localhost", parsedBlocked.Port())
	if _, err := Evaluate(context.Background(), NewHTTPClient(nil), testHook(t, parsedBlocked.String(), 1000), secret, event); EvalErrorKind(err) != "blocked" {
		t.Fatalf("blocked resolved-loopback kind = %s err=%v", EvalErrorKind(err), err)
	}

	// Explicit host allowlist permits an internal host; proxy env is ignored.
	var proxyHits atomic.Int32
	proxyServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		_, _ = w.Write([]byte(`{"decision":"deny"}`))
	}))
	defer proxyServer.Close()
	t.Setenv("HTTPS_PROXY", proxyServer.URL)
	t.Setenv("HTTP_PROXY", proxyServer.URL)
	var allowedHits atomic.Int32
	allowedServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		allowedHits.Add(1)
		_, _ = w.Write([]byte(`{"decision":"allow"}`))
	}))
	defer allowedServer.Close()
	allowedClient := testClient(allowedServer, []string{serverHost(t, allowedServer.URL)})
	response, err := Evaluate(context.Background(), allowedClient, testHook(t, allowedServer.URL, 1000), secret, event)
	if err != nil || response.Decision != "allow" {
		t.Fatalf("allowlisted evaluate response=%+v err=%v", response, err)
	}
	if allowedHits.Load() != 1 || proxyHits.Load() != 0 {
		t.Fatalf("allowlisted hits=%d proxy hits=%d", allowedHits.Load(), proxyHits.Load())
	}

	// Even an allowlisted host cannot dial always-blocked metadata/embedded
	// addresses (0.0.0.0/8, 169.254.0.0/16, 240/4, NAT64/6to4).
	blockedAllowlisted := []string{
		"169.254.169.254:80", "0.0.0.1:80", "240.0.0.1:80",
		"[64:ff9b::a9fe:a9fe]:80", "[2002:a9fe:a9fe::]:80",
	}
	transport := newPolicyTransport([]string{
		"169.254.169.254", "0.0.0.1", "240.0.0.1", "64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::",
	}, nil)
	for _, addr := range blockedAllowlisted {
		conn, err := transport.DialContext(context.Background(), "tcp", addr)
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, ErrBlockedAddress) {
			t.Errorf("allowlisted metadata dial %s error = %v, want ErrBlockedAddress", addr, err)
		}
	}

	// Redirects are not followed; the 3xx is treated as a failed response.
	var redirectTargetHits atomic.Int32
	redirectTarget := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectTargetHits.Add(1)
		_, _ = w.Write([]byte(`{"decision":"allow"}`))
	}))
	defer redirectTarget.Close()
	redirectServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
	}))
	defer redirectServer.Close()
	redirectClient := testClient(redirectServer, []string{serverHost(t, redirectServer.URL), serverHost(t, redirectTarget.URL)})
	_, err = Evaluate(context.Background(), redirectClient, testHook(t, redirectServer.URL, 1000), secret, event)
	if EvalErrorKind(err) != "http_status" {
		t.Fatalf("redirect kind = %s err=%v", EvalErrorKind(err), err)
	}
	if redirectTargetHits.Load() != 0 {
		t.Fatalf("redirect was followed: target hits=%d", redirectTargetHits.Load())
	}
}

func TestValidateDecisionURLAndEvents(t *testing.T) {
	if _, err := ValidateDecision("allow", "ok"); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateDecision("pending", ""); err == nil {
		t.Fatal("callback pending should be rejected")
	}
	for _, rawURL := range []string{"", "ftp://x", "http://x", "https://", "https://user:pass@host", " https://x"} {
		if ValidateHookURL(rawURL) {
			t.Errorf("ValidateHookURL(%q) = true", rawURL)
		}
	}
	if !ValidateHookURL("https://hooks.example.com/policy") {
		t.Fatal("valid https URL rejected")
	}
	if events, ok := ValidateEventList([]string{"request.input", "request.input"}); !ok || len(events) != 1 {
		t.Fatalf("events = %v ok=%v", events, ok)
	}
	if _, ok := ValidateEventList(nil); ok {
		t.Fatal("empty events accepted")
	}
	if _, ok := ValidateEventList([]string{"other"}); ok {
		t.Fatal("unknown event accepted")
	}
	if events, ok := ValidateEventList([]string{"tool.call", "request.input"}); !ok || len(events) != 2 {
		t.Fatalf("tool.call events = %v ok=%v", events, ok)
	}
	if events, ok := ValidateEventList([]string{"tool.call", "tool.call"}); !ok || len(events) != 1 || events[0] != ToolCallEvent {
		t.Fatalf("deduplicated tool.call events = %v ok=%v", events, ok)
	}
	now := time.Now()
	if !VerifyCallbackTimestamp(strconv.FormatInt(now.Unix(), 10), now) {
		t.Fatal("valid timestamp rejected")
	}
	if VerifyCallbackTimestamp("1", now) {
		t.Fatal("stale timestamp accepted")
	}
	if VerifyCallbackTimestamp("not-a-number", now) {
		t.Fatal("invalid timestamp accepted")
	}
}

func testHook(t *testing.T, rawURL string, timeoutMS int) domain.PolicyHook {
	t.Helper()
	return domain.PolicyHook{
		ID: uuid.New(), URL: rawURL, TimeoutMS: timeoutMS,
		Enabled: true, Events: []string{"request.input"}, SecretKeyVersion: 1, HasSecret: true,
	}
}

func serverHost(t *testing.T, rawURL string) string {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.Host
}

func testClient(server *httptest.Server, allowlist []string) *http.Client {
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	tlsConfig := &tls.Config{RootCAs: pool}
	return &http.Client{Transport: newPolicyTransport(allowlist, tlsConfig)}
}
