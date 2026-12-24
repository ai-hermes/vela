package callback

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateURLAndEvents(t *testing.T) {
	valid := []string{
		"https://hooks.example.com/vela/callback",
		"https://hooks.example.com:8443/cb?x=1",
	}
	for _, raw := range valid {
		if !ValidateURL(raw) {
			t.Errorf("ValidateURL(%q) = false", raw)
		}
	}
	invalid := []string{
		"", "http://hooks.example.com/cb", "ftp://hooks.example.com/cb",
		"https://", "https://user:pass@hooks.example.com/cb",
		"https://hooks.example.com/cb#frag", " https://hooks.example.com/cb",
		"https://hooks.example.com/cb ", "https://hooks.example.com/a b",
		"https://hooks.example.com/" + strings.Repeat("a", 2048),
	}
	for _, raw := range invalid {
		if ValidateURL(raw) {
			t.Errorf("ValidateURL(%q) = true", raw)
		}
	}
	if events, ok := ValidateEventList(DefaultEvents()); !ok || len(events) != 3 {
		t.Fatalf("default events = %v ok=%v", events, ok)
	}
	if events, ok := ValidateEventList([]string{"request.waiting", "request.waiting", "request.failed"}); !ok ||
		len(events) != 2 || events[0] != "request.waiting" || events[1] != "request.failed" {
		t.Fatalf("deduped events = %v ok=%v", events, ok)
	}
	for _, events := range [][]string{nil, {}, {"other"}, {"callback.test"}} {
		if _, ok := ValidateEventList(events); ok {
			t.Errorf("ValidateEventList(%v) accepted", events)
		}
	}
}

func TestSendSignsHeadersAndTreatsAny2xxAsSuccess(t *testing.T) {
	secret := []byte("callback-secret")
	body := []byte(`{"id":"d1","event":"callback.test","occurredAt":"2026-12-23T00:00:00Z","attempt":1}`)
	var gotHeaders http.Header
	var gotBody []byte
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
		_, _ = w.Write([]byte(strings.Repeat("x", 100<<10)))
	}))
	defer server.Close()
	client := testClient(server, []string{serverHost(t, server.URL)})
	status, err := Send(context.Background(), client, Delivery{
		DeliveryID: "delivery-1", EndpointID: "endpoint-1", URL: server.URL,
		TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
	})
	if err != nil || status != http.StatusNoContent {
		t.Fatalf("Send status=%d err=%v", status, err)
	}
	if gotHeaders.Get(EventHeader) != EventTest || gotHeaders.Get(DeliveryHeader) != "delivery-1" ||
		gotHeaders.Get(EndpointIDHeader) != "endpoint-1" || gotHeaders.Get("Content-Type") != "application/json" {
		t.Fatalf("headers = %v", gotHeaders)
	}
	ts := gotHeaders.Get(TimestampHeader)
	if ts == "" || !VerifySignature(secret, ts, gotBody, gotHeaders.Get(SignatureHeader)) {
		t.Fatalf("signature invalid ts=%q sig=%q body=%s", ts, gotHeaders.Get(SignatureHeader), gotBody)
	}
	var decoded map[string]any
	if err := json.Unmarshal(gotBody, &decoded); err != nil || decoded["event"] != EventTest {
		t.Fatalf("body = %s err=%v", gotBody, err)
	}
}

func TestSendClassifiesFailuresAndGuardsEgress(t *testing.T) {
	secret := []byte("callback-secret")
	body := []byte(`{"event":"callback.test"}`)

	t.Run("non_2xx", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer server.Close()
		_, err := Send(context.Background(), testClient(server, []string{serverHost(t, server.URL)}), Delivery{
			DeliveryID: "d1", URL: server.URL, TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
		})
		if ErrorKind(err) != "http_status" {
			t.Fatalf("non-2xx kind = %s err=%v", ErrorKind(err), err)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()
		_, err := Send(context.Background(), testClient(server, []string{serverHost(t, server.URL)}), Delivery{
			DeliveryID: "d1", URL: server.URL, TimeoutMS: 30, Event: EventTest, Body: body, Secret: secret,
		})
		if ErrorKind(err) != "timeout" {
			t.Fatalf("timeout kind = %s err=%v", ErrorKind(err), err)
		}
	})

	t.Run("plaintext_rejected", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("plaintext callback was called")
		}))
		defer server.Close()
		_, err := Send(context.Background(), nil, Delivery{
			DeliveryID: "d1", URL: server.URL, TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
		})
		if ErrorKind(err) != "invalid_url" {
			t.Fatalf("http kind = %s err=%v", ErrorKind(err), err)
		}
	})

	t.Run("loopback_blocked_unless_allowlisted", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()
		// Default guarded client blocks loopback.
		_, err := Send(context.Background(), NewHTTPClient(nil), Delivery{
			DeliveryID: "d1", URL: server.URL, TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
		})
		if ErrorKind(err) != "blocked" {
			t.Fatalf("loopback kind = %s err=%v", ErrorKind(err), err)
		}
		// Explicit host allowlist permits it and proxy env is ignored.
		var proxyHits atomic.Int32
		proxyServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyHits.Add(1)
		}))
		defer proxyServer.Close()
		t.Setenv("HTTPS_PROXY", proxyServer.URL)
		t.Setenv("HTTP_PROXY", proxyServer.URL)
		status, err := Send(context.Background(), testClient(server, []string{serverHost(t, server.URL)}), Delivery{
			DeliveryID: "d1", URL: server.URL, TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
		})
		if err != nil || status != http.StatusOK || proxyHits.Load() != 0 {
			t.Fatalf("allowlisted status=%d err=%v proxyHits=%d", status, err, proxyHits.Load())
		}
	})

	t.Run("metadata_always_blocked", func(t *testing.T) {
		transport := newTransport([]string{
			"169.254.169.254", "0.0.0.0", "240.0.0.1",
			"64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::",
		}, nil)
		for _, addr := range []string{
			"169.254.169.254:443", "0.0.0.1:443", "240.0.0.1:443",
			"[64:ff9b::a9fe:a9fe]:443", "[2002:a9fe:a9fe::]:443",
		} {
			conn, err := transport.DialContext(context.Background(), "tcp", addr)
			if conn != nil {
				_ = conn.Close()
			}
			if !errors.Is(err, ErrBlockedAddress) {
				t.Errorf("metadata dial %s error = %v, want ErrBlockedAddress", addr, err)
			}
		}
	})

	t.Run("redirect_not_followed", func(t *testing.T) {
		var targetHits atomic.Int32
		target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer target.Close()
		redirect := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, http.StatusFound)
		}))
		defer redirect.Close()
		client := testClient(redirect, []string{serverHost(t, redirect.URL), serverHost(t, target.URL)})
		_, err := Send(context.Background(), client, Delivery{
			DeliveryID: "d1", URL: redirect.URL, TimeoutMS: 1000, Event: EventTest, Body: body, Secret: secret,
		})
		if ErrorKind(err) != "http_status" || targetHits.Load() != 0 {
			t.Fatalf("redirect kind=%s err=%v targetHits=%d", ErrorKind(err), err, targetHits.Load())
		}
	})

	t.Run("secret_unavailable", func(t *testing.T) {
		_, err := Send(context.Background(), nil, Delivery{
			DeliveryID: "d1", URL: "https://hooks.example.com/cb", Event: EventTest, Body: body,
		})
		if ErrorKind(err) != "secret_unavailable" {
			t.Fatalf("missing secret kind = %s err=%v", ErrorKind(err), err)
		}
	})
}

func testClient(server *httptest.Server, allowlist []string) *http.Client {
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	return &http.Client{Transport: newTransport(allowlist, &tls.Config{RootCAs: pool})}
}

func serverHost(t *testing.T, rawURL string) string {
	t.Helper()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	return parsed.Host
}
