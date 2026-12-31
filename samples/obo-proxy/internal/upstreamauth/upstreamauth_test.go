package upstreamauth

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func tlsRoots(server *httptest.Server) *x509.CertPool {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	return roots
}

func TestTokenExchange(t *testing.T) {
	const secret, token = "PRIVATE:idp-secret", "opaque-derived-token"
	const good = `{"access_token":"` + token + `","token_type":"Bearer","expires_in":60,"scope":"read"}`
	var redirected atomic.Bool
	sink := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Store(true) }))
	defer sink.Close()
	cases := []struct {
		path, body string
		status     int
	}{
		{"/ok", good, 200},
		{"/bad-request", secret, 400},
		{"/unavailable", secret, 503},
		{"/redirect", secret, 302},
		{"/oversize", good + strings.Repeat(" ", tokenBodyLimit), 200},
		{"/missing-token", strings.Replace(good, token, "", 1), 200},
		{"/expired", strings.Replace(good, ":60", ":0", 1), 200},
		{"/long-lived", strings.Replace(good, ":60", ":3601", 1), 200},
		{"/extra-scope", strings.Replace(good, `"read"`, `"read delete"`, 1), 200},
	}
	idp := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, basic := r.BasicAuth()
		if err := r.ParseForm(); err != nil || r.Method != http.MethodPost || !basic || user != "client" ||
			password != "PRIVATE%3Aidp-secret" || r.PostForm.Get("audience") != "tool-api" ||
			r.PostForm.Get("scope") != "read write" || r.PostForm.Get("grant_type") != "client_credentials" {
			t.Error("incorrect token request")
		}
		for _, tc := range cases {
			if tc.path == r.URL.Path {
				if tc.status == 302 {
					w.Header().Set("Location", sink.URL+"/"+secret)
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
				return
			}
		}
		t.Error("unexpected endpoint called")
	}))
	defer idp.Close()
	var registrations []IdPRegistration
	for _, tc := range cases {
		registrations = append(registrations, IdPRegistration{Endpoint: idp.URL + tc.path, Audience: "tool-api", Scopes: []string{"read", "write", "delete"}})
	}
	client, err := NewTokenClient(registrations, tlsRoots(idp))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			got, err := client.Exchange(context.Background(), idp.URL+tc.path, "tool-api", []string{"read", "write"}, "client", NewSecret(secret))
			if tc.path == "/ok" {
				if err != nil || got.Bearer.value == nil || *got.Bearer.value != token || got.ExpiresIn != time.Minute {
					t.Fatalf("unexpected token result: %v, %v", got, err)
				}
				if strings.Contains(fmt.Sprintf("%v %+v %#v", got, got.Bearer, struct{ token Token }{got}), token) {
					t.Fatal("token exposed by formatting")
				}
			} else if err != ErrUpstreamFailure || got != (Token{}) {
				t.Fatal("invalid token response did not produce a redacted error")
			}
		})
	}
	if redirected.Load() {
		t.Fatal("IdP redirect destination was reached")
	}
	for _, endpoint := range []string{idp.URL + "/unregistered", sink.URL, "http://example.test/token"} {
		if _, err := client.Exchange(context.Background(), endpoint, "tool-api", []string{"read"}, "client", NewSecret(secret)); err != ErrNotAuthorized {
			t.Fatal("unregistered endpoint accepted")
		}
	}
	for _, scopes := range [][]string{nil, {"read write"}, {"admin"}} {
		if _, err := client.Exchange(context.Background(), idp.URL+"/ok", "tool-api", scopes, "client", NewSecret(secret)); err != ErrNotAuthorized {
			t.Fatal("unapproved scope accepted")
		}
	}
	if _, err := client.Exchange(context.Background(), idp.URL+"/ok", "other-api", []string{"read"}, "client", NewSecret(secret)); err != ErrNotAuthorized {
		t.Fatal("unregistered audience accepted")
	}
	if _, err := NewTokenClient([]IdPRegistration{{Endpoint: "http://example.test/token", Audience: "api", Scopes: []string{"read"}}}, nil); err != ErrInvalidConfig {
		t.Fatal("HTTP registration accepted")
	}
	untrusted, err := NewTokenClient(registrations, x509.NewCertPool())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.Exchange(context.Background(), idp.URL+"/ok", "tool-api", []string{"read"}, "client", NewSecret(secret)); err != ErrUpstreamFailure {
		t.Fatal("untrusted TLS certificate accepted")
	}
}

func TestInjector(t *testing.T) {
	const key = "private-fixture-key"
	var redirected atomic.Bool
	sink := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirected.Store(true) }))
	defer sink.Close()
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if values := r.Header.Values("X-Api-Key"); len(values) != 1 || values[0] != key {
			t.Error("injected credential was missing or combined with an inbound value")
		}
		switch r.URL.Path {
		case "/cross-origin":
			w.Header().Set("Location", sink.URL)
		case "/downgrade":
			w.Header().Set("Location", strings.Replace("https://"+r.Host, "https:", "http:", 1))
		case "/same-origin":
			w.Header().Set("Location", "/ok")
		case "/error":
			w.WriteHeader(http.StatusBadGateway)
			fmt.Fprint(w, key)
			return
		default:
			w.Header().Set("X-Api-Key", "misleading")
			w.Header().Set("X-Echo", key)
			w.Header().Set(key, "reflected as a name")
			w.Header().Set("Trailer", "X-Late")
			fmt.Fprint(w, "ok")
			w.Header().Set("X-Late", key)
			return
		}
		w.WriteHeader(http.StatusFound)
	}))
	defer target.Close()
	injector, err := NewInjector(target.URL, "X-Api-Key", tlsRoots(target))
	if err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{target.URL + "/ok", sink.URL, target.URL + "/cross-origin", target.URL + "/same-origin", target.URL + "/downgrade", target.URL + "/error"} {
		req, _ := http.NewRequest(http.MethodGet, endpoint, nil)
		req.Header = http.Header{"x-aPI-kEy": {"spoof"}}
		resp, err := injector.Do(req, NewSecret(key))
		switch endpoint {
		case target.URL + "/ok", target.URL + "/error":
			if err != nil {
				t.Fatal(err)
			}
			body, readErr := io.ReadAll(resp.Body)
			resp.Body.Close()
			wantStatus, wantBody := 200, "ok"
			if endpoint == target.URL+"/error" {
				wantStatus, wantBody = 502, ""
			}
			if readErr != nil || resp.StatusCode != wantStatus || string(body) != wantBody ||
				resp.Request != nil || len(resp.Trailer) != 0 || resp.Header.Get("X-Api-Key") != "" ||
				strings.Contains(strings.ToLower(fmt.Sprint(resp.Header)), key) {
				t.Fatal("incorrect or unredacted upstream response")
			}
		case sink.URL:
			if resp != nil || err != ErrNotAuthorized {
				t.Fatal("unauthorized origin accepted")
			}
		default:
			if resp != nil || err != ErrUpstreamFailure {
				t.Fatal("redirect was not blocked")
			}
		}
		if req.Header["x-aPI-kEy"][0] != "spoof" {
			t.Fatal("caller request was mutated")
		}
	}
	if redirected.Load() {
		t.Fatal("credential reached an unauthorized origin")
	}
}
