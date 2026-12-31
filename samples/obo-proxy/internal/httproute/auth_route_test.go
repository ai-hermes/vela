package httproute

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestVerifyActor(t *testing.T) {
	const issuer = "https://issuer.example"
	gateway := &url.URL{Scheme: "spiffe", Host: "cluster.example", Path: "/gateway"}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := NewVerifier(gateway.String(), issuer, func(context.Context) (map[string]any, error) {
		return map[string]any{"current": &key.PublicKey}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Truncate(time.Second)
	want := Identity{"tenant", "agent", "actor", "request", "space", "name", "uid"}
	for _, tc := range []struct {
		name, claim string
		value       any
		alter       func(*http.Request, *jwt.Token) any
		deny        bool
	}{
		{name: "valid"},
		{name: "audience list", claim: "aud", value: []string{"other", actorAudience}},
		{name: "optional nbf", claim: "nbf"},
		{name: "clock skew expiration", claim: "exp", value: now.Add(-5 * time.Second).Unix()},
		{name: "clock skew activation", claim: "nbf", value: now.Add(5 * time.Second).Unix()},
		{name: "expired", claim: "exp", value: now.Add(-30 * time.Second).Unix(), deny: true},
		{name: "missing expiration", claim: "exp", deny: true},
		{name: "inactive", claim: "nbf", value: now.Add(time.Minute).Unix(), deny: true},
		{name: "malformed nbf", claim: "nbf", value: "later", deny: true},
		{name: "inverted validity", claim: "nbf", value: now.Add(4 * time.Minute).Unix(), deny: true},
		{name: "long lifespan", claim: "exp", value: now.Add(6 * time.Minute).Unix(), deny: true},
		{name: "missing issuance", claim: "iat", deny: true},
		{name: "future issuance", claim: "iat", value: now.Add(time.Minute).Unix(), deny: true},
		{name: "wrong audience", claim: "aud", value: "other", deny: true},
		{name: "missing audience", claim: "aud", deny: true},
		{name: "wrong issuer", claim: "iss", value: "https://other.example", deny: true},
		{name: "missing tenant", claim: "tenantId", deny: true},
		{name: "blank agent", claim: "agentId", value: " ", deny: true},
		{name: "missing actor", claim: "actorId", deny: true},
		{name: "missing request", claim: "requestId", deny: true},
		{name: "mismatched subject", claim: "sub", value: "actor/space/other", deny: true},
		{name: "missing coordinates", claim: "actor.ate.dev", deny: true},
		{name: "forged signature", alter: func(*http.Request, *jwt.Token) any { return otherKey }, deny: true},
		{name: "wrong algorithm", alter: func(_ *http.Request, tok *jwt.Token) any {
			tok.Method, tok.Header["alg"] = jwt.SigningMethodHS256, "HS256"
			return []byte("fixture-key")
		}, deny: true},
		{name: "unknown key id", alter: func(_ *http.Request, tok *jwt.Token) any {
			tok.Header["kid"] = "unknown"
			return key
		}, deny: true},
		{name: "no verified client chain", alter: func(r *http.Request, _ *jwt.Token) any {
			r.TLS.VerifiedChains = nil
			return key
		}, deny: true},
		{name: "other gateway", alter: func(r *http.Request, _ *jwt.Token) any {
			r.TLS.VerifiedChains[0][0].URIs = []*url.URL{{Scheme: "spiffe", Host: "other.example", Path: "/gateway"}}
			return key
		}, deny: true},
		{name: "duplicate identity header", alter: func(r *http.Request, _ *jwt.Token) any {
			r.Header.Add(ActorJWTHeader, "other")
			return key
		}, deny: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/routes/docs/v1/docs", nil)
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{gateway}}}}}
			r.Header.Set("X-Vela-Tenant-Id", "ignored")
			claims := jwt.MapClaims{
				"iss": issuer, "aud": actorAudience, "sub": "actor/space/name",
				"iat": now.Add(-time.Minute).Unix(), "nbf": now.Add(-time.Minute).Unix(),
				"exp": now.Add(3 * time.Minute).Unix(), "tenantId": "tenant", "agentId": "agent",
				"actorId": "actor", "requestId": "request",
				"actor.ate.dev": map[string]any{"atespace": "space", "actorName": "name", "actorUID": "uid"},
			}
			if tc.value != nil {
				claims[tc.claim] = tc.value
			} else {
				delete(claims, tc.claim)
			}
			tok := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
			tok.Header["kid"] = "current"
			var signer any = key
			if tc.alter != nil {
				signer = tc.alter(r, tok)
			}
			raw, err := tok.SignedString(signer)
			if err != nil {
				t.Fatal(err)
			}
			r.Header.Add(ActorJWTHeader, raw)
			got, err := verifier.Verify(r)
			if tc.deny {
				if !errors.Is(err, ErrIdentity) || got != (Identity{}) {
					t.Fatalf("want no identity and ErrIdentity, got %+v, %v", got, err)
				}
			} else if err != nil || got != want {
				t.Fatalf("got %+v, %v, want %+v", got, err, want)
			}
		})
	}
}

func TestRewrite(t *testing.T) {
	router, err := NewRouter([]RouteConfig{
		{ID: "docs", Origin: "https://docs.example:8443", PathPrefix: "/v1/docs", Methods: []string{"GET"}},
		{ID: "root", Origin: "https://root.example/", PathPrefix: "/", Methods: []string{"GET"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, target, id, upstream string
	}{
		{"GET", "/routes/docs/v1/docs", "docs", "https://docs.example:8443/v1/docs"},
		{"GET", "/routes/docs/v1/docs/", "docs", "https://docs.example:8443/v1/docs/"},
		{"GET", "/routes/docs/v1/%64ocs/%7Euser%20file?origin=https://else.example&k=a%2Fb&k=2", "docs",
			"https://docs.example:8443/v1/docs/~user%20file?origin=https://else.example&k=a%2Fb&k=2"},
		{"GET", "/routes/root/?", "root", "https://root.example/?"},
		{"GET", "/routes/docs/v1/docs-admin", "", ""},
		{"GET", "/routes/docs/v1/doc", "", ""},
		{"GET", "/routes/docs/v1/docs/../admin", "", ""},
		{"GET", "/routes/docs/v1/docs/./entry", "", ""},
		{"GET", "/routes/docs/v1/docs/%2E%2e/entry", "", ""},
		{"GET", "/routes/docs/v1/docs/file%2etxt", "", ""},
		{"GET", "/routes/docs/v1/docs/%252e/entry", "", ""},
		{"GET", "/routes/docs/v1/docs/entry%2Fname", "", ""},
		{"GET", "/routes/docs/v1/docs/entry%5cname", "", ""},
		{"GET", `/routes/docs/v1/docs/entry\name`, "", ""},
		{"GET", "/routes/docs/v1/docs/entry%00", "", ""},
		{"GET", "/routes/docs/v1/docs/entry%0A", "", ""},
		{"GET", "/routes/docs/v1/docs/%ff", "", ""},
		{"GET", "/routes/docs/v1/docs/%2e;/entry", "", ""},
		{"GET", "/routes/docs/v1/docs//entry", "", ""},
		{"GET", "/routes/root//else.example/path", "", ""},
		{"GET", "/routes/%64ocs/v1/docs", "", ""},
		{"GET", "/routes/unknown/v1/docs", "", ""},
		{"GET", "/routes/docs", "", ""},
		{"GET", "https://else.example/routes/docs/v1/docs", "", ""},
		{"POST", "/routes/docs/v1/docs", "", ""},
		{"get", "/routes/docs/v1/docs", "", ""},
	} {
		t.Run(tc.method+" "+tc.target, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.target, nil)
			r.Host = "else.example"
			for _, header := range []string{"Host", "Forwarded", "X-Forwarded-Host", "X-Forwarded-Proto",
				"X-Forwarded-Port", "X-Rewrite-URL", "Authorization", ActorJWTHeader} {
				r.Header.Set(header, "caller-supplied")
			}
			r.Header["x-hOp"] = []string{"caller-supplied"}
			r.Header.Set("Connection", "X-Hop")
			r.Header.Set("Accept", "application/json")
			id, out, err := router.Rewrite(r)
			if tc.upstream == "" {
				if !errors.Is(err, ErrTarget) || out != nil || id != "" {
					t.Fatalf("want no target and ErrTarget, got %q, %v, %v", id, out, err)
				}
				return
			}
			if err != nil || id != tc.id || out.URL.String() != tc.upstream ||
				out.Host != out.URL.Host || out.RequestURI != "" {
				t.Fatalf("incorrect upstream: %q, %v, %v", id, out, err)
			}
			if !reflect.DeepEqual(out.Header, http.Header{"Accept": {"application/json"}}) ||
				r.Host != "else.example" || r.Header.Get(ActorJWTHeader) == "" {
				t.Fatal("headers were not sanitized in a separate outbound request")
			}
		})
	}
}

func TestInvalidRouteConfig(t *testing.T) {
	valid := RouteConfig{ID: "docs", Origin: "https://docs.example", PathPrefix: "/v1/docs", Methods: []string{"GET"}}
	for _, origin := range []string{"http://docs.example", "//docs.example", "https:///x",
		"https://user@docs.example", "https://docs.example/base", "https://docs.example?", "https://docs.example#"} {
		t.Run(origin, func(t *testing.T) {
			cfg := valid
			cfg.Origin = origin
			if _, err := NewRouter([]RouteConfig{cfg}); err == nil {
				t.Fatal("accepted invalid origin")
			}
		})
	}
	ambiguous, tunnel, empty := valid, valid, valid
	ambiguous.PathPrefix, tunnel.Methods, empty.Methods = "/v1/%2edocs", []string{"CONNECT"}, nil
	for _, configs := range [][]RouteConfig{{ambiguous}, {tunnel}, {empty}, {valid, valid}} {
		if _, err := NewRouter(configs); err == nil {
			t.Fatalf("accepted invalid routes: %+v", configs)
		}
	}
}
