package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type testKey struct {
	kid string
	alg string
	ec  *ecdsa.PrivateKey
	rsa *rsa.PrivateKey
}

type fakeOIDC struct {
	t         *testing.T
	srv       *httptest.Server
	mu        sync.Mutex
	keys      []testKey
	iss       string
	jwksCalls int
}

func newFakeOIDC(t *testing.T) *fakeOIDC {
	f := &fakeOIDC{t: t}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"issuer":   f.srv.URL,
			"jwks_uri": f.srv.URL + "/jwks",
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.jwksCalls++
		keys := append([]testKey(nil), f.keys...)
		f.mu.Unlock()
		jwks := make([]map[string]any, 0, len(keys))
		for _, k := range keys {
			switch k.alg {
			case "ES256":
				x := k.ec.X.FillBytes(make([]byte, 32))
				y := k.ec.Y.FillBytes(make([]byte, 32))
				jwks = append(jwks, map[string]any{
					"kty": "EC", "crv": "P-256", "kid": k.kid, "use": "sig", "alg": "ES256",
					"x": base64.RawURLEncoding.EncodeToString(x),
					"y": base64.RawURLEncoding.EncodeToString(y),
				})
			case "RS256":
				n := k.rsa.N.Bytes()
				e := big.NewInt(int64(k.rsa.E)).Bytes()
				jwks = append(jwks, map[string]any{
					"kty": "RSA", "kid": k.kid, "use": "sig", "alg": "RS256",
					"n": base64.RawURLEncoding.EncodeToString(n),
					"e": base64.RawURLEncoding.EncodeToString(e),
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": jwks})
	})
	f.srv = httptest.NewServer(mux)
	f.iss = f.srv.URL
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeOIDC) addEC(kid string) testKey {
	f.t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		f.t.Fatalf("generate ec key: %v", err)
	}
	k := testKey{kid: kid, alg: "ES256", ec: priv}
	f.mu.Lock()
	f.keys = append(f.keys, k)
	f.mu.Unlock()
	return k
}

func (f *fakeOIDC) addRSA(kid string) testKey {
	f.t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		f.t.Fatalf("generate rsa key: %v", err)
	}
	k := testKey{kid: kid, alg: "RS256", rsa: priv}
	f.mu.Lock()
	f.keys = append(f.keys, k)
	f.mu.Unlock()
	return k
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func signToken(t *testing.T, k testKey, claims map[string]any) string {
	t.Helper()
	header := map[string]any{"alg": k.alg, "kid": k.kid, "typ": "JWT"}
	hb, _ := json.Marshal(header)
	cb, _ := json.Marshal(claims)
	input := b64(hb) + "." + b64(cb)
	digest := sha256.Sum256([]byte(input))
	var sig []byte
	switch k.alg {
	case "ES256":
		r, s, err := ecdsa.Sign(rand.Reader, k.ec, digest[:])
		if err != nil {
			t.Fatalf("sign es256: %v", err)
		}
		sig = append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
	case "RS256":
		var err error
		sig, err = rsa.SignPKCS1v15(rand.Reader, k.rsa, crypto.SHA256, digest[:])
		if err != nil {
			t.Fatalf("sign rs256: %v", err)
		}
	default:
		t.Fatalf("unsupported alg %s", k.alg)
	}
	return input + "." + b64(sig)
}

func baseClaims(iss string, now time.Time) map[string]any {
	return map[string]any{
		"iss": iss,
		"sub": "actor/vela-runtime/actor-a",
		"aud": "vela-memory",
		"exp": now.Add(5 * time.Minute).Unix(),
		"nbf": now.Add(-time.Minute).Unix(),
		"actor.ate.dev": map[string]any{
			"atespace":  "vela-runtime",
			"actorName": "actor-a",
			"actorUID":  "uid-a",
		},
	}
}

func newTestVerifier(t *testing.T, f *fakeOIDC, now time.Time) *JWTVerifier {
	t.Helper()
	v, err := NewVerifier(VerifierConfig{
		Issuer:             f.iss,
		Audience:           "vela-memory",
		AllowedAtespaces:   []string{"vela-runtime"},
		Now:                func() time.Time { return now },
		MinRefreshInterval: time.Nanosecond,
	})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}
	return v
}

func TestVerifyValidES256AndRS256(t *testing.T) {
	f := newFakeOIDC(t)
	now := time.Unix(1_800_000_000, 0)
	ecKey := f.addEC("ec-1")
	rsaKey := f.addRSA("rsa-1")
	v := newTestVerifier(t, f, now)

	for _, k := range []testKey{ecKey, rsaKey} {
		token := signToken(t, k, baseClaims(f.iss, now))
		p, err := v.Verify(context.Background(), token)
		if err != nil {
			t.Fatalf("%s: verify failed: %v", k.alg, err)
		}
		if p.AteSpace != "vela-runtime" || p.ActorName != "actor-a" || p.ActorUID != "uid-a" {
			t.Fatalf("%s: unexpected principal %+v", k.alg, p)
		}
	}
}

func TestVerifyRejectsInvalidTokens(t *testing.T) {
	f := newFakeOIDC(t)
	now := time.Unix(1_800_000_000, 0)
	key := f.addEC("ec-1")
	v := newTestVerifier(t, f, now)

	cases := []struct {
		name   string
		mutate func(m map[string]any)
	}{
		{"wrong audience", func(m map[string]any) { m["aud"] = "vela-obo" }},
		{"wrong issuer", func(m map[string]any) { m["iss"] = "https://other.example" }},
		{"expired", func(m map[string]any) { m["exp"] = now.Add(-time.Second).Unix() }},
		{"not yet valid", func(m map[string]any) { m["nbf"] = now.Add(time.Minute).Unix() }},
		{"missing exp", func(m map[string]any) { delete(m, "exp") }},
		{"disallowed atespace", func(m map[string]any) {
			m["sub"] = "actor/other-space/actor-a"
			m["actor.ate.dev"].(map[string]any)["atespace"] = "other-space"
		}},
		{"subject claim mismatch", func(m map[string]any) {
			m["actor.ate.dev"].(map[string]any)["actorName"] = "someone-else"
		}},
		{"missing actor claim", func(m map[string]any) { delete(m, "actor.ate.dev") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			claims := baseClaims(f.iss, now)
			tc.mutate(claims)
			token := signToken(t, key, claims)
			if _, err := v.Verify(context.Background(), token); !errors.Is(err, ErrInvalidToken) {
				t.Fatalf("expected ErrInvalidToken, got %v", err)
			}
		})
	}

	t.Run("tampered payload", func(t *testing.T) {
		token := signToken(t, key, baseClaims(f.iss, now))
		parts := strings.Split(token, ".")
		claims := baseClaims(f.iss, now)
		claims["actor.ate.dev"].(map[string]any)["actorUID"] = "uid-evil"
		cb, _ := json.Marshal(claims)
		tampered := parts[0] + "." + b64(cb) + "." + parts[2]
		if _, err := v.Verify(context.Background(), tampered); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken, got %v", err)
		}
	})

	t.Run("bad signature", func(t *testing.T) {
		token := signToken(t, key, baseClaims(f.iss, now))
		parts := strings.Split(token, ".")
		parts[2] = strings.Repeat("A", len(parts[2]))
		if _, err := v.Verify(context.Background(), strings.Join(parts, ".")); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken, got %v", err)
		}
	})

	t.Run("alg none", func(t *testing.T) {
		hb, _ := json.Marshal(map[string]string{"alg": "none", "kid": "ec-1"})
		cb, _ := json.Marshal(baseClaims(f.iss, now))
		token := b64(hb) + "." + b64(cb) + ".AA"
		if _, err := v.Verify(context.Background(), token); !errors.Is(err, ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken, got %v", err)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		for _, tok := range []string{"", "abc", "a.b", "not.a.jwt"} {
			if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrInvalidToken) {
				t.Fatalf("%q: expected ErrInvalidToken, got %v", tok, err)
			}
		}
	})
}

func TestVerifyRefreshesJWKSOnKeyRotation(t *testing.T) {
	f := newFakeOIDC(t)
	now := time.Unix(1_800_000_000, 0)
	current := now
	oldKey := f.addEC("ec-old")
	v, err := NewVerifier(VerifierConfig{
		Issuer:             f.iss,
		Audience:           "vela-memory",
		AllowedAtespaces:   []string{"vela-runtime"},
		Now:                func() time.Time { return current },
		MinRefreshInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}
	if _, err := v.Verify(context.Background(), signToken(t, oldKey, baseClaims(f.iss, now))); err != nil {
		t.Fatalf("verify old key: %v", err)
	}
	current = current.Add(time.Second)
	newKey := f.addEC("ec-new")
	if _, err := v.Verify(context.Background(), signToken(t, newKey, baseClaims(f.iss, current))); err != nil {
		t.Fatalf("verify rotated key: %v", err)
	}
	f.mu.Lock()
	calls := f.jwksCalls
	f.mu.Unlock()
	if calls < 2 {
		t.Fatalf("expected jwks refresh on unknown kid, calls=%d", calls)
	}
}

func TestVerifyIssuerUnavailableFailsClosed(t *testing.T) {
	f := newFakeOIDC(t)
	now := time.Unix(1_800_000_000, 0)
	key := f.addEC("ec-1")
	token := signToken(t, key, baseClaims(f.iss, now))
	v := newTestVerifier(t, f, now)
	f.srv.Close()
	_, err := v.Verify(context.Background(), token)
	if err == nil || !IsUnavailable(err) {
		t.Fatalf("expected unavailable error, got %v", err)
	}
}
