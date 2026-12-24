package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

type fakeIssuer struct {
	srv *httptest.Server
	mu  sync.Mutex
	pub string // JWKS JSON currently served
}

func newFakeIssuer(t *testing.T, initial string) *fakeIssuer {
	t.Helper()
	f := &fakeIssuer{pub: initial}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"issuer":%q,"jwks_uri":%q}`, "http://"+r.Host, "http://"+r.Host+"/jwks")
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(f.pub))
	})
	f.srv = httptest.NewServer(mux)
	return f
}

func (f *fakeIssuer) setJWKS(j string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pub = j
}

func (f *fakeIssuer) url() string { return f.srv.URL }

type jwksEntry struct {
	Kid string `json:"kid"`
	Kty string `json:"kty"`
	Alg string `json:"alg,omitempty"`
	Use string `json:"use,omitempty"`
	N   string `json:"n,omitempty"`
	E   string `json:"e,omitempty"`
	X   string `json:"x,omitempty"`
	Y   string `json:"y,omitempty"`
	Crv string `json:"crv,omitempty"`
}

func jwksJSON(entries ...jwksEntry) string {
	b, _ := json.Marshal(map[string]any{"keys": entries})
	return string(b)
}

func b64url(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func ecKey(t *testing.T) (*ecdsa.PrivateKey, jwksEntry) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	e := jwksEntry{
		Kid: "ec1",
		Kty: "EC",
		Crv: "P-256",
		X:   b64url(k.PublicKey.X.Bytes()),
		Y:   b64url(k.PublicKey.Y.Bytes()),
	}
	return k, e
}

func rsaKey(t *testing.T) (*rsa.PrivateKey, jwksEntry) {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	e := jwksEntry{
		Kid: "rsa1",
		Kty: "RSA",
		N:   b64url(k.PublicKey.N.Bytes()),
		E:   b64url([]byte{0x01, 0x00, 0x01}),
	}
	return k, e
}

func signES(t *testing.T, key *ecdsa.PrivateKey, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func signRS(t *testing.T, key *rsa.PrivateKey, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func baseClaims(iss string) jwt.MapClaims {
	return jwt.MapClaims{
		"iss": iss,
		"sub": "actor/vela-runtime/alice",
		"aud": jwt.ClaimStrings{"vela-obo"},
		"exp": jwt.NewNumericDate(time.Now().Add(10 * time.Minute)),
		"nbf": jwt.NewNumericDate(time.Now().Add(-time.Minute)),
		"iat": jwt.NewNumericDate(time.Now()),
		"jti": "jti-1",
		"actor.ate.dev": map[string]any{
			"atespace":  "vela-runtime",
			"actorName": "alice",
			"actorUID":  "uid-alice",
		},
	}
}

func mustVerifier(t *testing.T, issuer string) *Verifier {
	t.Helper()
	f := NewJWKSFetcher(http.DefaultClient, issuer, time.Minute, 1<<20)
	return NewVerifier(f, "vela-obo", []string{"vela-runtime"})
}

func TestVerifyES256Valid(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	actor, err := v.Verify(context.Background(), signES(t, key, "ec1", baseClaims(iss.url())))
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if actor.Atespace != "vela-runtime" || actor.Name != "alice" || actor.UID != "uid-alice" {
		t.Fatalf("actor = %+v", actor)
	}
}

func TestVerifyRS256Valid(t *testing.T) {
	key, entry := rsaKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	if _, err := v.Verify(context.Background(), signRS(t, key, "rsa1", baseClaims(iss.url()))); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestVerifyStringAudience(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["aud"] = "vela-obo"
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err != nil {
		t.Fatalf("Verify(string aud): %v", err)
	}
}

func TestVerifyWrongAudience(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["aud"] = jwt.ClaimStrings{"vela-memory"}
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(wrong aud) = nil, want error")
	}
}

func TestVerifyWrongIssuer(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims("https://evil.example")
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(wrong iss) = nil, want error")
	}
}

func TestVerifyAtespaceNotAllowed(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["sub"] = "actor/other-space/alice"
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(non-allowlisted atespace) = nil, want error")
	}
}

func TestVerifyExpired(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["exp"] = jwt.NewNumericDate(time.Now().Add(-time.Minute))
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(expired) = nil, want error")
	}
}

func TestVerifyNotYetValid(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["nbf"] = jwt.NewNumericDate(time.Now().Add(time.Minute))
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(nbf future) = nil, want error")
	}
}

func TestVerifyTampered(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	tok := signES(t, key, "ec1", baseClaims(iss.url()))
	tok = tok[:len(tok)-3] + "abc"
	if _, err := v.Verify(context.Background(), tok); err == nil {
		t.Fatal("Verify(tampered) = nil, want error")
	}
}

func TestVerifyRejectsHMAC(t *testing.T) {
	iss := newFakeIssuer(t, jwksJSON())
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, baseClaims(iss.url()))
	s, err := tok.SignedString([]byte("insecure-hmac-secret"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(context.Background(), s); err == nil {
		t.Fatal("Verify(HS256) = nil, want error")
	}
}

func TestVerifyUnknownKidFails(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	// signed with a kid that does not exist in the served JWKS
	if _, err := v.Verify(context.Background(), signES(t, key, "missing-kid", baseClaims(iss.url()))); err == nil {
		t.Fatal("Verify(unknown kid) = nil, want error")
	}
}

func TestVerifyKeyRotationRefresh(t *testing.T) {
	key1, e1 := ecKey(t)
	key2, e2 := ecKey(t)
	e2.Kid = "ec2"
	iss := newFakeIssuer(t, jwksJSON(e1))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	// First call caches ec1.
	if _, err := v.Verify(context.Background(), signES(t, key1, "ec1", baseClaims(iss.url()))); err != nil {
		t.Fatalf("first Verify: %v", err)
	}
	// Rotate: serve both keys; a token signed with the new kid must trigger a
	// refresh-on-unknown-kid and then verify.
	iss.setJWKS(jwksJSON(e1, e2))
	claims := baseClaims(iss.url())
	// use actorName unique to avoid any staleness confusion
	if _, err := v.Verify(context.Background(), signES(t, key2, "ec2", claims)); err != nil {
		t.Fatalf("Verify after rotation: %v", err)
	}
}

func TestVerifyActorClaimMismatch(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	claims := baseClaims(iss.url())
	claims["actor.ate.dev"] = map[string]any{"atespace": "vela-runtime", "actorName": "bob", "actorUID": "uid-alice"}
	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", claims)); err == nil {
		t.Fatal("Verify(mismatched actor claim) = nil, want error")
	}
}
