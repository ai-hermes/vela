package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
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

	mu          sync.Mutex
	pub         string // JWKS JSON currently served
	fail        bool
	discoveries int
	jwksFetches int
	blockJWKS   <-chan struct{}
}

func newFakeIssuer(t *testing.T, initial string) *fakeIssuer {
	t.Helper()
	f := &fakeIssuer{pub: initial}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.discoveries++
		fail := f.fail
		f.mu.Unlock()
		if fail {
			http.Error(w, "issuer unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"issuer":%q,"jwks_uri":%q}`, "http://"+r.Host, "http://"+r.Host+"/jwks")
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.jwksFetches++
		pub := f.pub
		fail := f.fail
		block := f.blockJWKS
		f.mu.Unlock()
		if block != nil {
			<-block
		}
		if fail {
			http.Error(w, "jwks unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(pub))
	})
	f.srv = httptest.NewServer(mux)
	return f
}

func (f *fakeIssuer) setJWKS(j string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pub = j
}

func (f *fakeIssuer) setFail(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = v
}

func (f *fakeIssuer) setBlock(ch <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blockJWKS = ch
}

func (f *fakeIssuer) counts() (discoveries, jwksFetches int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.discoveries, f.jwksFetches
}

func (f *fakeIssuer) url() string { return f.srv.URL }

type jwksEntry struct {
	Kid string `json:"kid"`
	Kty string `json:"kty"`
	Alg string `json:"alg,omitempty"`
	Use string `json:"use,omitempty"`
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
	if _, err := v.Verify(context.Background(), signES(t, key2, "ec2", claims)); err != nil {
		t.Fatalf("Verify after rotation: %v", err)
	}
}

func TestVerifyUnknownKidRefreshStormBounded(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	if _, err := v.Verify(context.Background(), signES(t, key, "ec1", baseClaims(iss.url()))); err != nil {
		t.Fatalf("initial Verify: %v", err)
	}
	initialD, initialJ := iss.counts()
	if initialD != 1 || initialJ != 1 {
		t.Fatalf("initial fetches = %d/%d, want 1/1", initialD, initialJ)
	}

	// A storm of unknown-kid tokens (concurrent and sequential) must trigger
	// at most one throttled discovery/JWKS refresh.
	badToken := signES(t, key, "attacker-kid", baseClaims(iss.url()))
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := v.Verify(context.Background(), badToken); err == nil {
				t.Error("unknown kid verified unexpectedly")
			}
		}()
	}
	wg.Wait()
	for i := 0; i < 20; i++ {
		if _, err := v.Verify(context.Background(), badToken); err == nil {
			t.Fatal("unknown kid verified unexpectedly")
		}
	}
	d, j := iss.counts()
	if d != initialD+1 || j != initialJ+1 {
		t.Fatalf("fetches after storm = %d/%d, want %d/%d (bounded refresh)", d, j, initialD+1, initialJ+1)
	}
}

func TestVerifyConcurrentNotBlockedBySlowRefresh(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	validToken := signES(t, key, "ec1", baseClaims(iss.url()))
	if _, err := v.Verify(context.Background(), validToken); err != nil {
		t.Fatalf("initial Verify: %v", err)
	}
	gate := make(chan struct{})
	iss.setBlock(gate)
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()

	unknownDone := make(chan struct{})
	go func() {
		defer close(unknownDone)
		_, _ = v.Verify(context.Background(), signES(t, key, "new-kid", baseClaims(iss.url())))
	}()

	// Wait until the unknown-kid refresh is blocked in the JWKS handler.
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, j := iss.counts()
		if j >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("refresh did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	done := make(chan error, 1)
	go func() {
		_, err := v.Verify(context.Background(), validToken)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("valid Verify during slow refresh: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("valid Verify was blocked by slow JWKS refresh")
	}
	unblock()
	select {
	case <-unknownDone:
	case <-time.After(2 * time.Second):
		t.Fatal("unknown-kid Verify did not finish after unblock")
	}
}

func TestVerifyFailedRefreshBackoffKeepsOldKeys(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())

	validToken := signES(t, key, "ec1", baseClaims(iss.url()))
	if _, err := v.Verify(context.Background(), validToken); err != nil {
		t.Fatalf("initial Verify: %v", err)
	}
	iss.setFail(true)
	// Expire the TTL so the next call attempts a refresh (and fails).
	v.jwks.mu.Lock()
	v.jwks.fetched = time.Now().Add(-2 * time.Minute)
	v.jwks.mu.Unlock()

	if _, err := v.Verify(context.Background(), validToken); err != nil {
		t.Fatalf("Verify with failed refresh should use old keys: %v", err)
	}
	d, j := iss.counts()
	if d != 2 || j != 1 {
		t.Fatalf("fetches after failed refresh = %d/%d, want 2/1", d, j)
	}
	// Repeated verification must not retry during failure backoff.
	for i := 0; i < 10; i++ {
		if _, err := v.Verify(context.Background(), validToken); err != nil {
			t.Fatalf("Verify during backoff: %v", err)
		}
	}
	d2, j2 := iss.counts()
	if d2 != d || j2 != j {
		t.Fatalf("backoff did not suppress refreshes: %d/%d -> %d/%d", d, j, d2, j2)
	}
	// Unknown kid during backoff also must not trigger a fetch storm.
	bad := signES(t, key, "other-kid", baseClaims(iss.url()))
	for i := 0; i < 5; i++ {
		if _, err := v.Verify(context.Background(), bad); err == nil {
			t.Fatal("unknown kid verified during failed refresh")
		}
	}
	d3, j3 := iss.counts()
	if d3 != d2 || j3 != j2 {
		t.Fatalf("unknown-kid refresh ignored backoff: %d/%d -> %d/%d", d2, j2, d3, j3)
	}
}

func TestVerifyJWKSUnavailableWrapsSentinel(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	iss.setFail(true)
	token := signES(t, key, "ec1", baseClaims(iss.url()))
	if _, err := v.Verify(context.Background(), token); !errors.Is(err, ErrJWKSUnavailable) {
		t.Fatalf("Verify error = %v, want ErrJWKSUnavailable", err)
	}
}

func TestVerifyColdStartCancelDoesNotPoisonSharedRefresh(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	gate := make(chan struct{})
	iss.setBlock(gate)
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()

	f := NewJWKSFetcher(&http.Client{Timeout: 5 * time.Second}, iss.url(), time.Minute, 1<<20)
	v := NewVerifier(f, "vela-obo", []string{"vela-runtime"})
	token := signES(t, key, "ec1", baseClaims(iss.url()))

	ctx1, cancel1 := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := v.Verify(ctx1, token)
		firstDone <- err
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		_, j := iss.counts()
		if j >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("cold-start JWKS refresh did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The first caller disconnects while the shared cold-start refresh is in flight.
	cancel1()
	secondDone := make(chan error, 1)
	go func() {
		_, err := v.Verify(context.Background(), token)
		secondDone <- err
	}()

	unblock()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second caller failed after first caller canceled: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second caller did not complete")
	}
	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("first caller goroutine did not finish")
	}

	d, j := iss.counts()
	if d != 1 || j != 1 {
		t.Fatalf("fetches after canceled cold start = %d/%d, want 1/1 (no backoff retry)", d, j)
	}
	if _, err := v.Verify(context.Background(), token); err != nil {
		t.Fatalf("subsequent Verify: %v", err)
	}
	d2, j2 := iss.counts()
	if d2 != d || j2 != j {
		t.Fatalf("unexpected refetch after canceled cold start: %d/%d -> %d/%d", d, j, d2, j2)
	}
}

func TestVerifyThrottledUnknownKidRefreshIsInfrastructureError(t *testing.T) {
	key, entry := ecKey(t)
	iss := newFakeIssuer(t, jwksJSON(entry))
	defer iss.srv.Close()
	v := mustVerifier(t, iss.url())
	valid := signES(t, key, "ec1", baseClaims(iss.url()))
	if _, err := v.Verify(context.Background(), valid); err != nil {
		t.Fatalf("initial Verify: %v", err)
	}
	bad := signES(t, key, "missing-kid", baseClaims(iss.url()))
	// First unknown kid performs one refresh and then fails token validation.
	if _, err := v.Verify(context.Background(), bad); err == nil || errors.Is(err, ErrJWKSUnavailable) {
		t.Fatalf("first unknown kid error = %v, want token validation error", err)
	}
	discoveries, fetches := iss.counts()
	// A refresh prevented by the throttle window is an issuer/JWKS error even
	// though the previously fetched key remains cached.
	if _, err := v.Verify(context.Background(), bad); !errors.Is(err, ErrJWKSUnavailable) {
		t.Fatalf("throttled unknown kid error = %v, want ErrJWKSUnavailable", err)
	}
	// Cached known keys remain usable while the unknown-kid refresh is throttled.
	if _, err := v.Verify(context.Background(), valid); err != nil {
		t.Fatalf("known key after throttled refresh: %v", err)
	}
	afterDiscoveries, afterFetches := iss.counts()
	if afterDiscoveries != discoveries || afterFetches != fetches {
		t.Fatalf("throttled verification fetched JWKS: %d/%d -> %d/%d",
			discoveries, fetches, afterDiscoveries, afterFetches)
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
