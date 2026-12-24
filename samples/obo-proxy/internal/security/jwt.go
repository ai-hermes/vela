package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Actor is the verified identity extracted from the gateway-injected Actor JWT.
type Actor struct {
	Atespace string
	Name     string
	UID      string
}

// Sentinel errors for JWT verification, mapped to distinct outcomes.
var (
	ErrTokenSignature    = errors.New("token signature invalid")
	ErrBadIssuer         = errors.New("unexpected issuer")
	ErrBadAudience       = errors.New("unexpected audience")
	ErrBadSubject        = errors.New("invalid actor subject")
	ErrAtespaceForbidden = errors.New("atespace not allowed")
	ErrBadActorClaim     = errors.New("invalid actor.ate.dev claim")
	// ErrJWKSUnavailable marks issuer/JWKS infrastructure failures (discovery
	// or JWKS fetch failures, throttling/backoff with no successful refresh)
	// as opposed to token validation failures. Callers map it to 503, not 400.
	ErrJWKSUnavailable = errors.New("JWKS unavailable")
)

func jwksUnavailable(err error) error {
	if err == nil {
		return ErrJWKSUnavailable
	}
	return fmt.Errorf("%w: %w", ErrJWKSUnavailable, err)
}

const (
	defaultUnknownKidRefresh = 5 * time.Second
	defaultFailureBackoff    = time.Second
	maxFailureBackoff        = 30 * time.Second
)

// Verifier validates bearer JWTs produced by the Substrate egress gateway.
type Verifier struct {
	audience string
	atespace map[string]bool
	jwks     *JWKSFetcher
}

// JWKSFetcher performs OIDC discovery and caches the signing keys, refreshing on
// a TTL, on an unknown kid (throttled), or when explicitly requested. Network
// I/O happens outside the lock and concurrent refreshes are collapsed; failures
// use a bounded backoff while keeping previously fetched keys usable.
type JWKSFetcher struct {
	client    *http.Client
	issuer    string
	ttl       time.Duration
	bodyLimit int64

	minUnknownKidRefresh time.Duration
	failureBackoffBase   time.Duration
	failureBackoffMax    time.Duration

	mu                    sync.Mutex
	keys                  map[string]any // kid -> *ecdsa.PublicKey
	fetched               time.Time
	lastUnknownKidRefresh time.Time
	backoffUntil          time.Time
	backoffNext           time.Duration
	lastErr               error
	inflight              *jwksRefreshCall
}

type jwksRefreshCall struct {
	done chan struct{}
	keys map[string]any
	err  error
}

// NewJWKSFetcher builds a fetcher for issuer. client is expected to be the
// operator-trusted https client (timeout, no proxy, no redirect). bodyLimit
// caps discovery/JWKS responses.
func NewJWKSFetcher(client *http.Client, issuer string, ttl time.Duration, bodyLimit int64) *JWKSFetcher {
	if bodyLimit <= 0 {
		bodyLimit = 1 << 20 // 1 MiB
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &JWKSFetcher{
		client:               client,
		issuer:               strings.TrimRight(issuer, "/"),
		ttl:                  ttl,
		bodyLimit:            bodyLimit,
		minUnknownKidRefresh: defaultUnknownKidRefresh,
		failureBackoffBase:   defaultFailureBackoff,
		failureBackoffMax:    maxFailureBackoff,
	}
}

// NewVerifier builds a JWT verifier for the configured expected audience and
// atespace allowlist.
func NewVerifier(fetcher *JWKSFetcher, audience string, atespaceAllowlist []string) *Verifier {
	allow := make(map[string]bool, len(atespaceAllowlist))
	for _, a := range atespaceAllowlist {
		if a = strings.TrimSpace(a); a != "" {
			allow[a] = true
		}
	}
	return &Verifier{audience: audience, atespace: allow, jwks: fetcher}
}

// Verify parses and validates the token, returning the verified Actor identity.
// It accepts only ES256 signatures and enforces iss/exp/nbf/aud/sub/atespace
// before returning.
func (v *Verifier) Verify(ctx context.Context, tokenStr string) (Actor, error) {
	keys, err := v.jwks.Keys(ctx)
	if err != nil {
		return Actor{}, err
	}
	tok, err := parseToken(tokenStr, keys)
	if err != nil {
		// A missing kid may simply mean the IdP rotated keys; refresh once
		// (throttled) and retry before giving up.
		var mke *missingKeyError
		if errors.As(err, &mke) {
			keys2, rerr := v.jwks.RefreshKeys(ctx)
			if rerr != nil {
				return Actor{}, rerr
			}
			tok, err = parseToken(tokenStr, keys2)
		}
		if err != nil {
			return Actor{}, err
		}
	}
	claims, ok := tok.Claims.(jwt.MapClaims)
	if !ok {
		return Actor{}, ErrTokenSignature
	}
	return v.extract(claims)
}

func parseToken(tokenStr string, keys map[string]any) (*jwt.Token, error) {
	keyFunc := func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		key, ok := keys[kid]
		if !ok {
			return nil, &missingKeyError{kid: kid}
		}
		return key, nil
	}
	return jwt.ParseWithClaims(tokenStr, jwt.MapClaims{}, keyFunc,
		jwt.WithValidMethods([]string{"ES256"}),
		jwt.WithExpirationRequired(),
	)
}

type missingKeyError struct{ kid string }

func (e *missingKeyError) Error() string { return fmt.Sprintf("unknown signing key %q", e.kid) }

func audienceContains(aud any, want string) bool {
	switch a := aud.(type) {
	case string:
		return a == want
	case []any:
		for _, v := range a {
			if s, ok := v.(string); ok && s == want {
				return true
			}
		}
	case []string:
		for _, s := range a {
			if s == want {
				return true
			}
		}
	}
	return false
}

// extract applies the claim-level rules beyond signature validity.
func (v *Verifier) extract(claims jwt.MapClaims) (Actor, error) {
	if iss, _ := claims["iss"].(string); iss != v.jwks.issuer {
		return Actor{}, ErrBadIssuer
	}
	if !audienceContains(claims["aud"], v.audience) {
		return Actor{}, ErrBadAudience
	}
	sub, _ := claims["sub"].(string)
	parts := strings.Split(sub, "/")
	if len(parts) != 3 || parts[0] != "actor" || parts[1] == "" || parts[2] == "" {
		return Actor{}, ErrBadSubject
	}
	atespace, name := parts[1], parts[2]
	if !v.atespace[atespace] {
		return Actor{}, ErrAtespaceForbidden
	}
	ad, ok := claims["actor.ate.dev"].(map[string]any)
	if !ok {
		return Actor{}, ErrBadActorClaim
	}
	adAtespace, _ := ad["atespace"].(string)
	adName, _ := ad["actorName"].(string)
	adUID, _ := ad["actorUID"].(string)
	if adAtespace != atespace || adName != name || adUID == "" {
		return Actor{}, ErrBadActorClaim
	}
	return Actor{Atespace: atespace, Name: name, UID: adUID}, nil
}

// Keys returns the currently cached key set, fetching if empty or stale.
// Existing keys remain usable during a refresh or refresh failure; a concurrent
// refresh never blocks requests that can be served from cached keys.
func (f *JWKSFetcher) Keys(ctx context.Context) (map[string]any, error) {
	f.mu.Lock()
	now := time.Now()
	keys := cloneKeys(f.keys)
	hasKeys := len(f.keys) > 0
	stale := !hasKeys || now.Sub(f.fetched) > f.ttl
	if !stale {
		f.mu.Unlock()
		return keys, nil
	}
	if now.Before(f.backoffUntil) {
		if hasKeys {
			f.mu.Unlock()
			return keys, nil
		}
		err := f.lastErr
		f.mu.Unlock()
		if err == nil {
			err = errors.New("JWKS unavailable")
		}
		return nil, jwksUnavailable(err)
	}
	if f.inflight != nil && hasKeys {
		// Serve stale keys while another goroutine refreshes.
		f.mu.Unlock()
		return keys, nil
	}
	f.mu.Unlock()

	_, err := f.refreshShared(ctx)

	f.mu.Lock()
	keys = cloneKeys(f.keys)
	hasKeys = len(f.keys) > 0
	f.mu.Unlock()
	if err != nil {
		if hasKeys {
			return keys, nil
		}
		return nil, jwksUnavailable(err)
	}
	if !hasKeys {
		return nil, jwksUnavailable(errors.New("JWKS contained no usable keys"))
	}
	return keys, nil
}

// RefreshKeys attempts a throttled refresh (used on unknown kid) and returns
// the available keys. Unknown-kid refreshes are rate limited and failure
// backoff is respected so an attacker cannot trigger a discovery/JWKS storm.
func (f *JWKSFetcher) RefreshKeys(ctx context.Context) (map[string]any, error) {
	now := time.Now()
	f.mu.Lock()
	if now.Before(f.backoffUntil) {
		err := f.lastErr
		f.mu.Unlock()
		if err == nil {
			err = errors.New("JWKS refresh backoff")
		}
		return nil, jwksUnavailable(err)
	}
	if !f.lastUnknownKidRefresh.IsZero() && now.Sub(f.lastUnknownKidRefresh) < f.minUnknownKidRefresh {
		f.mu.Unlock()
		return nil, jwksUnavailable(errors.New("JWKS refresh throttled"))
	}
	f.lastUnknownKidRefresh = now
	f.mu.Unlock()

	_, err := f.refreshShared(ctx)

	f.mu.Lock()
	keys := cloneKeys(f.keys)
	hasKeys := len(f.keys) > 0
	f.mu.Unlock()
	if err != nil {
		return nil, jwksUnavailable(err)
	}
	if !hasKeys {
		return nil, jwksUnavailable(errors.New("JWKS contained no usable keys"))
	}
	return keys, nil
}

func cloneKeys(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// refreshShared collapses concurrent refreshes into one network fetch. The
// mutex is never held during discovery/JWKS I/O.
func (f *JWKSFetcher) refreshShared(ctx context.Context) (map[string]any, error) {
	f.mu.Lock()
	if call := f.inflight; call != nil {
		done := call.done
		f.mu.Unlock()
		select {
		case <-done:
			return call.keys, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &jwksRefreshCall{done: make(chan struct{})}
	f.inflight = call
	f.mu.Unlock()

	// A shared refresh must not be tied to the first caller's request context:
	// a client disconnect during cold start must not abort the refresh or put
	// the fetcher into failure backoff for other callers. Bound the detached
	// refresh with the HTTP client's timeout (or a conservative default).
	refreshTimeout := f.client.Timeout
	if refreshTimeout <= 0 {
		refreshTimeout = 10 * time.Second
	}
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), refreshTimeout)
	keys, err := f.doRefresh(refreshCtx)
	cancel()

	f.mu.Lock()
	now := time.Now()
	if err == nil {
		f.keys = keys
		f.fetched = now
		f.backoffUntil = time.Time{}
		f.backoffNext = 0
		f.lastErr = nil
	} else {
		f.lastErr = err
		if f.failureBackoffBase <= 0 {
			f.failureBackoffBase = defaultFailureBackoff
		}
		if f.failureBackoffMax <= 0 {
			f.failureBackoffMax = maxFailureBackoff
		}
		if f.backoffNext <= 0 {
			f.backoffNext = f.failureBackoffBase
		} else {
			f.backoffNext *= 2
			if f.backoffNext > f.failureBackoffMax {
				f.backoffNext = f.failureBackoffMax
			}
		}
		f.backoffUntil = now.Add(f.backoffNext)
	}
	call.keys = keys
	call.err = err
	f.inflight = nil
	close(call.done)
	f.mu.Unlock()
	return keys, err
}

func (f *JWKSFetcher) doRefresh(ctx context.Context) (map[string]any, error) {
	jwksURI, err := f.discover(ctx)
	if err != nil {
		return nil, err
	}
	keys, err := f.fetchKeys(ctx, jwksURI)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("JWKS contained no usable keys")
	}
	return keys, nil
}

func (f *JWKSFetcher) discover(ctx context.Context) (string, error) {
	u := f.issuer + "/.well-known/openid-configuration"
	body, err := f.get(ctx, u)
	if err != nil {
		return "", err
	}
	var doc struct {
		JwksURI string `json:"jwks_uri"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return "", err
	}
	if doc.JwksURI == "" {
		return "", fmt.Errorf("issuer discovery returned no jwks_uri")
	}
	return doc.JwksURI, nil
}

func (f *JWKSFetcher) fetchKeys(ctx context.Context, jwksURI string) (map[string]any, error) {
	body, err := f.get(ctx, jwksURI)
	if err != nil {
		return nil, err
	}
	var set struct {
		Keys []jwksKey `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, err
	}
	keys := make(map[string]any, len(set.Keys))
	for _, k := range set.Keys {
		if k.Kid == "" {
			continue
		}
		key, err := k.publicKey()
		if err != nil {
			continue
		}
		keys[k.Kid] = key
	}
	return keys, nil
}

func (f *JWKSFetcher) get(ctx context.Context, u string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("JWKS fetch %s: status %d", u, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, f.bodyLimit))
}

type jwksKey struct {
	Kid string `json:"kid"`
	Kty string `json:"kty"`
	N   string `json:"n"`
	E   string `json:"e"`
	X   string `json:"x"`
	Y   string `json:"y"`
	Crv string `json:"crv"`
}

func (k jwksKey) publicKey() (any, error) {
	if k.Kty != "EC" {
		return nil, fmt.Errorf("unsupported key type %q", k.Kty)
	}
	if k.Crv != "P-256" {
		return nil, fmt.Errorf("unsupported EC curve %q", k.Crv)
	}
	xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
	if err != nil {
		return nil, err
	}
	yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
	if err != nil {
		return nil, err
	}
	return &ecdsa.PublicKey{
		Curve: elliptic.P256(),
		X:     new(big.Int).SetBytes(xBytes),
		Y:     new(big.Int).SetBytes(yBytes),
	}, nil
}
