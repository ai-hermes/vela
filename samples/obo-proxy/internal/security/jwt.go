package security

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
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
)

// Verifier validates bearer JWTs produced by the Substrate egress gateway.
type Verifier struct {
	audience string
	atespace map[string]bool
	jwks     *JWKSFetcher
}

// JWKSFetcher performs OIDC discovery and caches the signing keys, refreshing on
// a TTL or when an unknown kid is received.
type JWKSFetcher struct {
	client    *http.Client
	issuer    string
	ttl       time.Duration
	bodyLimit int64

	mu      sync.Mutex
	keys    map[string]any // kid -> *ecdsa.PublicKey | *rsa.PublicKey
	fetched time.Time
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
		client:    client,
		issuer:    strings.TrimRight(issuer, "/"),
		ttl:       ttl,
		bodyLimit: bodyLimit,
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
// It rejects everything but ES256/RS256 signatures and enforces iss/exp/nbf/
// aud/sub/atespace before returning.
func (v *Verifier) Verify(ctx context.Context, tokenStr string) (Actor, error) {
	keys, err := v.jwks.Keys(ctx)
	if err != nil {
		return Actor{}, err
	}
	tok, err := parseToken(tokenStr, keys)
	if err != nil {
		// A missing kid may simply mean the IdP rotated keys; refresh once and
		// retry before giving up.
		var mke *missingKeyError
		if errors.As(err, &mke) {
			if keys2, rerr := v.jwks.RefreshKeys(ctx); rerr == nil {
				tok, err = parseToken(tokenStr, keys2)
			}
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
		jwt.WithValidMethods([]string{"ES256", "RS256"}),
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
func (f *JWKSFetcher) Keys(ctx context.Context) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.keys) == 0 || time.Since(f.fetched) > f.ttl {
		if err := f.refreshLocked(ctx); err != nil {
			if len(f.keys) == 0 {
				return nil, err
			}
			return cloneKeys(f.keys), nil // stale keys are still usable
		}
	}
	return cloneKeys(f.keys), nil
}

// RefreshKeys forces a re-fetch of the keys and returns the result.
func (f *JWKSFetcher) RefreshKeys(ctx context.Context) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.refreshLocked(ctx); err != nil {
		if len(f.keys) == 0 {
			return nil, err
		}
		return cloneKeys(f.keys), nil
	}
	return cloneKeys(f.keys), nil
}

func cloneKeys(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (f *JWKSFetcher) refreshLocked(ctx context.Context) error {
	jwksURI, err := f.discover(ctx)
	if err != nil {
		return err
	}
	keys, err := f.fetchKeys(ctx, jwksURI)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return fmt.Errorf("JWKS contained no usable keys")
	}
	f.keys = keys
	f.fetched = time.Now()
	return nil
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
	switch k.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(nBytes)
		e := new(big.Int).SetBytes(eBytes)
		if !e.IsInt64() {
			return nil, fmt.Errorf("RSA exponent too large")
		}
		return &rsa.PublicKey{N: n, E: int(e.Int64())}, nil
	case "EC":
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
	default:
		return nil, fmt.Errorf("unsupported key type %q", k.Kty)
	}
}
