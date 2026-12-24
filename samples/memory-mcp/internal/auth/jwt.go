// Package auth verifies Vela Actor JWTs (OIDC discovery + JWKS) and resolves
// them to a tenant/agent/aggregate scope via the control-plane actor binding
// lookup endpoint.
package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// ErrInvalidToken is returned for any JWT verification or claim failure.
var ErrInvalidToken = errors.New("invalid actor token")

// ErrNoBinding is returned when the control plane has no binding for the
// verified actor (HTTP 404 from the lookup endpoint).
var ErrNoBinding = errors.New("actor binding not found")

// UnavailableError marks a dependency (OIDC provider, control plane, storage)
// as unavailable. Callers must fail closed with HTTP 503.
type UnavailableError struct {
	Component string
	Err       error
}

func (e *UnavailableError) Error() string {
	if e.Err == nil {
		return e.Component + " unavailable"
	}
	return e.Component + " unavailable: " + e.Err.Error()
}

func (e *UnavailableError) Unwrap() error { return e.Err }

// IsUnavailable reports whether err should be mapped to HTTP 503.
func IsUnavailable(err error) bool {
	var u *UnavailableError
	return errors.As(err, &u)
}

// Principal is the verified Actor identity extracted from a JWT.
type Principal struct {
	AteSpace  string
	ActorName string
	ActorUID  string
}

// TokenVerifier verifies the bearer token and returns the Actor principal.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (Principal, error)
}

// Binding is the control-plane actor binding lookup response.
type Binding struct {
	TenantID    string `json:"tenantId"`
	AgentID     string `json:"agentId"`
	Isolation   string `json:"isolation"`
	AggregateID string `json:"aggregateId,omitempty"`
	Generation  *int64 `json:"generation,omitempty"`
}

const (
	IsolationShared    = "shared"
	IsolationDedicated = "dedicated"
)

// BindingResolver resolves a verified actor to its control-plane binding.
type BindingResolver interface {
	Lookup(ctx context.Context, atespace, name, uid string) (Binding, error)
}

// VerifierConfig configures the OIDC/JWKS verifier.
type VerifierConfig struct {
	Issuer             string
	Audience           string
	AllowedAtespaces   []string
	HTTPClient         *http.Client
	Now                func() time.Time
	MinRefreshInterval time.Duration
}

type discoveryDoc struct {
	Issuer  string `json:"issuer"`
	JWKSURI string `json:"jwks_uri"`
}

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type jwkSet struct {
	Keys []jwk `json:"keys"`
}

type verificationKey struct {
	alg string
	pub crypto.PublicKey
}

// JWTVerifier verifies Actor JWTs using OIDC discovery and a cached JWKS.
type JWTVerifier struct {
	issuer             string
	audience           string
	allowedAtespaces   map[string]struct{}
	client             *http.Client
	now                func() time.Time
	minRefreshInterval time.Duration

	fetchMu sync.Mutex
	mu      sync.RWMutex
	doc     *discoveryDoc
	keys    []verificationKey
	byKid   map[string][]verificationKey
	fetched time.Time
	lastTry time.Time
}

// NewVerifier creates a verifier. It does not perform network I/O.
func NewVerifier(cfg VerifierConfig) (*JWTVerifier, error) {
	issuer := strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	if issuer == "" {
		return nil, errors.New("oidc issuer is required")
	}
	if cfg.Audience == "" {
		return nil, errors.New("oidc audience is required")
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedAtespaces))
	for _, v := range cfg.AllowedAtespaces {
		v = strings.TrimSpace(v)
		if v != "" {
			allowed[v] = struct{}{}
		}
	}
	if len(allowed) == 0 {
		return nil, errors.New("at least one allowed atespace is required")
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	minRefresh := cfg.MinRefreshInterval
	if minRefresh == 0 {
		minRefresh = 5 * time.Second
	}
	return &JWTVerifier{
		issuer:             issuer,
		audience:           cfg.Audience,
		allowedAtespaces:   allowed,
		client:             client,
		now:                nowFn,
		minRefreshInterval: minRefresh,
		byKid:              make(map[string][]verificationKey),
	}, nil
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type actorClaim struct {
	Atespace  string `json:"atespace"`
	ActorName string `json:"actorName"`
	ActorUID  string `json:"actorUID"`
}

type jwtClaims struct {
	Iss   string          `json:"iss"`
	Sub   string          `json:"sub"`
	Aud   json.RawMessage `json:"aud"`
	Exp   *float64        `json:"exp"`
	Nbf   *float64        `json:"nbf"`
	Actor *actorClaim     `json:"actor.ate.dev"`
}

func decodeSegment(seg string, dst any) error {
	b, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, dst); err != nil {
		return err
	}
	return nil
}

// Verify validates the token signature and claims and returns the Principal.
func (v *JWTVerifier) Verify(ctx context.Context, token string) (Principal, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Principal{}, fmt.Errorf("%w: malformed jwt", ErrInvalidToken)
	}
	var hdr jwtHeader
	if err := decodeSegment(parts[0], &hdr); err != nil {
		return Principal{}, fmt.Errorf("%w: bad header", ErrInvalidToken)
	}
	if hdr.Alg != "ES256" && hdr.Alg != "RS256" {
		return Principal{}, fmt.Errorf("%w: unsupported alg", ErrInvalidToken)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, fmt.Errorf("%w: bad signature encoding", ErrInvalidToken)
	}
	keys, err := v.keysFor(ctx, hdr.Alg, hdr.Kid)
	if err != nil {
		return Principal{}, err
	}
	signingInput := parts[0] + "." + parts[1]
	if !verifySignature(hdr.Alg, keys, []byte(signingInput), sig) {
		return Principal{}, fmt.Errorf("%w: signature mismatch", ErrInvalidToken)
	}

	var claims jwtClaims
	if err := decodeSegment(parts[1], &claims); err != nil {
		return Principal{}, fmt.Errorf("%w: bad claims", ErrInvalidToken)
	}
	if claims.Iss != v.issuer {
		return Principal{}, fmt.Errorf("%w: issuer mismatch", ErrInvalidToken)
	}
	if !audienceContains(claims.Aud, v.audience) {
		return Principal{}, fmt.Errorf("%w: audience mismatch", ErrInvalidToken)
	}
	if claims.Exp == nil {
		return Principal{}, fmt.Errorf("%w: missing exp", ErrInvalidToken)
	}
	now := v.now()
	nowF := float64(now.UnixNano()) / 1e9
	if nowF >= *claims.Exp {
		return Principal{}, fmt.Errorf("%w: token expired", ErrInvalidToken)
	}
	if claims.Nbf != nil && nowF < *claims.Nbf {
		return Principal{}, fmt.Errorf("%w: token not yet valid", ErrInvalidToken)
	}
	subParts := strings.Split(claims.Sub, "/")
	if len(subParts) != 3 || subParts[0] != "actor" || subParts[1] == "" || subParts[2] == "" {
		return Principal{}, fmt.Errorf("%w: bad subject", ErrInvalidToken)
	}
	if claims.Actor == nil || claims.Actor.Atespace == "" || claims.Actor.ActorName == "" || claims.Actor.ActorUID == "" {
		return Principal{}, fmt.Errorf("%w: missing actor claim", ErrInvalidToken)
	}
	if claims.Actor.Atespace != subParts[1] || claims.Actor.ActorName != subParts[2] {
		return Principal{}, fmt.Errorf("%w: actor claim mismatch", ErrInvalidToken)
	}
	if _, ok := v.allowedAtespaces[claims.Actor.Atespace]; !ok {
		return Principal{}, fmt.Errorf("%w: atespace not allowed", ErrInvalidToken)
	}
	return Principal{
		AteSpace:  claims.Actor.Atespace,
		ActorName: claims.Actor.ActorName,
		ActorUID:  claims.Actor.ActorUID,
	}, nil
}

func audienceContains(raw json.RawMessage, want string) bool {
	if len(raw) == 0 {
		return false
	}
	var single string
	if err := json.Unmarshal(raw, &single); err == nil {
		return single == want
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		for _, a := range list {
			if a == want {
				return true
			}
		}
	}
	return false
}

func verifySignature(alg string, keys []verificationKey, signingInput, sig []byte) bool {
	digest := sha256.Sum256(signingInput)
	for _, k := range keys {
		if k.alg != "" && k.alg != alg {
			continue
		}
		switch alg {
		case "ES256":
			pub, ok := k.pub.(*ecdsa.PublicKey)
			if !ok || len(sig) != 64 {
				continue
			}
			r := new(big.Int).SetBytes(sig[:32])
			s := new(big.Int).SetBytes(sig[32:])
			if ecdsa.Verify(pub, digest[:], r, s) {
				return true
			}
		case "RS256":
			pub, ok := k.pub.(*rsa.PublicKey)
			if !ok {
				continue
			}
			if rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig) == nil {
				return true
			}
		}
	}
	return false
}

func (v *JWTVerifier) keysFor(ctx context.Context, alg, kid string) ([]verificationKey, error) {
	if err := v.ensureDiscovery(ctx); err != nil {
		return nil, &UnavailableError{Component: "oidc", Err: err}
	}
	if keys := v.lookupCached(alg, kid); len(keys) > 0 {
		return keys, nil
	}
	// Unknown kid: refresh JWKS, respecting a small cooldown to bound fetch rate.
	if err := v.refreshJWKS(ctx, false); err != nil {
		return nil, &UnavailableError{Component: "oidc", Err: err}
	}
	if keys := v.lookupCached(alg, kid); len(keys) > 0 {
		return keys, nil
	}
	return nil, fmt.Errorf("%w: unknown signing key", ErrInvalidToken)
}

func (v *JWTVerifier) lookupCached(alg, kid string) []verificationKey {
	v.mu.RLock()
	defer v.mu.RUnlock()
	var candidates []verificationKey
	if kid != "" {
		candidates = v.byKid[kid]
	} else {
		candidates = v.keys
	}
	out := make([]verificationKey, 0, len(candidates))
	for _, k := range candidates {
		if k.alg == "" || k.alg == alg {
			out = append(out, k)
		}
	}
	return out
}

func (v *JWTVerifier) ensureDiscovery(ctx context.Context) error {
	v.mu.RLock()
	ok := v.doc != nil
	v.mu.RUnlock()
	if ok {
		return nil
	}
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	return v.ensureDiscoveryLocked(ctx)
}

func (v *JWTVerifier) ensureDiscoveryLocked(ctx context.Context) error {
	v.mu.RLock()
	ok := v.doc != nil
	v.mu.RUnlock()
	if ok {
		return nil
	}
	var doc discoveryDoc
	discoveryURL := v.issuer + "/.well-known/openid-configuration"
	if err := v.getJSON(ctx, discoveryURL, &doc); err != nil {
		return fmt.Errorf("fetch oidc discovery: %w", err)
	}
	if strings.TrimRight(doc.Issuer, "/") != v.issuer {
		return fmt.Errorf("oidc discovery issuer mismatch: got %q", doc.Issuer)
	}
	u, err := url.Parse(doc.JWKSURI)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("oidc discovery has invalid jwks_uri")
	}
	v.mu.Lock()
	v.doc = &doc
	v.mu.Unlock()
	return nil
}

// Refresh forces a JWKS refresh. It is safe to call periodically to pick up
// rotated signing keys.
func (v *JWTVerifier) Refresh(ctx context.Context) error {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if err := v.ensureDiscoveryLocked(ctx); err != nil {
		return err
	}
	return v.fetchJWKSLocked(ctx, true)
}

func (v *JWTVerifier) refreshJWKS(ctx context.Context, force bool) error {
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if err := v.ensureDiscoveryLocked(ctx); err != nil {
		return err
	}
	return v.fetchJWKSLocked(ctx, force)
}

func (v *JWTVerifier) fetchJWKSLocked(ctx context.Context, force bool) error {
	now := v.now()
	v.mu.RLock()
	doc := v.doc
	lastTry := v.lastTry
	hasKeys := len(v.keys) > 0
	v.mu.RUnlock()
	if doc == nil {
		return errors.New("oidc discovery not loaded")
	}
	if !force && hasKeys && !lastTry.IsZero() && now.Sub(lastTry) < v.minRefreshInterval {
		return nil
	}
	v.mu.Lock()
	v.lastTry = now
	v.mu.Unlock()

	var set jwkSet
	if err := v.getJSON(ctx, doc.JWKSURI, &set); err != nil {
		return fmt.Errorf("fetch jwks: %w", err)
	}
	keys, byKid, err := parseJWKS(set)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.keys = keys
	v.byKid = byKid
	v.fetched = now
	v.mu.Unlock()
	return nil
}

func parseJWKS(set jwkSet) ([]verificationKey, map[string][]verificationKey, error) {
	keys := make([]verificationKey, 0, len(set.Keys))
	byKid := make(map[string][]verificationKey, len(set.Keys))
	for _, k := range set.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		vk, ok := parseJWK(k)
		if !ok {
			continue
		}
		keys = append(keys, vk)
		if k.Kid != "" {
			byKid[k.Kid] = append(byKid[k.Kid], vk)
		}
	}
	if len(keys) == 0 {
		return nil, nil, errors.New("jwks contains no usable signing keys")
	}
	return keys, byKid, nil
}

func parseJWK(k jwk) (verificationKey, bool) {
	switch k.Kty {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nb) == 0 {
			return verificationKey{}, false
		}
		eb, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eb) == 0 || len(eb) > 4 {
			return verificationKey{}, false
		}
		e := 0
		for _, b := range eb {
			e = e<<8 | int(b)
		}
		if e < 3 || e%2 == 0 {
			return verificationKey{}, false
		}
		n := new(big.Int).SetBytes(nb)
		if n.BitLen() < 2048 {
			return verificationKey{}, false
		}
		alg := k.Alg
		if alg == "" {
			alg = "RS256"
		}
		if alg != "RS256" {
			return verificationKey{}, false
		}
		return verificationKey{alg: alg, pub: &rsa.PublicKey{N: n, E: e}}, true
	case "EC":
		if k.Crv != "P-256" {
			return verificationKey{}, false
		}
		xb, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return verificationKey{}, false
		}
		yb, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return verificationKey{}, false
		}
		if len(xb) > 32 || len(yb) > 32 {
			return verificationKey{}, false
		}
		x := new(big.Int).SetBytes(xb)
		y := new(big.Int).SetBytes(yb)
		curve := elliptic.P256()
		if !curve.IsOnCurve(x, y) {
			return verificationKey{}, false
		}
		alg := k.Alg
		if alg == "" {
			alg = "ES256"
		}
		if alg != "ES256" {
			return verificationKey{}, false
		}
		return verificationKey{alg: alg, pub: &ecdsa.PublicKey{Curve: curve, X: x, Y: y}}, true
	default:
		return verificationKey{}, false
	}
}

func (v *JWTVerifier) getJSON(ctx context.Context, target string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	const maxBody = 512 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(body) > maxBody {
		return errors.New("response too large")
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}
