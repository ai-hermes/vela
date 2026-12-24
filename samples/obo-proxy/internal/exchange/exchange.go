// Package exchange implements the RFC 8693 token exchange endpoint.
package exchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/lookup"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
	"github.com/ai-hermes/vela/samples/obo-proxy/internal/store"
)

// Result is the low-cardinality exchange outcome used in audit and metrics.
type Result string

const (
	ResultSuccess           Result = "success"
	ResultInvalidRequest    Result = "invalid_request"
	ResultInvalidTarget     Result = "invalid_target"
	ResultInvalidToken      Result = "invalid_token"
	ResultRateLimited       Result = "rate_limited"
	ResultUpstreamFailure   Result = "upstream_failure"
	ResultControlPlaneError Result = "control_plane_error"
	ResultStorageError      Result = "storage_error"
	ResultIssuerError       Result = "issuer_error"
)

const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	subjectTokenTypeJWT    = "urn:ietf:params:oauth:token-type:jwt"
	accessTokenTypeURN     = "urn:ietf:params:oauth:token-type:access_token"
	unknownProviderLabel   = "unknown"
)

// ExchangeError is the RFC 8693 error carried on the HTTP response body.
type ExchangeError struct {
	Status      int
	Code        string
	Description string
	Result      Result
}

func (e *ExchangeError) Error() string { return e.Code }

// TokenResponse is the RFC 8693 success response.
type TokenResponse struct {
	AccessToken     string `json:"access_token"`
	IssuedTokenType string `json:"issued_token_type"`
	TokenType       string `json:"token_type"`
	ExpiresIn       int    `json:"expires_in"`
}

// Verifier checks the subject Actor JWT.
type Verifier interface {
	Verify(ctx context.Context, tokenStr string) (security.Actor, error)
}

// Lookuper resolves (atespace, name, uid) to a tenant/agent binding.
type Lookuper interface {
	Lookup(ctx context.Context, atespace, name, uid string) (*lookup.Binding, error)
}

// Decrypter opens an encrypted provider client secret bound to its AAD.
type Decrypter interface {
	Decrypt(version int, ciphertext, aad []byte) ([]byte, error)
}

// Endpoint is a single upstream IdP token endpoint.
type Endpoint struct {
	URL          string
	ClientID     string
	ClientSecret string
}

// UpstreamToken is an access token issued by the upstream IdP.
type UpstreamToken struct {
	AccessToken string
	TokenType   string
	ExpiresIn   int
}

// Fetcher performs the client-credentials grant against an upstream IdP.
type Fetcher interface {
	FetchAccessToken(ctx context.Context, ep Endpoint, scopes []string) (UpstreamToken, error)
}

// Limiter is the per-(tenant, provider) token bucket.
type Limiter interface {
	Allow(tenant, provider string) bool
}

// Deps wires the exchange dependencies.
type Deps struct {
	Store    store.Store
	Verifier Verifier
	Lookuper Lookuper
	Decrypt  Decrypter
	Fetcher  Fetcher
	Cache    *AccessTokenCache
	Limiter  Limiter
	// Observe records a metric for provider/result (optional).
	Observe func(provider, result string)
	// Audit records one exchange outcome (optional).
	Audit func(ctx context.Context, e store.AuditEntry) error
}

// Service orchestrates the token exchange.
type Service struct {
	deps Deps

	genMu       sync.Mutex
	generations map[string]uint64
}

// New builds an exchange service.
func New(deps Deps) *Service {
	return &Service{deps: deps, generations: make(map[string]uint64)}
}

// Invalidate removes cached tokens for a provider after admin mutation and
// bumps its in-process generation so in-flight fetches started earlier cannot
// write stale results back into the cache.
func (s *Service) Invalidate(provider string) {
	s.genMu.Lock()
	s.generations[provider]++
	s.genMu.Unlock()
	if s.deps.Cache != nil {
		s.deps.Cache.Invalidate(provider)
	}
}

func (s *Service) generation(provider string) uint64 {
	s.genMu.Lock()
	defer s.genMu.Unlock()
	return s.generations[provider]
}

// cacheSetIfGeneration stores a token only if no invalidation happened since
// gen was captured. Holding genMu serializes this check with Invalidate's
// generation bump, closing the race between validation and Set.
func (s *Service) cacheSetIfGeneration(gen uint64, tenant, provider, version string, scopes []string, token string, expiresIn int) bool {
	s.genMu.Lock()
	defer s.genMu.Unlock()
	if s.generations[provider] != gen {
		return false
	}
	s.deps.Cache.Set(tenant, provider, version, scopes, token, expiresIn)
	return true
}

func newErr(status int, code, desc string, result Result) *ExchangeError {
	return &ExchangeError{Status: status, Code: code, Description: desc, Result: result}
}

// Exchange runs the RFC 8693 flow. It never trusts model input for identity:
// tenant/agent come exclusively from the verified JWT + control-plane lookup.
func (s *Service) Exchange(ctx context.Context, form url.Values) (*TokenResponse, *ExchangeError) {
	tenant, agent := "", ""
	providerLabel := unknownProviderLabel
	emit := func(r Result) {
		if s.deps.Observe != nil {
			s.deps.Observe(providerLabel, string(r))
		}
		if s.deps.Audit != nil {
			_ = s.deps.Audit(ctx, store.AuditEntry{
				Tenant: tenant, Provider: providerLabel, Agent: agent, Result: string(r), At: time.Now(),
			})
		}
	}

	if form.Get("grant_type") != grantTypeTokenExchange {
		emit(ResultInvalidRequest)
		return nil, newErr(400, "invalid_request", "unsupported grant_type", ResultInvalidRequest)
	}
	if form.Get("subject_token_type") != subjectTokenTypeJWT {
		emit(ResultInvalidRequest)
		return nil, newErr(400, "invalid_request", "unsupported subject_token_type", ResultInvalidRequest)
	}
	subjectToken := form.Get("subject_token")
	if subjectToken == "" {
		emit(ResultInvalidRequest)
		return nil, newErr(400, "invalid_request", "subject_token is required", ResultInvalidRequest)
	}

	actor, err := s.deps.Verifier.Verify(ctx, subjectToken)
	if err != nil {
		if errors.Is(err, security.ErrJWKSUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			emit(ResultIssuerError)
			return nil, newErr(503, "temporarily_unavailable", "issuer or JWKS unavailable", ResultIssuerError)
		}
		emit(ResultInvalidRequest)
		return nil, newErr(400, "invalid_request", "subject_token is invalid", ResultInvalidRequest)
	}

	binding, err := s.deps.Lookuper.Lookup(ctx, actor.Atespace, actor.Name, actor.UID)
	if err != nil {
		if errors.Is(err, lookup.ErrNotFound) {
			emit(ResultInvalidToken)
			return nil, newErr(401, "invalid_token", "actor binding not found", ResultInvalidToken)
		}
		emit(ResultControlPlaneError)
		return nil, newErr(503, "temporarily_unavailable", "control plane unavailable", ResultControlPlaneError)
	}
	tenant, agent = binding.TenantID, binding.AgentID

	audienceID, perr := parseAudience(form["audience"])
	if perr != nil {
		emit(perr.Result)
		return nil, perr
	}

	prov, err := s.deps.Store.GetByTenant(ctx, tenant, audienceID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Do not reveal whether the provider exists for another tenant, and
			// never use the caller-supplied id as a metrics/audit label.
			emit(ResultInvalidTarget)
			return nil, newErr(400, "invalid_target", "provider is not registered for this tenant", ResultInvalidTarget)
		}
		emit(ResultStorageError)
		return nil, newErr(503, "temporarily_unavailable", "storage unavailable", ResultStorageError)
	}
	providerLabel = prov.ID
	if len(prov.Agents) > 0 && !containsString(prov.Agents, agent) {
		emit(ResultInvalidTarget)
		return nil, newErr(400, "invalid_target", "agent is not allowed to use this provider", ResultInvalidTarget)
	}

	if !s.deps.Limiter.Allow(tenant, prov.ID) {
		emit(ResultRateLimited)
		return nil, newErr(429, "temporarily_unavailable", "rate limit exceeded", ResultRateLimited)
	}

	if perr := validateRequestedTokenType(form.Get("requested_token_type")); perr != nil {
		emit(perr.Result)
		return nil, perr
	}

	// Fetch and cache with a re-validation loop: if the provider changes while
	// the upstream fetch is in flight, the stale result is discarded and the
	// request retries once against the current provider state.
	const maxAttempts = 2
	for attempt := 0; attempt < maxAttempts; attempt++ {
		gen := s.generation(prov.ID)
		version := providerVersion(prov)
		if accessToken, expiresIn, ok := s.deps.Cache.Get(tenant, prov.ID, version, prov.Scopes); ok {
			emit(ResultSuccess)
			return &TokenResponse{
				AccessToken: accessToken, IssuedTokenType: accessTokenTypeURN,
				TokenType: "Bearer", ExpiresIn: expiresIn,
			}, nil
		}

		secret, err := s.deps.Decrypt.Decrypt(
			prov.SecretVersion, prov.SecretCipher, security.ProviderAAD(prov.Tenant, prov.ID))
		if err != nil {
			emit(ResultStorageError)
			return nil, newErr(503, "temporarily_unavailable", "secret encryption key unavailable", ResultStorageError)
		}

		up, err := s.deps.Fetcher.FetchAccessToken(ctx, Endpoint{
			URL: prov.TokenEndpoint, ClientID: prov.ClientID, ClientSecret: string(secret),
		}, prov.Scopes)
		if err != nil {
			emit(ResultUpstreamFailure)
			return nil, newErr(502, "temporarily_unavailable", "upstream token endpoint failure", ResultUpstreamFailure)
		}

		current, gerr := s.deps.Store.GetByTenant(ctx, tenant, prov.ID)
		if gerr != nil {
			if errors.Is(gerr, store.ErrNotFound) {
				emit(ResultInvalidTarget)
				return nil, newErr(400, "invalid_target", "provider is not registered for this tenant", ResultInvalidTarget)
			}
			emit(ResultStorageError)
			return nil, newErr(503, "temporarily_unavailable", "storage unavailable", ResultStorageError)
		}
		if s.generation(prov.ID) != gen || providerVersion(current) != version {
			// The provider was mutated/deleted while the fetch was in flight;
			// discard the stale token and retry with current credentials.
			if attempt+1 < maxAttempts {
				prov = current
				if len(prov.Agents) > 0 && !containsString(prov.Agents, agent) {
					emit(ResultInvalidTarget)
					return nil, newErr(400, "invalid_target", "agent is not allowed to use this provider", ResultInvalidTarget)
				}
				continue
			}
			emit(ResultInvalidTarget)
			return nil, newErr(400, "invalid_target", "provider changed during token exchange", ResultInvalidTarget)
		}

		if !s.cacheSetIfGeneration(gen, tenant, prov.ID, version, prov.Scopes, up.AccessToken, up.ExpiresIn) {
			// Invalidation raced between re-validation and Set; discard and
			// retry against current state if possible.
			if attempt+1 < maxAttempts {
				refreshed, rerr := s.deps.Store.GetByTenant(ctx, tenant, prov.ID)
				if rerr != nil {
					if errors.Is(rerr, store.ErrNotFound) {
						emit(ResultInvalidTarget)
						return nil, newErr(400, "invalid_target", "provider is not registered for this tenant", ResultInvalidTarget)
					}
					emit(ResultStorageError)
					return nil, newErr(503, "temporarily_unavailable", "storage unavailable", ResultStorageError)
				}
				prov = refreshed
				if len(prov.Agents) > 0 && !containsString(prov.Agents, agent) {
					emit(ResultInvalidTarget)
					return nil, newErr(400, "invalid_target", "agent is not allowed to use this provider", ResultInvalidTarget)
				}
				continue
			}
			emit(ResultInvalidTarget)
			return nil, newErr(400, "invalid_target", "provider changed during token exchange", ResultInvalidTarget)
		}
		emit(ResultSuccess)
		return &TokenResponse{
			AccessToken: up.AccessToken, IssuedTokenType: accessTokenTypeURN,
			TokenType: "Bearer", ExpiresIn: up.ExpiresIn,
		}, nil
	}
	emit(ResultInvalidTarget)
	return nil, newErr(400, "invalid_target", "provider changed during token exchange", ResultInvalidTarget)
}

// providerVersion fingerprints the persisted provider state relevant to token
// issuance. Including it in cache keys makes PATCH/DELETE/re-create visible to
// every replica without a shared token cache.
func providerVersion(p *store.Provider) string {
	h := sha256.New()
	writeField := func(s string) {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		h.Write([]byte(s))
	}
	writeField(p.Tenant)
	writeField(p.ID)
	writeField(p.TokenEndpoint)
	writeField(p.ClientID)
	writeField(p.CreatedAt.UTC().Format(time.RFC3339Nano))
	writeField(p.UpdatedAt.UTC().Format(time.RFC3339Nano))
	writeField(strconv.Itoa(p.SecretVersion))
	h.Write([]byte(strconv.Itoa(len(p.SecretCipher))))
	h.Write([]byte{':'})
	h.Write(p.SecretCipher)
	for _, s := range p.Scopes {
		writeField(s)
	}
	h.Write([]byte{0})
	for _, s := range p.Agents {
		writeField(s)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func parseAudience(audiences []string) (string, *ExchangeError) {
	if len(audiences) == 0 {
		return "", newErr(400, "invalid_request", "audience is required", ResultInvalidRequest)
	}
	if len(audiences) > 1 {
		return "", newErr(400, "invalid_target", "exactly one audience is supported", ResultInvalidTarget)
	}
	aud := audiences[0]
	if !strings.HasPrefix(aud, "provider:") || strings.TrimPrefix(aud, "provider:") == "" {
		return "", newErr(400, "invalid_target", "audience must be provider:<id>", ResultInvalidTarget)
	}
	return strings.TrimPrefix(aud, "provider:"), nil
}

func validateRequestedTokenType(rtt string) *ExchangeError {
	if rtt == "" || rtt == accessTokenTypeURN {
		return nil
	}
	return newErr(400, "invalid_target", "requested_token_type not supported", ResultInvalidTarget)
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
