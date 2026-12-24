// Package exchange implements the RFC 8693 token exchange endpoint.
package exchange

import (
	"context"
	"errors"
	"net/url"
	"strings"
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
)

const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	subjectTokenTypeJWT    = "urn:ietf:params:oauth:token-type:jwt"
	accessTokenTypeURN     = "urn:ietf:params:oauth:token-type:access_token"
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

// Decrypter opens an encrypted provider client secret.
type Decrypter interface {
	Decrypt(version int, ciphertext []byte) ([]byte, error)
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
}

// New builds an exchange service.
func New(deps Deps) *Service {
	return &Service{deps: deps}
}

// Invalidate removes cached tokens for a provider after admin mutation.
func (s *Service) Invalidate(provider string) {
	if s.deps.Cache != nil {
		s.deps.Cache.Invalidate(provider)
	}
}

func newErr(status int, code, desc string, result Result) *ExchangeError {
	return &ExchangeError{Status: status, Code: code, Description: desc, Result: result}
}

// Exchange runs the RFC 8693 flow. It never trusts model input for identity:
// tenant/agent come exclusively from the verified JWT + control-plane lookup.
func (s *Service) Exchange(ctx context.Context, form url.Values) (*TokenResponse, *ExchangeError) {
	tenant, agent, providerID := "", "", ""
	emit := func(r Result) {
		if s.deps.Observe != nil {
			s.deps.Observe(providerID, string(r))
		}
		if s.deps.Audit != nil {
			_ = s.deps.Audit(ctx, store.AuditEntry{
				Tenant: tenant, Provider: providerID, Agent: agent, Result: string(r), At: time.Now(),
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
		emit(ResultInvalidToken)
		return nil, newErr(401, "invalid_token", "subject_token rejected", ResultInvalidToken)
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

	providerID, perr := parseAudience(form["audience"])
	if perr != nil {
		emit(perr.Result)
		return nil, perr
	}

	prov, err := s.deps.Store.GetByTenant(ctx, tenant, providerID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Do not reveal whether the provider exists for another tenant.
			emit(ResultInvalidTarget)
			return nil, newErr(400, "invalid_target", "provider is not registered for this tenant", ResultInvalidTarget)
		}
		emit(ResultStorageError)
		return nil, newErr(503, "temporarily_unavailable", "storage unavailable", ResultStorageError)
	}
	if len(prov.Agents) > 0 && !containsString(prov.Agents, agent) {
		emit(ResultInvalidTarget)
		return nil, newErr(400, "invalid_target", "agent is not allowed to use this provider", ResultInvalidTarget)
	}

	if !s.deps.Limiter.Allow(tenant, providerID) {
		emit(ResultRateLimited)
		return nil, newErr(429, "temporarily_unavailable", "rate limit exceeded", ResultRateLimited)
	}

	if perr := validateRequestedTokenType(form.Get("requested_token_type")); perr != nil {
		emit(perr.Result)
		return nil, perr
	}

	if accessToken, expiresIn, ok := s.deps.Cache.Get(providerID, prov.Scopes); ok {
		emit(ResultSuccess)
		return &TokenResponse{
			AccessToken: accessToken, IssuedTokenType: accessTokenTypeURN,
			TokenType: "Bearer", ExpiresIn: expiresIn,
		}, nil
	}

	secret, err := s.deps.Decrypt.Decrypt(prov.SecretVersion, prov.SecretCipher)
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

	s.deps.Cache.Set(providerID, prov.Scopes, up.AccessToken, up.ExpiresIn)
	emit(ResultSuccess)
	return &TokenResponse{
		AccessToken: up.AccessToken, IssuedTokenType: accessTokenTypeURN,
		TokenType: "Bearer", ExpiresIn: up.ExpiresIn,
	}, nil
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
