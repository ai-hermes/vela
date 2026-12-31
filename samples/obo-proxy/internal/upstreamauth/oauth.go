package upstreamauth

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const tokenBodyLimit = 64 << 10

var (
	scopeToken  = regexp.MustCompile(`^[\x21\x23-\x5b\x5d-\x7e]+$`)
	bearerToken = regexp.MustCompile(`^[A-Za-z0-9._~+/-]+=*$`)
)

// IdPRegistration binds an exact token endpoint and audience to allowed scopes.
// MaxTTL defaults to one hour. Each registration must allow at least one scope.
type IdPRegistration struct {
	Endpoint string
	Audience string
	Scopes   []string
	MaxTTL   time.Duration
}

type tokenTarget struct{ endpoint, audience string }

type tokenPolicy struct {
	scopes map[string]struct{}
	maxTTL time.Duration
}

type TokenClient struct {
	client   *http.Client
	policies map[tokenTarget]tokenPolicy
}

// NewTokenClient snapshots the operator's registrations. A nil roots pool
// uses the host's system trust store.
func NewTokenClient(registrations []IdPRegistration, roots *x509.CertPool) (*TokenClient, error) {
	policies := make(map[tokenTarget]tokenPolicy, len(registrations))
	var hosts []string
	for _, registration := range registrations {
		endpoint, ok := httpsURL(registration.Endpoint)
		if !ok || strings.TrimSpace(registration.Audience) == "" || len(registration.Scopes) == 0 {
			return nil, ErrInvalidConfig
		}
		target := tokenTarget{registration.Endpoint, registration.Audience}
		if _, exists := policies[target]; exists {
			return nil, ErrInvalidConfig
		}
		policy := tokenPolicy{scopes: make(map[string]struct{}), maxTTL: registration.MaxTTL}
		if policy.maxTTL == 0 {
			policy.maxTTL = time.Hour
		}
		if policy.maxTTL < time.Second {
			return nil, ErrInvalidConfig
		}
		for _, scope := range registration.Scopes {
			if !scopeToken.MatchString(scope) {
				return nil, ErrInvalidConfig
			}
			policy.scopes[scope] = struct{}{}
		}
		policies[target] = policy
		hosts = append(hosts, endpoint.Host)
	}
	return &TokenClient{client: newClient(hosts, roots), policies: policies}, nil
}

// Token carries a credential for an Authorization injector and its lifetime.
type Token struct {
	Bearer    Secret
	ExpiresIn time.Duration
}

// Exchange uses client_secret_basic and the registered audience. An explicit
// scope list prevents the IdP from selecting its default scopes.
func (c *TokenClient) Exchange(ctx context.Context, endpoint, audience string, scopes []string, clientID string, clientSecret Secret) (Token, error) {
	policy, ok := c.policies[tokenTarget{endpoint, audience}]
	if !ok || len(scopes) == 0 || clientID == "" || clientSecret.value == nil || *clientSecret.value == "" || clientSecret.bearer {
		return Token{}, ErrNotAuthorized
	}
	requested := make(map[string]struct{}, len(scopes))
	for _, scope := range scopes {
		if _, allowed := policy.scopes[scope]; !allowed {
			return Token{}, ErrNotAuthorized
		}
		requested[scope] = struct{}{}
	}
	form := url.Values{
		"grant_type": {"client_credentials"},
		"audience":   {audience},
		"scope":      {strings.Join(scopes, " ")},
	}
	req, err := http.NewRequestWithContext(outboundContext{ctx}, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, ErrUpstreamFailure
	}
	req.SetBasicAuth(url.QueryEscape(clientID), url.QueryEscape(*clientSecret.value))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.client.Do(req)
	if err != nil {
		return Token{}, ErrUpstreamFailure
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Token{}, ErrUpstreamFailure
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, tokenBodyLimit+1))
	if err != nil || len(body) > tokenBodyLimit {
		return Token{}, ErrUpstreamFailure
	}
	var out struct {
		AccessToken string          `json:"access_token"`
		TokenType   string          `json:"token_type"`
		ExpiresIn   int64           `json:"expires_in"`
		Scope       json.RawMessage `json:"scope"`
	}
	if json.Unmarshal(body, &out) != nil || !strings.EqualFold(out.TokenType, "Bearer") ||
		!bearerToken.MatchString(out.AccessToken) || out.ExpiresIn <= 0 ||
		out.ExpiresIn > int64(policy.maxTTL/time.Second) {
		return Token{}, ErrUpstreamFailure
	}
	if out.Scope != nil {
		var granted string
		if json.Unmarshal(out.Scope, &granted) != nil {
			return Token{}, ErrUpstreamFailure
		}
		for _, scope := range strings.Split(granted, " ") {
			if _, ok := requested[scope]; !ok {
				return Token{}, ErrUpstreamFailure
			}
		}
	}
	return Token{Bearer: Secret{value: &out.AccessToken, bearer: true}, ExpiresIn: time.Duration(out.ExpiresIn) * time.Second}, nil
}
