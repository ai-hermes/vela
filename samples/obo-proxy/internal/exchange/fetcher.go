package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ai-hermes/vela/samples/obo-proxy/internal/security"
)

// ErrUpstreamFailure is returned for any non-2xx or unparseable upstream
// response; it deliberately carries no body text so secrets/tokens never leak
// into error messages.
var ErrUpstreamFailure = errors.New("upstream token endpoint failure")

// HTTPFetcher performs the client-credentials grant with a caller-supplied,
// SSRF-safe HTTP client. It re-validates the endpoint URL before each call.
type HTTPFetcher struct {
	client    *http.Client
	bodyLimit int64
}

// NewHTTPFetcher builds a fetcher. client should be produced by
// security.NewTokenClient (https confirmation + dial-time IP validation,
// no-proxy, no-redirect) from main.
func NewHTTPFetcher(client *http.Client, bodyLimit int64) *HTTPFetcher {
	if bodyLimit <= 0 {
		bodyLimit = 64 << 10 // 64 KiB, matching the control plane hook limit
	}
	return &HTTPFetcher{client: client, bodyLimit: bodyLimit}
}

// FetchAccessToken calls the upstream IdP token endpoint using client
// credentials with the requested scopes.
func (f *HTTPFetcher) FetchAccessToken(ctx context.Context, ep Endpoint, scopes []string) (UpstreamToken, error) {
	if err := security.ValidateTokenEndpointURL(ep.URL); err != nil {
		return UpstreamToken{}, err
	}
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {ep.ClientID},
		"client_secret": {ep.ClientSecret},
	}
	if len(scopes) > 0 {
		form.Set("scope", strings.Join(scopes, " "))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.URL, bytes.NewReader([]byte(form.Encode())))
	if err != nil {
		return UpstreamToken{}, ErrUpstreamFailure
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := f.client.Do(req)
	if err != nil {
		return UpstreamToken{}, ErrUpstreamFailure
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Drain a bounded amount to allow connection reuse, but never surface
		// the body.
		io.Copy(io.Discard, io.LimitReader(resp.Body, f.bodyLimit))
		return UpstreamToken{}, ErrUpstreamFailure
	}

	var out struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, f.bodyLimit)).Decode(&out); err != nil {
		return UpstreamToken{}, ErrUpstreamFailure
	}
	if out.AccessToken == "" {
		return UpstreamToken{}, ErrUpstreamFailure
	}
	if out.ExpiresIn <= 0 {
		out.ExpiresIn = 3600
	}
	if out.TokenType == "" {
		out.TokenType = "Bearer"
	}
	return UpstreamToken{AccessToken: out.AccessToken, TokenType: out.TokenType, ExpiresIn: out.ExpiresIn}, nil
}
