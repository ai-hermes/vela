package skills

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

const (
	acceptManifest = "application/vnd.oci.image.index.v1+json, " +
		"application/vnd.oci.image.manifest.v1+json, " +
		"application/vnd.docker.distribution.manifest.list.v2+json, " +
		"application/vnd.docker.distribution.manifest.v2+json"
	acceptJSON       = "application/json"
	maxTokenBytes    = 64 << 10
	maxRedirectHops  = 10
	maxTokenAttempts = 3
)

type fetchSession struct {
	m          *Materializer
	client     *http.Client
	rules      []allowlistRule
	credential *Credential
	repository string
	scopeHint  string
	tokens     map[string]string
}

func newFetchSession(m *Materializer, client *http.Client, rules []allowlistRule, credential *Credential, repository string) *fetchSession {
	return &fetchSession{
		m: m, client: client, rules: rules, credential: normalizeCredential(credential),
		repository: repository, scopeHint: "repository:" + repository + ":pull",
		tokens: make(map[string]string),
	}
}

func (s *fetchSession) get(ctx context.Context, endpoint, accept string, budget *materializeBudget, limit int64, kind string) ([]byte, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return nil, domain.ErrSkillRegistryForbidden
	}
	if err := s.m.validateRequestURL(parsed, s.rules); err != nil {
		return nil, err
	}
	credential := s.credential
	if credential != nil && !s.credentialAllowed(parsed) {
		return nil, domain.ErrSkillCredentialUnavailable
	}
	basicChallengeRetried := false
	fetchedToken := false
	var authHeader string
	if token := s.tokens[s.tokenKey(parsed.Hostname(), s.scopeHint)]; token != "" {
		authHeader = "Bearer " + token
	} else {
		authHeader = basicOrStaticAuth(credential)
	}
	for attempt := 0; attempt < maxTokenAttempts; attempt++ {
		response, _, err := s.doRequest(ctx, http.MethodGet, parsed, accept, authHeader, limit, budget, kind)
		if err != nil {
			return nil, err
		}
		if response.StatusCode == http.StatusUnauthorized {
			challengeHeaders := response.Header.Values("WWW-Authenticate")
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			_ = response.Body.Close()
			challenge := parseWWWAuthenticate(challengeHeaders)
			switch challenge.scheme {
			case "bearer":
				if fetchedToken {
					return nil, fmt.Errorf("skill registry %s unauthorized", kind)
				}
				token, tokenErr := s.fetchToken(ctx, challenge, parsed)
				if tokenErr != nil {
					return nil, tokenErr
				}
				fetchedToken = true
				scope := challenge.scope
				if scope == "" {
					scope = s.scopeHint
				}
				s.tokens[s.tokenKey(parsed.Hostname(), scope)] = token
				if scope != s.scopeHint {
					s.tokens[s.tokenKey(parsed.Hostname(), s.scopeHint)] = token
				}
				authHeader = "Bearer " + token
				continue
			case "basic":
				if basicChallengeRetried || credential == nil ||
					(credential.Username == "" && credential.Password == "") {
					return nil, fmt.Errorf("skill registry %s unauthorized", kind)
				}
				authHeader = basicAuthHeader(credential)
				basicChallengeRetried = true
				continue
			default:
				return nil, fmt.Errorf("skill registry %s unauthorized", kind)
			}
		}
		if response.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			_ = response.Body.Close()
			return nil, fmt.Errorf("skill registry %s returned status %d", kind, response.StatusCode)
		}
		readLimit := limit
		if budget != nil {
			remaining := budget.maxDownload - budget.downloaded
			if remaining <= 0 {
				_ = response.Body.Close()
				return nil, fmt.Errorf("%w: total skill download exceeds limit", domain.ErrSkillSizeLimit)
			}
			if readLimit <= 0 || remaining < readLimit {
				readLimit = remaining
			}
		}
		data, readErr := readLimitedResponse(response, readLimit)
		if readErr != nil {
			return nil, readErr
		}
		if budget != nil {
			if err := budget.consumeDownload(int64(len(data))); err != nil {
				return nil, err
			}
		}
		return data, nil
	}
	return nil, fmt.Errorf("skill registry %s unauthorized", kind)
}

func (s *fetchSession) tokenKey(host, scope string) string {
	return strings.ToLower(host) + "|" + scope
}

func (s *fetchSession) credentialAllowed(target *url.URL) bool {
	if s.credential == nil {
		return false
	}
	scope, err := parseCredentialHost(s.credential.Host)
	if err != nil {
		return false
	}
	return scope.matchesURL(target)
}

// allowedTokenRealm restricts where a registry challenge may direct Basic
// credentials: the same registry origin, a known realm for the registry (for
// example Docker Hub auth.docker.io), or a host explicitly present in the
// registry allowlist. The realm must already have passed validateRequestURL.
func (s *fetchSession) allowedTokenRealm(realm, registryURL *url.URL) bool {
	if realm == nil || registryURL == nil {
		return false
	}
	if sameOrigin(realm, registryURL) {
		return true
	}
	if knownTokenRealm(registryURL, realm) {
		return true
	}
	host := strings.ToLower(realm.Hostname())
	port := effectivePort(realm)
	scheme := strings.ToLower(realm.Scheme)
	for _, rule := range s.rules {
		if rule.matches(host, port, scheme) {
			return true
		}
	}
	return false
}

func knownTokenRealm(registryURL, realm *url.URL) bool {
	if registryURL == nil || realm == nil || !strings.EqualFold(realm.Scheme, "https") || effectivePort(realm) != "443" {
		return false
	}
	switch canonicalRegistryHostname(registryURL.Hostname()) {
	case "registry-1.docker.io":
		return strings.EqualFold(realm.Hostname(), "auth.docker.io")
	default:
		return false
	}
}

func basicOrStaticAuth(credential *Credential) string {
	if credential == nil {
		return ""
	}
	if credential.Token != "" {
		return "Bearer " + credential.Token
	}
	if credential.Username != "" || credential.Password != "" {
		return basicAuthHeader(credential)
	}
	return ""
}

func basicAuthHeader(credential *Credential) string {
	raw := credential.Username + ":" + credential.Password
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func (s *fetchSession) doRequest(ctx context.Context, method string, initial *url.URL, accept, authHeader string, limit int64, budget *materializeBudget, kind string) (*http.Response, *url.URL, error) {
	current := *initial
	auth := authHeader
	effectiveLimit := limit
	if budget != nil {
		remaining := budget.maxDownload - budget.downloaded
		if remaining <= 0 {
			return nil, nil, fmt.Errorf("%w: total skill download exceeds limit", domain.ErrSkillSizeLimit)
		}
		if effectiveLimit <= 0 || remaining < effectiveLimit {
			effectiveLimit = remaining
		}
	}
	for redirects := 0; ; redirects++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if err := s.m.validateRequestURL(&current, s.rules); err != nil {
			return nil, nil, err
		}
		request, err := http.NewRequestWithContext(ctx, method, current.String(), nil)
		if err != nil {
			return nil, nil, fmt.Errorf("build skill registry %s request", kind)
		}
		request.Header.Set("Accept", accept)
		request.Header.Set("Accept-Encoding", "identity")
		if auth != "" {
			request.Header.Set("Authorization", auth)
		}
		response, err := s.client.Do(request)
		if err != nil {
			return nil, nil, sanitizeNetworkError(err)
		}
		if isRedirectStatus(response.StatusCode) {
			location := response.Header.Get("Location")
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			_ = response.Body.Close()
			if location == "" {
				return nil, nil, fmt.Errorf("skill registry %s redirect is missing Location", kind)
			}
			if redirects >= maxRedirectHops {
				return nil, nil, fmt.Errorf("skill registry %s exceeded redirect limit", kind)
			}
			next, parseErr := current.Parse(location)
			if parseErr != nil {
				return nil, nil, domain.ErrSkillRegistryForbidden
			}
			if err := s.m.validateRequestURL(next, s.rules); err != nil {
				return nil, nil, err
			}
			if !sameOrigin(&current, next) {
				// Never forward registry credentials to a redirect target/CDN.
				auth = ""
			}
			current = *next
			continue
		}
		if response.ContentLength > effectiveLimit && effectiveLimit > 0 {
			_ = response.Body.Close()
			return nil, nil, fmt.Errorf("%w: %s exceeds limit", domain.ErrSkillSizeLimit, kind)
		}
		return response, &current, nil
	}
}

func isRedirectStatus(status int) bool {
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) &&
		strings.EqualFold(a.Hostname(), b.Hostname()) &&
		effectivePort(a) == effectivePort(b)
}

func readLimitedResponse(response *http.Response, limit int64) ([]byte, error) {
	defer response.Body.Close()
	if limit <= 0 {
		return nil, fmt.Errorf("%w: response exceeds limit", domain.ErrSkillSizeLimit)
	}
	if response.ContentLength > limit {
		return nil, fmt.Errorf("%w: response exceeds limit", domain.ErrSkillSizeLimit)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: response exceeds limit", domain.ErrSkillSizeLimit)
	}
	return data, nil
}

type authChallenge struct {
	scheme  string
	realm   string
	service string
	scope   string
}

func parseWWWAuthenticate(headers []string) authChallenge {
	for _, header := range headers {
		trimmed := strings.TrimSpace(header)
		lower := strings.ToLower(trimmed)
		switch {
		case strings.HasPrefix(lower, "bearer"):
			challenge := authChallenge{scheme: "bearer"}
			params := strings.TrimSpace(trimmed[len("bearer"):])
			parseAuthParams(params, &challenge)
			return challenge
		case strings.HasPrefix(lower, "basic"):
			return authChallenge{scheme: "basic"}
		}
	}
	return authChallenge{}
}

func parseAuthParams(raw string, challenge *authChallenge) {
	for len(raw) > 0 {
		raw = strings.TrimLeft(raw, " ,")
		if raw == "" {
			return
		}
		equals := strings.IndexByte(raw, '=')
		if equals <= 0 {
			return
		}
		key := strings.ToLower(strings.TrimSpace(raw[:equals]))
		raw = raw[equals+1:]
		var value string
		if strings.HasPrefix(raw, `"`) {
			raw = raw[1:]
			var builder strings.Builder
			escaped := false
			index := 0
			for ; index < len(raw); index++ {
				c := raw[index]
				if escaped {
					builder.WriteByte(c)
					escaped = false
					continue
				}
				if c == '\\' {
					escaped = true
					continue
				}
				if c == '"' {
					break
				}
				builder.WriteByte(c)
			}
			value = builder.String()
			if index < len(raw) {
				raw = raw[index+1:]
			} else {
				raw = ""
			}
		} else {
			if comma := strings.IndexByte(raw, ','); comma >= 0 {
				value = strings.TrimSpace(raw[:comma])
				raw = raw[comma+1:]
			} else {
				value = strings.TrimSpace(raw)
				raw = ""
			}
		}
		switch key {
		case "realm":
			challenge.realm = value
		case "service":
			challenge.service = value
		case "scope":
			challenge.scope = value
		}
	}
}

func (s *fetchSession) fetchToken(ctx context.Context, challenge authChallenge, registryURL *url.URL) (string, error) {
	if challenge.realm == "" {
		return "", fmt.Errorf("skill registry bearer challenge is missing realm")
	}
	realm, err := url.Parse(challenge.realm)
	if err != nil {
		return "", domain.ErrSkillRegistryForbidden
	}
	if err := s.m.validateRequestURL(realm, s.rules); err != nil {
		return "", err
	}
	if !s.allowedTokenRealm(realm, registryURL) {
		return "", domain.ErrSkillRegistryForbidden
	}
	query := realm.Query()
	if challenge.service != "" {
		query.Set("service", challenge.service)
	}
	if challenge.scope != "" {
		query.Set("scope", challenge.scope)
	}
	realm.RawQuery = query.Encode()
	authHeader := ""
	if s.credential != nil && s.credentialAllowed(registryURL) &&
		(s.credential.Username != "" || s.credential.Password != "") {
		authHeader = basicAuthHeader(s.credential)
	}
	response, _, err := s.doRequest(ctx, http.MethodGet, realm, acceptJSON, authHeader, maxTokenBytes, nil, "token")
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		_ = response.Body.Close()
		return "", fmt.Errorf("skill registry token request returned status %d", response.StatusCode)
	}
	data, err := readLimitedResponse(response, maxTokenBytes)
	if err != nil {
		return "", err
	}
	var payload struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return "", fmt.Errorf("skill registry token response is invalid JSON")
	}
	token := payload.Token
	if token == "" {
		token = payload.AccessToken
	}
	if token == "" {
		return "", errors.New("skill registry token response is empty")
	}
	return token, nil
}
