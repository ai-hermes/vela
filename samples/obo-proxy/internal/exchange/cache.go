package exchange

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// AccessTokenCache caches upstream access tokens by (tenant, provider id,
// provider version, scopes). Entry validity is shorter than the upstream
// lifetime by a configurable safety margin so a token is never handed out at
// (or past) its actual expiry. The provider version (derived from persisted
// provider state) keeps entries correct across replicas and after mutations;
// Invalidate additionally clears all entries for a provider on the local pod.
type AccessTokenCache struct {
	margin time.Duration

	mu        sync.Mutex
	providers map[string]map[cacheKey]entry
}

type cacheKey struct {
	tenant  string
	version string
	scopes  string
}

type entry struct {
	accessToken string
	expiresIn   int // upstream-declared TTL, seconds
	issuedAt    time.Time
	validUntil  time.Time
}

// NewAccessTokenCache builds a cache that expires entries margin before the
// upstream TTL elapses.
func NewAccessTokenCache(margin time.Duration) *AccessTokenCache {
	if margin < 0 {
		margin = 0
	}
	return &AccessTokenCache{margin: margin, providers: make(map[string]map[cacheKey]entry)}
}

func scopeKey(scopes []string) string {
	s := append([]string(nil), scopes...)
	sort.Strings(s)
	return strings.Join(s, " ")
}

// Get returns a cached token if one is present and still valid.
func (c *AccessTokenCache) Get(tenant, provider, version string, scopes []string) (accessToken string, expiresIn int, ok bool) {
	key := cacheKey{tenant: tenant, version: version, scopes: scopeKey(scopes)}
	c.mu.Lock()
	defer c.mu.Unlock()
	scopesByKey, found := c.providers[provider]
	if !found {
		return "", 0, false
	}
	e, found := scopesByKey[key]
	if !found {
		return "", 0, false
	}
	if time.Now().After(e.validUntil) {
		delete(scopesByKey, key)
		return "", 0, false
	}
	remaining := e.expiresIn - int(time.Since(e.issuedAt).Seconds())
	if remaining < 1 {
		remaining = 1
	}
	return e.accessToken, remaining, true
}

// Set stores a token for (tenant, provider, version, scopes). Tokens with an
// unknown/non-positive expires_in, or whose TTL is entirely consumed by the
// safety margin, are not cached.
func (c *AccessTokenCache) Set(tenant, provider, version string, scopes []string, accessToken string, expiresIn int) {
	if expiresIn <= 0 {
		return
	}
	ttl := time.Duration(expiresIn)*time.Second - c.margin
	if ttl <= 0 {
		return
	}
	key := cacheKey{tenant: tenant, version: version, scopes: scopeKey(scopes)}
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.providers[provider]
	if !ok {
		m = make(map[cacheKey]entry)
		c.providers[provider] = m
	}
	now := time.Now()
	m[key] = entry{
		accessToken: accessToken,
		expiresIn:   expiresIn,
		issuedAt:    now,
		validUntil:  now.Add(ttl),
	}
}

// Invalidate removes every cached token for a provider. Called on provider
// update/delete/secret rotation.
func (c *AccessTokenCache) Invalidate(provider string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.providers, provider)
}
