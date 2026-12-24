package exchange

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// AccessTokenCache caches upstream access tokens by (provider, scopes). Entry
// validity is shorter than the upstream lifetime by a configurable safety
// margin so a token is never handed out at (or past) its actual expiry.
type AccessTokenCache struct {
	margin time.Duration

	mu        sync.Mutex
	providers map[string]map[string]entry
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
	return &AccessTokenCache{margin: margin, providers: make(map[string]map[string]entry)}
}

func scopeKey(scopes []string) string {
	s := append([]string(nil), scopes...)
	sort.Strings(s)
	return strings.Join(s, " ")
}

// Get returns a cached token if one is present and still valid.
func (c *AccessTokenCache) Get(provider string, scopes []string) (accessToken string, expiresIn int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	scopesByKey, found := c.providers[provider]
	if !found {
		return "", 0, false
	}
	e, found := scopesByKey[scopeKey(scopes)]
	if !found {
		return "", 0, false
	}
	if time.Now().After(e.validUntil) {
		delete(scopesByKey, scopeKey(scopes))
		return "", 0, false
	}
	remaining := e.expiresIn - int(time.Since(e.issuedAt).Seconds())
	if remaining < 1 {
		remaining = 1
	}
	return e.accessToken, remaining, true
}

// Set stores a token for (provider, scopes).
func (c *AccessTokenCache) Set(provider string, scopes []string, accessToken string, expiresIn int) {
	if expiresIn <= 0 {
		expiresIn = 3600
	}
	ttl := time.Duration(expiresIn)*time.Second - c.margin
	if ttl <= 0 {
		ttl = time.Second
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	m, ok := c.providers[provider]
	if !ok {
		m = make(map[string]entry)
		c.providers[provider] = m
	}
	now := time.Now()
	m[scopeKey(scopes)] = entry{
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
