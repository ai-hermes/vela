// Package lookup resolves an Actor JWT identity (atespace, name, uid) to its
// tenant/agent binding via the control-plane admin actor-bindings endpoint.
package lookup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Sentinel errors used to map control-plane outcomes to token-endpoint status.
var (
	ErrNotFound     = errors.New("actor binding not found")
	ErrUnavailable  = errors.New("control plane unavailable")
	ErrUnauthorized = errors.New("control plane authorization failed")
)

// Binding is the subset of the control-plane lookup response the proxy needs.
type Binding struct {
	TenantID    string `json:"tenantId"`
	AgentID     string `json:"agentId"`
	Isolation   string `json:"isolation"`
	AggregateID string `json:"aggregateId"`
	Generation  string `json:"generation"`
}

// Lookuper resolves an actor to its binding. Implementations must never trust
// any identity field supplied by the caller beyond the verified JWT claims.
type Lookuper interface {
	Lookup(ctx context.Context, atespace, name, uid string) (*Binding, error)
}

// Client calls the control-plane admin lookup endpoint.
type Client struct {
	baseURL   string
	token     string
	hc        *http.Client
	bodyLimit int64
}

// NewClient builds a control-plane client.
func NewClient(baseURL, token string, hc *http.Client) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), token: token, hc: hc, bodyLimit: 1 << 20}
}

// Lookup performs GET /admin/v1/actor-bindings/lookup with admin bearer auth.
func (c *Client) Lookup(ctx context.Context, atespace, name, uid string) (*Binding, error) {
	u := c.baseURL + "/admin/v1/actor-bindings/lookup?" + url.Values{
		"atespace": {atespace},
		"name":     {name},
		"uid":      {uid},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)

	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
		var b Binding
		if err := json.NewDecoder(io.LimitReader(resp.Body, c.bodyLimit)).Decode(&b); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		if b.TenantID == "" || b.AgentID == "" {
			return nil, fmt.Errorf("%w: empty binding", ErrUnavailable)
		}
		return &b, nil
	case http.StatusNotFound:
		return nil, ErrNotFound
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, ErrUnauthorized
	default:
		return nil, fmt.Errorf("%w: status %d", ErrUnavailable, resp.StatusCode)
	}
}

// CachedLookuper caches successful bindings by (name, uid) for ttl (<= 60s).
// Lookup errors are never cached: verification stays fail-closed.
type CachedLookuper struct {
	inner Lookuper
	ttl   time.Duration

	mu      sync.Mutex
	entries map[string]cachedBinding
}

type cachedBinding struct {
	binding *Binding
	expires time.Time
}

// NewCachedLookuper wraps inner with a positive-result cache.
func NewCachedLookuper(inner Lookuper, ttl time.Duration) *CachedLookuper {
	return &CachedLookuper{inner: inner, ttl: ttl, entries: make(map[string]cachedBinding)}
}

func (c *CachedLookuper) Lookup(ctx context.Context, atespace, name, uid string) (*Binding, error) {
	key := name + "\x00" + uid
	c.mu.Lock()
	if e, ok := c.entries[key]; ok && time.Now().Before(e.expires) {
		c.mu.Unlock()
		return e.binding, nil
	}
	// Opportunistic cleanup of stale entries.
	now := time.Now()
	for k, e := range c.entries {
		if now.After(e.expires) {
			delete(c.entries, k)
		}
	}
	c.mu.Unlock()

	b, err := c.inner.Lookup(ctx, atespace, name, uid)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.entries[key] = cachedBinding{binding: b, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
	return b, nil
}
