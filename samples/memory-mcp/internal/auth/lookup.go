package auth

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

const maxBindingCacheTTL = 60 * time.Second

// LookupClient calls the control-plane admin actor-binding lookup endpoint.
type LookupClient struct {
	baseURL string
	token   string
	client  *http.Client
}

// NewLookupClient creates a lookup client. token is the control-plane admin
// bearer credential and is never logged.
func NewLookupClient(baseURL, token string, client *http.Client) (*LookupClient, error) {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return nil, errors.New("control-plane URL is required")
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("control-plane URL must be an absolute http(s) URL")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("control-plane admin token is required")
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	return &LookupClient{baseURL: base, token: token, client: client}, nil
}

// Fetch performs one lookup request without caching.
func (c *LookupClient) Fetch(ctx context.Context, atespace, name, uid string) (Binding, error) {
	q := url.Values{}
	q.Set("atespace", atespace)
	q.Set("name", name)
	q.Set("uid", uid)
	endpoint := c.baseURL + "/admin/v1/actor-bindings/lookup?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return Binding{}, ErrNoBinding
	}
	if resp.StatusCode != http.StatusOK {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: fmt.Errorf("lookup status %d", resp.StatusCode)}
	}
	const maxBody = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: fmt.Errorf("read lookup response: %w", err)}
	}
	if len(body) > maxBody {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: errors.New("lookup response too large")}
	}
	var b Binding
	if err := json.Unmarshal(body, &b); err != nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: fmt.Errorf("decode lookup response: %w", err)}
	}
	if err := ValidateBinding(b); err != nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: fmt.Errorf("invalid lookup response: %w", err)}
	}
	return b, nil
}

// ValidateBinding checks the fields required to resolve a scope safely.
func ValidateBinding(b Binding) error {
	if strings.TrimSpace(b.TenantID) == "" {
		return errors.New("missing tenantId")
	}
	if strings.TrimSpace(b.AgentID) == "" {
		return errors.New("missing agentId")
	}
	switch b.Isolation {
	case IsolationShared:
		// aggregate comes from X-Vela-Aggregate for shared actors.
		return nil
	case IsolationDedicated:
		if b.AggregateID == "" {
			return errors.New("dedicated binding missing aggregateId")
		}
		if err := ValidateDNS1123Label(b.AggregateID); err != nil {
			return fmt.Errorf("dedicated binding aggregateId: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("unsupported isolation %q", b.Isolation)
	}
}

type bindingCacheEntry struct {
	binding Binding
	expires time.Time
}

// BindingCache caches positive binding lookups by (name, uid) for at most 60s.
// Lookup failures are never cached; expired entries are never served.
type BindingCache struct {
	client  *LookupClient
	ttl     time.Duration
	now     func() time.Time
	mu      sync.Mutex
	entries map[string]bindingCacheEntry
}

// NewBindingCache wraps client with a positive-result cache. TTL values above
// 60s are clamped to 60s; non-positive TTL disables caching.
func NewBindingCache(client *LookupClient, ttl time.Duration, now func() time.Time) *BindingCache {
	if ttl > maxBindingCacheTTL {
		ttl = maxBindingCacheTTL
	}
	if now == nil {
		now = time.Now
	}
	return &BindingCache{
		client:  client,
		ttl:     ttl,
		now:     now,
		entries: make(map[string]bindingCacheEntry),
	}
}

func bindingCacheKey(name, uid string) string {
	return name + "\x00" + uid
}

// Lookup resolves the binding, using the cache when valid. It fails closed:
// expired entries are removed and lookup errors are returned directly.
func (c *BindingCache) Lookup(ctx context.Context, atespace, name, uid string) (Binding, error) {
	if c == nil || c.client == nil {
		return Binding{}, &UnavailableError{Component: "control-plane", Err: errors.New("lookup client not configured")}
	}
	key := bindingCacheKey(name, uid)
	now := c.now()
	if c.ttl > 0 {
		c.mu.Lock()
		if e, ok := c.entries[key]; ok {
			if now.Before(e.expires) {
				c.mu.Unlock()
				return e.binding, nil
			}
			delete(c.entries, key)
		}
		c.mu.Unlock()
	}
	b, err := c.client.Fetch(ctx, atespace, name, uid)
	if err != nil {
		return Binding{}, err
	}
	if c.ttl > 0 {
		c.mu.Lock()
		c.entries[key] = bindingCacheEntry{binding: b, expires: c.now().Add(c.ttl)}
		// Bound cache size for local safety; production embeds a small LRU in
		// practice, but bindings are small and short-lived (<=60s).
		if len(c.entries) > 10000 {
			now := c.now()
			for k, e := range c.entries {
				if !now.Before(e.expires) {
					delete(c.entries, k)
				}
			}
		}
		c.mu.Unlock()
	}
	return b, nil
}
