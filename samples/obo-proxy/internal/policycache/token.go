package policycache

import (
	"context"
	"time"
)

type tokenKey struct {
	tenantID         string
	credential       Credential
	audience, scopes string
}

// The result is written by the deriving request and published by closing ready.
type tokenEntry struct {
	ready      chan struct{}
	value      Sensitive
	validUntil time.Time
}

// Token derives or reuses a token for the verified grant and registered audience.
// Call ReverifyBeforeInject again immediately before using the returned token.
func (p *Policy) Token(ctx context.Context, d Decision, audience string,
	derive func(context.Context) (Sensitive, time.Time, error)) (Sensitive, error) {
	if d.snapshot == nil || audience == "" || p.margin < 0 || p.maxTTL <= 0 || derive == nil {
		return Sensitive{}, ErrCredentialUnavailable
	}
	cache := &d.snapshot.tokens
	key := tokenKey{d.binding.TenantID, d.credential, audience, d.scopes}
	for {
		if err := p.ReverifyBeforeInject(ctx, d); err != nil {
			return Sensitive{}, err
		}
		value, found := cache.Load(key)
		if !found {
			entry := &tokenEntry{ready: make(chan struct{})}
			if _, loaded := cache.LoadOrStore(key, entry); !loaded {
				return p.deriveToken(ctx, d, key, entry, derive)
			}
			continue
		}
		entry := value.(*tokenEntry)
		select {
		case <-entry.ready:
			if time.Now().Before(entry.validUntil) && p.current.Load() == d.snapshot {
				return entry.value, nil
			}
			cache.CompareAndDelete(key, entry)
		default:
			select {
			case <-ctx.Done():
				return Sensitive{}, ErrCredentialUnavailable
			case <-entry.ready:
			}
		}
	}
}

func (p *Policy) deriveToken(ctx context.Context, d Decision, key tokenKey, entry *tokenEntry,
	derive func(context.Context) (Sensitive, time.Time, error)) (Sensitive, error) {
	defer func() {
		if entry.validUntil.IsZero() {
			d.snapshot.tokens.CompareAndDelete(key, entry)
		}
		close(entry.ready)
	}()
	value, expiry, err := derive(ctx)
	if err != nil || value.Reveal() == "" {
		return Sensitive{}, ErrCredentialUnavailable
	}
	if err := p.ReverifyBeforeInject(ctx, d); err != nil {
		return Sensitive{}, err
	}
	now := time.Now()
	if !expiry.IsZero() && !now.Before(expiry) {
		return Sensitive{}, ErrCredentialUnavailable
	}
	if ttl := expiry.Add(-p.margin).Sub(now); ttl > 0 {
		entry.value, entry.validUntil = value, now.Add(min(ttl, p.maxTTL))
	}
	return value, nil
}
