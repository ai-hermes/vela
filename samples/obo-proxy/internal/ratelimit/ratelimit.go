// Package ratelimit provides a per-(tenant, provider) token bucket shared by
// the token exchange endpoint.
package ratelimit

import (
	"sync"
	"time"
)

// Limiter tracks a token bucket for each (tenant, provider) key. Buckets are
// lazily created and pruned when stale to bound memory.
type Limiter struct {
	rate  float64 // tokens per second
	burst float64

	mu      sync.Mutex
	buckets map[string]*bucket
	lastGC  time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

// New builds a limiter with the given sustained rate (tokens/sec) and burst.
func New(rate float64, burst int) *Limiter {
	if rate <= 0 {
		rate = 10
	}
	if burst < 1 {
		burst = 1
	}
	return &Limiter{
		rate:    rate,
		burst:   float64(burst),
		buckets: make(map[string]*bucket),
		lastGC:  time.Now(),
	}
}

// Allow reports whether one token may be consumed for the given key now.
func (l *Limiter) Allow(tenant, provider string) bool {
	key := tenant + "\x00" + provider
	now := time.Now()

	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lastGC) > time.Minute {
		l.gcLocked(now)
	}

	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	b.last = now
	b.tokens += elapsed * l.rate
	if b.tokens > l.burst {
		b.tokens = l.burst
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (l *Limiter) gcLocked(now time.Time) {
	// Drop buckets idle for more than 10 minutes.
	cutoff := now.Add(-10 * time.Minute)
	for k, b := range l.buckets {
		if b.last.Before(cutoff) {
			delete(l.buckets, k)
		}
	}
	l.lastGC = now
}
