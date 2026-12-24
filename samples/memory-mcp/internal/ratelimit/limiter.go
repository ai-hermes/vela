// Package ratelimit implements per-(tenant,agent) token buckets.
package ratelimit

import (
	"math"
	"sync"
	"time"
)

type bucket struct {
	tokens   float64
	last     time.Time
	lastSeen time.Time
}

// Limiter is a concurrency-safe token bucket keyed by an opaque string.
type Limiter struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	now     func() time.Time
	buckets map[string]*bucket
}

// New creates a limiter with refill rate rps and bucket capacity burst.
// A nil now function uses time.Now.
func New(rps, burst float64, now func() time.Time) *Limiter {
	if rps <= 0 {
		rps = 50
	}
	if burst < 1 {
		burst = 100
	}
	if now == nil {
		now = time.Now
	}
	return &Limiter{
		rps:     rps,
		burst:   burst,
		now:     now,
		buckets: make(map[string]*bucket),
	}
}

// Allow consumes one token for key. When rejected it returns the suggested
// Retry-After duration (rounded up to whole seconds, at least 1s).
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	// Opportunistic cleanup to bound memory under high-cardinality traffic.
	if len(l.buckets) > 10000 {
		cutoff := now.Add(-10 * time.Minute)
		for k, b := range l.buckets {
			if b.lastSeen.Before(cutoff) {
				delete(l.buckets, k)
			}
		}
	}

	b := l.buckets[key]
	if b == nil {
		b = &bucket{tokens: l.burst, last: now, lastSeen: now}
		l.buckets[key] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rps)
		b.last = now
	}
	b.lastSeen = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := (1 - b.tokens) / l.rps
	secs := int(math.Ceil(wait))
	if secs < 1 {
		secs = 1
	}
	return false, time.Duration(secs) * time.Second
}
