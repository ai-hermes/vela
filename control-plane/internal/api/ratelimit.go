package api

import (
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	rateLimitCleanupInterval = time.Minute
	maxRateLimitBuckets      = 100000
)

// RateLimiter is an in-memory token bucket keyed by identity (tenant ID or
// the shared admin scope). Each API instance owns its own counters; there is
// no shared state across replicas.
type RateLimiter struct {
	rps     int
	burst   int
	mu      sync.Mutex
	buckets map[string]*rateBucket
	now     func() time.Time
	// lastCleanup and idleTTL bound memory: buckets that have been idle long
	// enough to be full again are dropped.
	lastCleanup time.Time
	idleTTL     time.Duration
	maxBuckets  int
}

type rateBucket struct {
	tokens float64
	last   time.Time
}

type rateDecision struct {
	Allowed           bool
	Limit             int
	Remaining         int
	ResetUnix         int64
	RetryAfterSeconds int
}

// NewRateLimiter creates a limiter with the given per-second refill rate and
// bucket capacity. A non-positive rps disables limiting and returns nil. A
// non-positive burst defaults to max(1, rps*2).
func NewRateLimiter(rps, burst int) *RateLimiter {
	if rps < 1 {
		return nil
	}
	if burst < 1 {
		burst = rps * 2
		if burst < 1 {
			burst = 1
		}
	}
	idleTTL := 10 * time.Minute
	refill := time.Duration(math.Ceil(float64(burst)/float64(rps))) * time.Second
	if refill+time.Minute > idleTTL {
		idleTTL = refill + time.Minute
	}
	return &RateLimiter{
		rps: rps, burst: burst,
		buckets:    make(map[string]*rateBucket),
		now:        time.Now,
		idleTTL:    idleTTL,
		maxBuckets: maxRateLimitBuckets,
	}
}

// Allow consumes one token for key if available.
func (l *RateLimiter) Allow(key string) rateDecision {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.maybeCleanupLocked(now)
	bucket, ok := l.buckets[key]
	if !ok {
		bucket = &rateBucket{tokens: float64(l.burst), last: now}
		l.buckets[key] = bucket
	}
	elapsed := now.Sub(bucket.last).Seconds()
	if elapsed > 0 {
		bucket.tokens = math.Min(float64(l.burst), bucket.tokens+elapsed*float64(l.rps))
	}
	bucket.last = now
	decision := rateDecision{Limit: l.burst}
	if bucket.tokens >= 1 {
		bucket.tokens--
		decision.Allowed = true
	} else {
		wait := (1 - bucket.tokens) / float64(l.rps)
		seconds := int(math.Ceil(wait))
		if seconds < 1 {
			seconds = 1
		}
		decision.RetryAfterSeconds = seconds
	}
	if bucket.tokens < 0 {
		bucket.tokens = 0
	}
	decision.Remaining = int(math.Floor(bucket.tokens))
	if decision.Remaining < 0 {
		decision.Remaining = 0
	}
	fullIn := (float64(l.burst) - bucket.tokens) / float64(l.rps)
	if fullIn < 0 {
		fullIn = 0
	}
	decision.ResetUnix = now.Add(time.Duration(fullIn * float64(time.Second))).Unix()
	return decision
}

func (l *RateLimiter) maybeCleanupLocked(now time.Time) {
	if now.Sub(l.lastCleanup) < rateLimitCleanupInterval && len(l.buckets) < l.maxBuckets {
		return
	}
	l.lastCleanup = now
	for key, bucket := range l.buckets {
		if now.Sub(bucket.last) >= l.idleTTL {
			delete(l.buckets, key)
		}
	}
	if len(l.buckets) < l.maxBuckets {
		return
	}
	keys := make([]string, 0, len(l.buckets))
	for key := range l.buckets {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		return l.buckets[keys[i]].last.Before(l.buckets[keys[j]].last)
	})
	target := l.maxBuckets * 9 / 10
	for _, key := range keys[:len(keys)-target] {
		delete(l.buckets, key)
	}
}

func (a API) buildRateLimiter() *RateLimiter {
	if a.RateLimiter != nil {
		return a.RateLimiter
	}
	if a.RateLimitRPS < 1 {
		return nil
	}
	return NewRateLimiter(a.RateLimitRPS, a.RateLimitBurst)
}

func (a API) buildAuthRateLimiter() *RateLimiter {
	if a.AuthRateLimiter != nil {
		return a.AuthRateLimiter
	}
	if a.AuthRateLimitRPS < 1 {
		return nil
	}
	return NewRateLimiter(a.AuthRateLimitRPS, a.AuthRateLimitBurst)
}

func (a API) buildAuthSessionRateLimiter() *RateLimiter {
	if a.AuthSessionRateLimiter != nil {
		return a.AuthSessionRateLimiter
	}
	if a.AuthSessionRateLimitRPS < 1 {
		return nil
	}
	return NewRateLimiter(a.AuthSessionRateLimitRPS, a.AuthSessionRateLimitBurst)
}

// rateLimitAuth limits the credential endpoints (/auth/tenant/login,
// /auth/admin/login, /auth/logout) per client IP. It is a separate bucket map
// from the tenant/admin limits so login attempts never consume the
// authenticated buckets and vice versa.
func (a API) rateLimitAuth(limiter *RateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limiter == nil {
			c.Next()
			return
		}
		a.enforceRateLimit(c, limiter, "auth:"+c.ClientIP())
	}
}

// rateLimitAuthSession limits GET /auth/session per client IP in its own
// bucket, keyed separately from the login bucket. The Studio BFF resolves the
// session server-side for every browser, so all browsers share the Studio
// egress IP; this bucket is deliberately larger (and independently
// configurable) than the login bucket.
func (a API) rateLimitAuthSession(limiter *RateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limiter == nil {
			c.Next()
			return
		}
		a.enforceRateLimit(c, limiter, "auth-session:"+c.ClientIP())
	}
}

// rateLimitTenant limits /v1/* per authenticated tenant. Bearer keys and
// browser sessions of the same tenant share one bucket because the key is the
// authenticated tenant ID, not the credential.
func (a API) rateLimitTenant(limiter *RateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limiter == nil {
			c.Next()
			return
		}
		a.enforceRateLimit(c, limiter, "tenant:"+tenant(c))
	}
}

// rateLimitAdmin limits /admin/v1/* in one shared admin bucket; the admin
// token and admin browser sessions share it.
func (a API) rateLimitAdmin(limiter *RateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		if limiter == nil {
			c.Next()
			return
		}
		a.enforceRateLimit(c, limiter, "admin")
	}
}

func (a API) enforceRateLimit(c *gin.Context, limiter *RateLimiter, key string) {
	decision := limiter.Allow(key)
	c.Header("X-RateLimit-Limit", strconv.Itoa(decision.Limit))
	c.Header("X-RateLimit-Remaining", strconv.Itoa(decision.Remaining))
	c.Header("X-RateLimit-Reset", strconv.FormatInt(decision.ResetUnix, 10))
	if !decision.Allowed {
		retry := decision.RetryAfterSeconds
		if retry < 1 {
			retry = 1
		}
		c.Header("Retry-After", strconv.Itoa(retry))
		c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
		return
	}
	c.Next()
}
