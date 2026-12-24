package exchange

import (
	"testing"
	"time"
)

func TestCacheSetGet(t *testing.T) {
	c := NewAccessTokenCache(30 * time.Second)
	c.Set("tenant-a", "p1", "v1", []string{"read"}, "tok-1", 3600)
	tok, exp, ok := c.Get("tenant-a", "p1", "v1", []string{"read"})
	if !ok || tok != "tok-1" || exp <= 0 {
		t.Fatalf("Get = %q, %d, %v", tok, exp, ok)
	}
	// Different scope order still hits the same bucket.
	if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"read"}); !ok {
		t.Fatal("scope reorder should not matter")
	}
	// Different scopes miss.
	if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"write"}); ok {
		t.Fatal("different scopes should miss")
	}
	// Different provider misses.
	if _, _, ok := c.Get("tenant-a", "p2", "v1", []string{"read"}); ok {
		t.Fatal("different provider should miss")
	}
	// Different tenant or provider version misses.
	if _, _, ok := c.Get("tenant-b", "p1", "v1", []string{"read"}); ok {
		t.Fatal("different tenant should miss")
	}
	if _, _, ok := c.Get("tenant-a", "p1", "v2", []string{"read"}); ok {
		t.Fatal("different provider version should miss")
	}
}

func TestCacheSafetyMarginExpiry(t *testing.T) {
	c := NewAccessTokenCache(50 * time.Millisecond)
	c.Set("tenant-a", "p1", "v1", []string{"read"}, "tok-1", 1) // 1s upstream TTL, 50ms margin
	if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"read"}); !ok {
		t.Fatal("token should be valid immediately")
	}
	time.Sleep(75 * time.Millisecond)
	if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"read"}); !ok {
		t.Fatal("token should still be valid")
	}

	// A safety margin that consumes the whole TTL must not cache at all.
	c2 := NewAccessTokenCache(2 * time.Second)
	c2.Set("tenant-a", "p1", "v1", []string{"read"}, "tok-1", 1)
	if _, _, ok := c2.Get("tenant-a", "p1", "v1", []string{"read"}); ok {
		t.Fatal("token with TTL <= safety margin should not be cached")
	}
}

func TestCacheDoesNotCacheUnknownExpiresIn(t *testing.T) {
	c := NewAccessTokenCache(30 * time.Second)
	for _, exp := range []int{0, -1} {
		c.Set("tenant-a", "p1", "v1", []string{"read"}, "tok", exp)
		if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"read"}); ok {
			t.Fatalf("expires_in=%d was cached", exp)
		}
	}
}

func TestCacheInvalidation(t *testing.T) {
	c := NewAccessTokenCache(30 * time.Second)
	c.Set("tenant-a", "p1", "v1", []string{"read"}, "tok-1", 3600)
	c.Set("tenant-a", "p1", "v1", []string{"write"}, "tok-2", 3600)
	c.Set("tenant-b", "p1", "v2", []string{"read"}, "tok-old-tenant", 3600)
	c.Set("tenant-a", "p2", "v1", []string{"read"}, "tok-3", 3600)
	c.Invalidate("p1")
	if _, _, ok := c.Get("tenant-a", "p1", "v1", []string{"read"}); ok {
		t.Fatal("p1 tenant-a should be invalidated")
	}
	if _, _, ok := c.Get("tenant-b", "p1", "v2", []string{"read"}); ok {
		t.Fatal("p1 other tenant/version should be invalidated")
	}
	if _, _, ok := c.Get("tenant-a", "p2", "v1", []string{"read"}); !ok {
		t.Fatal("p2 should remain cached")
	}
}
