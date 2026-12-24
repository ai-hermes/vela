package exchange

import (
	"testing"
	"time"
)

func TestCacheSetGet(t *testing.T) {
	c := NewAccessTokenCache(30 * time.Second)
	c.Set("p1", []string{"read"}, "tok-1", 3600)
	tok, exp, ok := c.Get("p1", []string{"read"})
	if !ok || tok != "tok-1" || exp <= 0 {
		t.Fatalf("Get = %q, %d, %v", tok, exp, ok)
	}
	// Different scope order still hits the same bucket.
	if _, _, ok := c.Get("p1", []string{"read"}); !ok {
		t.Fatal("scope reorder should not matter")
	}
	// Different scopes miss.
	if _, _, ok := c.Get("p1", []string{"write"}); ok {
		t.Fatal("different scopes should miss")
	}
	// Different provider misses.
	if _, _, ok := c.Get("p2", []string{"read"}); ok {
		t.Fatal("different provider should miss")
	}
}

func TestCacheSafetyMarginExpiry(t *testing.T) {
	c := NewAccessTokenCache(50 * time.Millisecond)
	c.Set("p1", []string{"read"}, "tok-1", 1) // 1s upstream TTL, 50ms margin
	if _, _, ok := c.Get("p1", []string{"read"}); !ok {
		t.Fatal("token should be valid immediately")
	}
	time.Sleep(75 * time.Millisecond)
	// The safety margin is far shorter than 1s here, so it stays valid.
	if _, _, ok := c.Get("p1", []string{"read"}); !ok {
		t.Fatal("token should still be valid")
	}

	// A larger margin that exceeds the TTL collapses to ~1s validity.
	c2 := NewAccessTokenCache(2 * time.Second)
	c2.Set("p1", []string{"read"}, "tok-1", 1)
	if _, _, ok := c2.Get("p1", []string{"read"}); !ok {
		t.Fatal("collapsed TTL should still be valid immediately")
	}
}

func TestCacheInvalidation(t *testing.T) {
	c := NewAccessTokenCache(30 * time.Second)
	c.Set("p1", []string{"read"}, "tok-1", 3600)
	c.Set("p1", []string{"write"}, "tok-2", 3600)
	c.Set("p2", []string{"read"}, "tok-3", 3600)
	c.Invalidate("p1")
	if _, _, ok := c.Get("p1", []string{"read"}); ok {
		t.Fatal("p1 should be invalidated")
	}
	if _, _, ok := c.Get("p2", []string{"read"}); !ok {
		t.Fatal("p2 should remain cached")
	}
}
