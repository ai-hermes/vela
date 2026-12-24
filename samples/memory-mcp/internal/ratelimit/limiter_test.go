package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucket(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	l := New(1, 2, func() time.Time { return now })

	if ok, _ := l.Allow("t\x00a"); !ok {
		t.Fatal("first call should pass")
	}
	if ok, _ := l.Allow("t\x00a"); !ok {
		t.Fatal("second call should pass")
	}
	ok, retry := l.Allow("t\x00a")
	if ok {
		t.Fatal("third immediate call should be limited")
	}
	if retry < time.Second || retry > 2*time.Second {
		t.Fatalf("unexpected retry-after %v", retry)
	}
	// Independent bucket key is unaffected.
	if ok, _ := l.Allow("t\x00b"); !ok {
		t.Fatal("other key should pass")
	}
	now = now.Add(time.Second)
	if ok, _ := l.Allow("t\x00a"); !ok {
		t.Fatal("refilled bucket should pass")
	}
	// Refill is capped at burst.
	now = now.Add(time.Hour)
	for i := 0; i < 2; i++ {
		if ok, _ := l.Allow("t\x00a"); !ok {
			t.Fatalf("burst call %d should pass", i)
		}
	}
	if ok, _ := l.Allow("t\x00a"); ok {
		t.Fatal("burst exhausted should limit")
	}
}
