package ratelimit

import (
	"testing"
)

func TestLimiterBurstAndRefill(t *testing.T) {
	l := New(1000, 3) // huge rate so only burst matters

	if !l.Allow("t", "p") || !l.Allow("t", "p") || !l.Allow("t", "p") {
		t.Fatal("first three requests should be allowed")
	}
	if l.Allow("t", "p") {
		t.Fatal("fourth request should be denied (burst exhausted)")
	}
	// Different provider has its own bucket.
	if !l.Allow("t", "other") {
		t.Fatal("different provider should have an independent bucket")
	}
	// Different tenant is isolated too.
	if !l.Allow("t2", "p") {
		t.Fatal("different tenant should have an independent bucket")
	}
}

func TestLimiterSlowRefill(t *testing.T) {
	l := New(10, 1) // 10 tokens/sec, burst 1
	if !l.Allow("t", "p") {
		t.Fatal("first allowed")
	}
	if l.Allow("t", "p") {
		t.Fatal("second immediately denied")
	}
}
