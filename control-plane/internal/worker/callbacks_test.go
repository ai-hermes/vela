package worker

import (
	"testing"
	"time"
)

func TestCallbackRetryDelayScheduleAndJitter(t *testing.T) {
	want := []time.Duration{
		time.Minute, 5 * time.Minute, 30 * time.Minute,
		2 * time.Hour, 6 * time.Hour, 12 * time.Hour,
	}
	for i, base := range want {
		if got := CallbackRetryDelay(i+1, nil); got != base {
			t.Fatalf("attempt %d delay = %v, want %v", i+1, got, base)
		}
		minDelay := time.Duration(float64(base) * 0.9)
		maxDelay := time.Duration(float64(base) * 1.1)
		if got := CallbackRetryDelay(i+1, func() float64 { return 0 }); got < minDelay || got > maxDelay {
			t.Fatalf("attempt %d min jitter delay = %v, want within [%v,%v]", i+1, got, minDelay, maxDelay)
		}
		if got := CallbackRetryDelay(i+1, func() float64 { return 0.999 }); got < minDelay || got > maxDelay {
			t.Fatalf("attempt %d max jitter delay = %v, want within [%v,%v]", i+1, got, minDelay, maxDelay)
		}
	}
	if got := CallbackRetryDelay(99, nil); got != 12*time.Hour {
		t.Fatalf("clamped delay = %v, want 12h", got)
	}
}
