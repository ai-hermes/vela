package provision

import (
	"testing"
	"time"
)

func TestEmergencyStopThresholds(t *testing.T) {
	maxFailures, timeout, err := emergencyStopThresholds(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if maxFailures != defaultEmergencyStopMaxFailures || timeout != defaultEmergencyStopFailureTimeout {
		t.Fatalf("defaults = (%d, %s), want (%d, %s)",
			maxFailures, timeout, defaultEmergencyStopMaxFailures, defaultEmergencyStopFailureTimeout)
	}

	maxFailures, timeout, err = emergencyStopThresholds(7, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if maxFailures != 7 || timeout != 3*time.Minute {
		t.Fatalf("configured thresholds = (%d, %s), want (7, 3m)", maxFailures, timeout)
	}

	for _, test := range []struct {
		name           string
		maxFailures    int
		failureTimeout time.Duration
	}{
		{name: "negative max failures", maxFailures: -1, failureTimeout: time.Minute},
		{name: "negative timeout", maxFailures: 3, failureTimeout: -time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, _, err := emergencyStopThresholds(test.maxFailures, test.failureTimeout); err == nil {
				t.Fatal("expected threshold validation error")
			}
		})
	}
}

func TestEmergencyOrphanBackoffIsBounded(t *testing.T) {
	for _, test := range []struct {
		attempts int
		want     time.Duration
	}{
		{attempts: 1, want: 10 * time.Millisecond},
		{attempts: 2, want: 20 * time.Millisecond},
		{attempts: 3, want: 40 * time.Millisecond},
		{attempts: 4, want: 50 * time.Millisecond},
		{attempts: 20, want: 50 * time.Millisecond},
	} {
		if got := emergencyOrphanBackoff(test.attempts, 10*time.Millisecond, 50*time.Millisecond); got != test.want {
			t.Fatalf("backoff(%d) = %s, want %s", test.attempts, got, test.want)
		}
	}
	if got := emergencyOrphanBackoff(2, 2*time.Second, time.Second); got != 2*time.Second {
		t.Fatalf("backoff with max below base = %s, want base", got)
	}
}
