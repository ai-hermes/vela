package provision

import (
	"testing"
	"time"
)

func TestEmergencyStopThresholds(t *testing.T) {
	t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "")
	t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "")
	maxFailures, timeout, err := emergencyStopThresholds(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if maxFailures != defaultEmergencyStopMaxFailures || timeout != defaultEmergencyStopFailureTimeout {
		t.Fatalf("defaults = (%d, %s), want (%d, %s)",
			maxFailures, timeout, defaultEmergencyStopMaxFailures, defaultEmergencyStopFailureTimeout)
	}

	t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "7")
	t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "3m")
	maxFailures, timeout, err = emergencyStopThresholds(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if maxFailures != 7 || timeout != 3*time.Minute {
		t.Fatalf("configured thresholds = (%d, %s), want (7, 3m)", maxFailures, timeout)
	}

	for _, test := range []struct {
		name string
		set  func()
		arg  func() (int, time.Duration)
	}{
		{
			name: "zero max failures",
			set:  func() { t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "0") },
			arg:  func() (int, time.Duration) { return 0, time.Minute },
		},
		{
			name: "invalid max failures",
			set:  func() { t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "many") },
			arg:  func() (int, time.Duration) { return 0, time.Minute },
		},
		{
			name: "zero timeout",
			set:  func() { t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "0s") },
			arg:  func() (int, time.Duration) { return 3, 0 },
		},
		{
			name: "invalid timeout",
			set:  func() { t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "soon") },
			arg:  func() (int, time.Duration) { return 3, 0 },
		},
		{
			name: "negative explicit threshold",
			set:  func() {},
			arg:  func() (int, time.Duration) { return -1, time.Minute },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("CONTROL_EMERGENCY_STOP_MAX_FAILURES", "7")
			t.Setenv("CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT", "3m")
			test.set()
			maxFailures, timeout := test.arg()
			if _, _, err := emergencyStopThresholds(maxFailures, timeout); err == nil {
				t.Fatal("expected threshold validation error")
			}
		})
	}
}
