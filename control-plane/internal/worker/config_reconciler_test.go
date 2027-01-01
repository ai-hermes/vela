package worker

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestConfigReconcilerRequiresTemplateCheck(t *testing.T) {
	r := ConfigReconciler{}
	if err := r.Reconcile(context.Background()); err == nil || !strings.Contains(err.Error(), "requires an Actor template check") {
		t.Fatalf("Reconcile without CheckTemplate: %v", err)
	}
}

func TestConfigTemplateCheckExpiresAndTracksGateAndEpoch(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	gate := domain.BindingConfigGate{Mode: "verify", SubstrateVersion: domain.ConfigImageVolumeVersion, MeasuredAt: now}
	b := domain.Binding{ID: uuid.New(), ActorUID: "actor-uid"}
	calls := 0
	r := ConfigReconciler{
		TemplateRecheckInterval: time.Minute,
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) {
			calls++
			return true, nil
		},
	}
	check := func(at time.Time, epoch int64, wantCalls int) {
		t.Helper()
		ok, err := r.checkTemplate(ctx, b, gate, epoch, at)
		if !ok || err != nil || calls != wantCalls {
			t.Fatalf("compatible=%v err=%v calls=%d want calls=%d", ok, err, calls, wantCalls)
		}
	}
	check(now, 1, 1)
	check(now.Add(time.Second), 1, 1)
	check(now.Add(time.Second), 2, 2)
	gate.MeasuredAt = now.Add(2 * time.Second)
	check(now.Add(2*time.Second), 2, 3)
	check(now.Add(61*time.Second), 2, 3)
	check(now.Add(62*time.Second), 2, 4)
	b.ActorUID = "replacement-uid"
	check(now.Add(63*time.Second), 2, 5)

	r.sweepTemplateChecks(now.Add(2*time.Minute + 3*time.Second))
	if len(r.templateChecks) != 0 {
		t.Fatal("expired checks were retained")
	}
}

func TestConfigTemplateCheckDoesNotCacheFailures(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	b := domain.Binding{ID: uuid.New(), ActorUID: "actor-uid"}
	gate := domain.BindingConfigGate{Mode: "verify", MeasuredAt: now}
	readErr := errors.New("Substrate unavailable")
	calls := 0
	r := ConfigReconciler{
		TemplateRecheckInterval: time.Minute,
		CheckTemplate: func(context.Context, domain.Binding) (bool, error) {
			calls++
			switch calls {
			case 1:
				return false, readErr
			case 2:
				return false, nil
			default:
				return true, nil
			}
		},
	}
	if ok, err := r.checkTemplate(ctx, b, gate, 1, now); ok || !errors.Is(err, readErr) {
		t.Fatalf("transient error: compatible=%v err=%v", ok, err)
	}
	if ok, err := r.checkTemplate(ctx, b, gate, 1, now); ok || err != nil {
		t.Fatalf("incompatible: compatible=%v err=%v", ok, err)
	}
	if ok, err := r.checkTemplate(ctx, b, gate, 1, now); !ok || err != nil || calls != 3 {
		t.Fatalf("retry: compatible=%v err=%v calls=%d", ok, err, calls)
	}
}
