package worker

import (
	"context"
	"errors"
	"testing"
	"time"
)

type cleanupOnlyStore struct {
	CallbackDeliveryStore
	dead, delivered int64
	ledgerRemoved   int64
	ledgerErr       error
	ledgerCalls     int
}

func (s *cleanupOnlyStore) CleanupCallbackDeliveries(context.Context) (int64, int64, error) {
	return s.dead, s.delivered, nil
}

func (s *cleanupOnlyStore) CleanupTenantTokenUsage(context.Context) (int64, error) {
	s.ledgerCalls++
	return s.ledgerRemoved, s.ledgerErr
}

func TestCleanupOnceAlsoPrunesTenantTokenUsage(t *testing.T) {
	store := &cleanupOnlyStore{dead: 2, delivered: 3, ledgerRemoved: 4}
	deliverer := &CallbackDeliverer{Store: store}
	if err := deliverer.CleanupOnce(context.Background()); err != nil {
		t.Fatalf("CleanupOnce: %v", err)
	}
	if store.ledgerCalls != 1 {
		t.Fatalf("tenant token cleanup calls = %d, want 1", store.ledgerCalls)
	}
}

func TestCleanupOnceSurfacesTenantTokenUsageError(t *testing.T) {
	store := &cleanupOnlyStore{ledgerErr: errors.New("ledger unavailable")}
	deliverer := &CallbackDeliverer{Store: store}
	if err := deliverer.CleanupOnce(context.Background()); err == nil {
		t.Fatal("CleanupOnce must surface the tenant token cleanup error")
	}
}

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
