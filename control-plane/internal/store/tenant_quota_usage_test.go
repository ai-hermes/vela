package store

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestChargeTenantQuotaUsageTxRequiresObservationTime(t *testing.T) {
	store := &Store{}
	if _, err := store.chargeTenantQuotaUsageTx(context.Background(), nil, uuid.New(), 10, time.Time{}); err == nil {
		t.Fatal("zero observation time must be rejected so usage cannot land on an arbitrary UTC day")
	}
}

func TestChargeTenantQuotaUsageTxIgnoresNonPositiveTotals(t *testing.T) {
	store := &Store{}
	charged, err := store.chargeTenantQuotaUsageTx(context.Background(), nil, uuid.New(), 0, time.Now())
	if err != nil {
		t.Fatalf("zero total: %v", err)
	}
	if charged != 0 {
		t.Fatalf("zero total charged %d tokens", charged)
	}
}
