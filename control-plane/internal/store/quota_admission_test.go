package store

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestTenantQuotaRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 26, 23, 59, 58, int(250*time.Millisecond), time.UTC)
	timestamp := func(value time.Time) pgtype.Timestamptz {
		return pgtype.Timestamptz{Time: value, Valid: true}
	}
	if got := rpmRetryAfter(timestamp(now), timestamp(now.Add(-59*time.Second))); got != 1 {
		t.Fatalf("rpm retry at window edge = %d, want 1", got)
	}
	if got := rpmRetryAfter(timestamp(now), timestamp(now.Add(-30*time.Second))); got != 30 {
		t.Fatalf("rpm retry = %d, want 30", got)
	}
	if got := utcDayRetryAfter(now); got != 2 {
		t.Fatalf("daily token retry = %d, want 2", got)
	}
	if got := utcDayRetryAfter(now.Add(750 * time.Millisecond)); got != 1 {
		t.Fatalf("daily token retry before midnight = %d, want 1", got)
	}
}
