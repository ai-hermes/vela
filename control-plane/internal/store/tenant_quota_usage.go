package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// chargeTenantQuotaUsageTx charges the delta between a request's cumulative
// reported usage and its quota high-water mark to the tenant ledger. The
// returned delta is the number of tokens charged by this call; the caller
// must publish it to metrics only after the transaction commits so a retried
// or rolled-back transaction never reports phantom usage.
//
// observedAt is the DB clock timestamp whose UTC natural day receives the
// tokens. Terminal-result staging must pass the staging DB clock so a lease
// that finishes after midnight cannot move the charge to the next day.
func (s *Store) chargeTenantQuotaUsageTx(ctx context.Context, q *db.Queries,
	requestID uuid.UUID, totalTokens int64, observedAt time.Time) (int64, error) {
	if totalTokens <= 0 {
		return 0, nil
	}
	if observedAt.IsZero() {
		return 0, errors.New("tenant token usage observation time is required")
	}
	charged, err := q.ChargeTenantTokenUsage(ctx, db.ChargeTenantTokenUsageParams{
		ID: requestID, TotalTokens: totalTokens,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("charge tenant token usage for request %s: %w", requestID, err)
	}
	if charged.Delta <= 0 {
		return 0, nil
	}
	if err := q.AddTenantTokenUsage(ctx, db.AddTenantTokenUsageParams{
		TenantID: charged.TenantID, ObservedAt: observedAt, Delta: charged.Delta,
	}); err != nil {
		return 0, fmt.Errorf("add tenant token usage for tenant %q: %w", charged.TenantID, err)
	}
	return charged.Delta, nil
}

// CleanupTenantTokenUsage removes ledger days older than 90 days. It runs on
// the existing hourly cleanup loop.
func (s *Store) CleanupTenantTokenUsage(ctx context.Context) (int64, error) {
	rows, err := s.queries.DeleteExpiredTenantTokenUsage(ctx)
	if err != nil {
		return 0, fmt.Errorf("delete expired tenant token usage: %w", err)
	}
	return rows, nil
}
