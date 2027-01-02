package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	quotaConcurrent         = "concurrent"
	quotaRPM                = "rpm"
	quotaDailyTokens        = "daily_tokens"
	quotaConcurrentRetrySec = 5
)

// TenantQuotaExceeded identifies the first quota dimension rejected during
// tenant request or subagent admission. RetryAfter is measured in seconds.
type TenantQuotaExceeded struct {
	Quota      string
	RetryAfter int64
}

func (e *TenantQuotaExceeded) Error() string {
	return "tenant quota exceeded: " + e.Quota
}

// lockTenantQuotaTransitionTx coordinates admissions with quota configuration
// changes. Admissions hold the gate shared so unlimited submissions remain
// concurrent, while override mutations hold it exclusively to wait for all
// in-flight admissions that may have observed the previous configuration.
func lockTenantQuotaTransitionTx(ctx context.Context, tx pgx.Tx, tenantID string, exclusive bool) error {
	query := "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"
	if exclusive {
		query = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
	}
	if _, err := tx.Exec(ctx, query, "tenant-quota-transition:"+tenantID); err != nil {
		return fmt.Errorf("lock tenant quota configuration transition for %q: %w", tenantID, err)
	}
	return nil
}

// lockTenantQuotaTx serializes quota checks for one tenant only when at least
// one effective dimension is enabled. All admissions still hold the shared
// configuration transition gate until commit, so an admin cannot enable a
// limit between an unlimited admission's configuration read and its insert.
// After a true result, request creation must repeat its natural-key replay
// lookup before checking quota usage.
func lockTenantQuotaTx(ctx context.Context, tx pgx.Tx, q *db.Queries, tenantID string,
	defaults domain.TenantQuotaLimits) (bool, error) {
	if err := lockTenantQuotaTransitionTx(ctx, tx, tenantID, false); err != nil {
		return false, err
	}
	overrides, err := tenantQuotaOverridesAdmissionTx(ctx, q, tenantID)
	if err != nil {
		return false, err
	}
	limits := overrides.Effective(defaults)
	if limits.MaxConcurrent == 0 && limits.RPM == 0 && limits.DailyTokens == 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", "tenant-quota:"+tenantID); err != nil {
		return false, fmt.Errorf("lock tenant quota for %q: %w", tenantID, err)
	}
	return true, nil
}

func tenantQuotaOverridesAdmissionTx(ctx context.Context, q *db.Queries, tenantID string) (domain.TenantQuotaOverrides, error) {
	row, err := q.GetTenantQuotaOverrides(ctx, tenantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantQuotaOverrides{}, nil
	}
	if err != nil {
		return domain.TenantQuotaOverrides{}, fmt.Errorf("load tenant quota overrides for %q: %w", tenantID, err)
	}
	return tenantQuotaOverridesFromDB(row), nil
}

// PrecheckTenantQuota rejects clearly exhausted tenants without taking any
// advisory locks. It is used before dedicated Actor provisioning. Transactional
// admission remains authoritative because usage or configuration can change
// after this check.
func (s *Store) PrecheckTenantQuota(ctx context.Context, tenantID string) (*TenantQuotaExceeded, error) {
	return checkTenantQuotaTx(ctx, s.queries, tenantID, s.quotaDefaults)
}

// checkTenantQuotaTx evaluates the dimensions in contract order. Authoritative
// admission calls it under the tenant advisory lock. The nonlocking dedicated
// provisioning precheck uses the same configuration and usage queries.
func checkTenantQuotaTx(ctx context.Context, q *db.Queries, tenantID string,
	defaults domain.TenantQuotaLimits) (*TenantQuotaExceeded, error) {
	overrides, err := tenantQuotaOverridesAdmissionTx(ctx, q, tenantID)
	if err != nil {
		return nil, err
	}
	limits := overrides.Effective(defaults)
	if limits.MaxConcurrent == 0 && limits.RPM == 0 && limits.DailyTokens == 0 {
		return nil, nil
	}
	usage, err := q.GetTenantQuotaAdmissionUsage(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("read tenant quota admission usage for %q: %w", tenantID, err)
	}
	switch {
	case limits.MaxConcurrent > 0 && usage.Concurrent >= int64(limits.MaxConcurrent):
		return &TenantQuotaExceeded{Quota: quotaConcurrent, RetryAfter: quotaConcurrentRetrySec}, nil
	case limits.RPM > 0 && usage.Rpm >= int64(limits.RPM):
		return &TenantQuotaExceeded{Quota: quotaRPM, RetryAfter: rpmRetryAfter(usage.ObservedAt, usage.OldestCreatedAt)}, nil
	case limits.DailyTokens > 0 && usage.DailyTokens >= limits.DailyTokens:
		return &TenantQuotaExceeded{Quota: quotaDailyTokens, RetryAfter: utcDayRetryAfter(usage.ObservedAt.Time)}, nil
	}
	return nil, nil
}

// admitTenantRequestTx serializes new request admission and closes the
// natural-key replay race. A replay found after taking the lock is returned
// without quota evaluation; a new request returns either a rejection or nil.
func admitTenantRequestTx(ctx context.Context, tx pgx.Tx, q *db.Queries, tenantID string,
	agentID uuid.UUID, requestID, promptHash, aggregateID string,
	override domain.RunBudgetOverride, model *domain.ModelRef, defaults domain.TenantQuotaLimits) (*domain.Request, *TenantQuotaExceeded, error) {
	if err := lockEmergencyAdmission(ctx, tx, tenantID); err != nil {
		return nil, nil, err
	}
	if err := checkEmergencyAdmission(ctx, tx, tenantID); err != nil {
		var suspended *AdmissionSuspended
		if errors.As(err, &suspended) {
			replay, replayErr := requestReplayTx(ctx, q, tenantID, agentID, requestID, promptHash, aggregateID, override, model)
			if replay != nil || replayErr != nil {
				return replay, nil, replayErr
			}
		}
		return nil, nil, err
	}
	locked, err := lockTenantQuotaTx(ctx, tx, q, tenantID, defaults)
	if err != nil || !locked {
		return nil, nil, err
	}
	replay, err := requestReplayTx(ctx, q, tenantID, agentID, requestID, promptHash, aggregateID, override, model)
	if err != nil || replay != nil {
		return replay, nil, err
	}
	rejection, err := checkTenantQuotaTx(ctx, q, tenantID, defaults)
	if err != nil {
		return nil, nil, err
	}
	if rejection != nil {
		metrics.IncTenantQuotaRejection(rejection.Quota, "tenant")
	}
	return nil, rejection, nil
}

func rpmRetryAfter(now pgtype.Timestamptz, oldest pgtype.Timestamptz) int64 {
	if !now.Valid || !oldest.Valid {
		return 1
	}
	return ceilSeconds(oldest.Time.Add(time.Minute).Sub(now.Time))
}

func utcDayRetryAfter(now time.Time) int64 {
	now = now.UTC()
	next := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	return ceilSeconds(next.Sub(now))
}

func ceilSeconds(duration time.Duration) int64 {
	seconds := int64(math.Ceil(duration.Seconds()))
	if seconds < 1 {
		return 1
	}
	return seconds
}
