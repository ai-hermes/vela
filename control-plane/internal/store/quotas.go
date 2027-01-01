package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
)

// TenantQuota returns the tenant's effective limits, overrides, and a
// point-in-time usage snapshot.
func (s *Store) TenantQuota(ctx context.Context, tenantID string) (domain.TenantQuota, error) {
	overrides, err := s.tenantQuotaOverrides(ctx, tenantID)
	if err != nil {
		return domain.TenantQuota{}, err
	}
	usage, err := s.tenantQuotaUsage(ctx, tenantID)
	if err != nil {
		return domain.TenantQuota{}, err
	}
	return domain.TenantQuota{
		Effective: overrides.Effective(s.quotaDefaults),
		Overrides: overrides,
		Usage:     usage,
	}, nil
}

func (s *Store) tenantQuotaOverrides(ctx context.Context, tenantID string) (domain.TenantQuotaOverrides, error) {
	row, err := s.queries.GetTenantQuotaOverrides(ctx, tenantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.TenantQuotaOverrides{}, nil
	}
	if err != nil {
		return domain.TenantQuotaOverrides{}, fmt.Errorf("get tenant quota overrides: %w", err)
	}
	return tenantQuotaOverridesFromDB(row), nil
}

func (s *Store) tenantQuotaUsage(ctx context.Context, tenantID string) (domain.TenantQuotaUsage, error) {
	row, err := s.queries.GetTenantQuotaUsage(ctx, tenantID)
	if err != nil {
		return domain.TenantQuotaUsage{}, fmt.Errorf("get tenant quota usage: %w", err)
	}
	return domain.TenantQuotaUsage{
		Concurrent:  row.Concurrent,
		RPM:         row.RPM,
		DailyTokens: row.DailyTokens,
		Day:         row.Day,
	}, nil
}

// UpdateTenantQuota applies a partial override update and returns the
// resulting quota view.
func (s *Store) UpdateTenantQuota(ctx context.Context, tenantID string, patch domain.TenantQuotaPatch, updatedBy string) (domain.TenantQuota, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.TenantQuota{}, fmt.Errorf("begin tenant quota update for %q: %w", tenantID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := lockTenantQuotaTransitionTx(ctx, tx, tenantID, true); err != nil {
		return domain.TenantQuota{}, err
	}
	q := s.queries.WithTx(tx)
	var previous db.TenantQuotaOverrideRow
	if s.businessAudit {
		previous, err = q.LockTenantQuotaOverrides(ctx, tenantID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return domain.TenantQuota{}, fmt.Errorf("read prior tenant quota: %w", err)
		}
	}
	row, err := q.UpsertTenantQuota(ctx, db.UpsertTenantQuotaParams{
		TenantID:           tenantID,
		MaxConcurrentSet:   patch.MaxConcurrent.Set,
		MaxConcurrentValue: quotaPatchValue(patch.MaxConcurrent),
		RPMSet:             patch.RPM.Set,
		RPMValue:           quotaPatchValue(patch.RPM),
		DailyTokensSet:     patch.DailyTokens.Set,
		DailyTokensValue:   quotaPatchValue(patch.DailyTokens),
		UpdatedBy:          updatedBy,
	})
	if err != nil {
		return domain.TenantQuota{}, fmt.Errorf("update tenant quota: %w", err)
	}
	overrides := tenantQuotaOverridesFromDB(row)
	usage, err := q.GetTenantQuotaUsage(ctx, tenantID)
	if err != nil {
		return domain.TenantQuota{}, fmt.Errorf("get tenant quota usage: %w", err)
	}
	result := domain.TenantQuota{
		Effective: overrides.Effective(s.quotaDefaults),
		Overrides: overrides,
		Usage: domain.TenantQuotaUsage{
			Concurrent: usage.Concurrent, RPM: usage.RPM,
			DailyTokens: usage.DailyTokens, Day: usage.Day,
		},
	}
	if s.businessAudit {
		changed := make([]string, 0, 3)
		if previous.MaxConcurrent != row.MaxConcurrent {
			changed = append(changed, "maxConcurrent")
		}
		if previous.RPM != row.RPM {
			changed = append(changed, "rpm")
		}
		if previous.DailyTokens != row.DailyTokens {
			changed = append(changed, "dailyTokens")
		}
		if err := s.enqueueAdminAudit(ctx, tx, tenantID, "tenant_quota.update", audit.ResultSuccess, updatedBy,
			map[string]any{"changedFields": changed}); err != nil {
			return domain.TenantQuota{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		if s.businessAudit {
			s.reportBusinessAuditFailure("tenant_quota.update")
		}
		return domain.TenantQuota{}, fmt.Errorf("commit tenant quota update for %q: %w", tenantID, err)
	}
	return result, nil
}

func quotaPatchValue(patch domain.TenantQuotaOverridePatch) *int64 {
	if patch.Value == nil {
		return nil
	}
	return patch.Value
}

func tenantQuotaOverridesFromDB(row db.TenantQuotaOverrideRow) domain.TenantQuotaOverrides {
	var overrides domain.TenantQuotaOverrides
	if row.MaxConcurrent.Valid {
		value := int(row.MaxConcurrent.Int32)
		overrides.MaxConcurrent = &value
	}
	if row.RPM.Valid {
		value := int(row.RPM.Int32)
		overrides.RPM = &value
	}
	if row.DailyTokens.Valid {
		value := row.DailyTokens.Int64
		overrides.DailyTokens = &value
	}
	return overrides
}
