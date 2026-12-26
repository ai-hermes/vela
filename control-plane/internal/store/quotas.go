package store

import (
	"context"
	"errors"
	"fmt"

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
	if _, err := s.queries.UpsertTenantQuota(ctx, db.UpsertTenantQuotaParams{
		TenantID:           tenantID,
		MaxConcurrentSet:   patch.MaxConcurrent.Set,
		MaxConcurrentValue: quotaPatchValue(patch.MaxConcurrent),
		RPMSet:             patch.RPM.Set,
		RPMValue:           quotaPatchValue(patch.RPM),
		DailyTokensSet:     patch.DailyTokens.Set,
		DailyTokensValue:   quotaPatchValue(patch.DailyTokens),
		UpdatedBy:          updatedBy,
	}); err != nil {
		return domain.TenantQuota{}, fmt.Errorf("update tenant quota: %w", err)
	}
	return s.TenantQuota(ctx, tenantID)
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
