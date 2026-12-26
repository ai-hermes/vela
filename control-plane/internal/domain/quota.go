package domain

const (
	DefaultTenantQuotaMaxConcurrent = 16
	DefaultTenantQuotaRPM           = 60
	DefaultTenantQuotaDailyTokens   = int64(10_000_000)
)

// TenantQuotaLimits are the effective per-tenant quota values. Zero disables
// the corresponding dimension.
type TenantQuotaLimits struct {
	MaxConcurrent int
	RPM           int
	DailyTokens   int64
}

// DefaultTenantQuotaLimits returns the recommended global defaults, which
// CONTROL_TENANT_QUOTA_* and the admin quota API can override.
func DefaultTenantQuotaLimits() TenantQuotaLimits {
	return TenantQuotaLimits{
		MaxConcurrent: DefaultTenantQuotaMaxConcurrent,
		RPM:           DefaultTenantQuotaRPM,
		DailyTokens:   DefaultTenantQuotaDailyTokens,
	}
}

// TenantQuotaOverrides are the per-tenant overrides. A nil field uses the
// global default; a non-nil zero explicitly disables that dimension.
type TenantQuotaOverrides struct {
	MaxConcurrent *int
	RPM           *int
	DailyTokens   *int64
}

// Effective resolves the overrides against the global defaults.
func (o TenantQuotaOverrides) Effective(defaults TenantQuotaLimits) TenantQuotaLimits {
	limits := defaults
	if o.MaxConcurrent != nil {
		limits.MaxConcurrent = *o.MaxConcurrent
	}
	if o.RPM != nil {
		limits.RPM = *o.RPM
	}
	if o.DailyTokens != nil {
		limits.DailyTokens = *o.DailyTokens
	}
	return limits
}

// TenantQuotaUsage is a point-in-time usage snapshot for one tenant.
type TenantQuotaUsage struct {
	Concurrent  int64
	RPM         int64
	DailyTokens int64
	// Day is the UTC natural day of DailyTokens, formatted YYYY-MM-DD.
	Day string
}

// TenantQuota is the admin view of one tenant's quota configuration and
// current usage.
type TenantQuota struct {
	Effective TenantQuotaLimits
	Overrides TenantQuotaOverrides
	Usage     TenantQuotaUsage
}

// TenantQuotaOverridePatch is one field of a partial update. Set=false leaves
// the stored value unchanged; Set=true with Value nil resets it to NULL.
type TenantQuotaOverridePatch struct {
	Set   bool
	Value *int64
}

// TenantQuotaPatch is a partial update of the per-tenant overrides.
type TenantQuotaPatch struct {
	MaxConcurrent TenantQuotaOverridePatch
	RPM           TenantQuotaOverridePatch
	DailyTokens   TenantQuotaOverridePatch
}
