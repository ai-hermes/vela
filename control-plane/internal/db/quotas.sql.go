// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/quotas.sql.

package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

const tenantQuotaOverrideColumns = `max_concurrent, rpm, daily_tokens, updated_by, updated_at`

type TenantQuotaOverrideRow struct {
	MaxConcurrent pgtype.Int4
	RPM           pgtype.Int4
	DailyTokens   pgtype.Int8
	UpdatedBy     string
	UpdatedAt     time.Time
}

func scanTenantQuotaOverride(row interface{ Scan(...any) error }) (TenantQuotaOverrideRow, error) {
	var i TenantQuotaOverrideRow
	err := row.Scan(&i.MaxConcurrent, &i.RPM, &i.DailyTokens, &i.UpdatedBy, &i.UpdatedAt)
	return i, err
}

const getTenantQuotaOverrides = `-- name: GetTenantQuotaOverrides :one
SELECT ` + tenantQuotaOverrideColumns + `
FROM vela.tenant_quotas
WHERE tenant_id = $1
`

func (q *Queries) GetTenantQuotaOverrides(ctx context.Context, tenantID string) (TenantQuotaOverrideRow, error) {
	return scanTenantQuotaOverride(q.db.QueryRow(ctx, getTenantQuotaOverrides, tenantID))
}

const lockTenantQuotaOverrides = `-- name: LockTenantQuotaOverrides :one
SELECT ` + tenantQuotaOverrideColumns + `
FROM vela.tenant_quotas
WHERE tenant_id = $1
FOR UPDATE
`

func (q *Queries) LockTenantQuotaOverrides(ctx context.Context, tenantID string) (TenantQuotaOverrideRow, error) {
	return scanTenantQuotaOverride(q.db.QueryRow(ctx, lockTenantQuotaOverrides, tenantID))
}

type TenantQuotaUsageRow struct {
	Concurrent  int64
	RPM         int64
	DailyTokens int64
	Day         string
}

const getTenantQuotaUsage = `-- name: GetTenantQuotaUsage :one
SELECT
    (SELECT count(*)
       FROM vela.agent_requests r
      WHERE r.tenant_id = $1
        AND r.status IN ('queued', 'admitted')
        AND NOT (r.status = 'admitted'
                 AND r.runtime_state IS NOT DISTINCT FROM 'interrupted'))::bigint AS concurrent,
    (SELECT count(*)
       FROM vela.agent_requests r
      WHERE r.tenant_id = $1
        AND r.created_at >= now() - interval '60 seconds'
        AND r.created_at < now())::bigint AS rpm,
    COALESCE((SELECT u.used_tokens
                FROM vela.tenant_token_usage u
               WHERE u.tenant_id = $1
                 AND u.day = (now() AT TIME ZONE 'UTC')::date), 0)::bigint AS daily_tokens,
    to_char((now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD') AS day
`

func (q *Queries) GetTenantQuotaUsage(ctx context.Context, tenantID string) (TenantQuotaUsageRow, error) {
	var i TenantQuotaUsageRow
	err := q.db.QueryRow(ctx, getTenantQuotaUsage, tenantID).Scan(
		&i.Concurrent, &i.RPM, &i.DailyTokens, &i.Day,
	)
	return i, err
}

const upsertTenantQuota = `-- name: UpsertTenantQuota :one
INSERT INTO vela.tenant_quotas AS q
    (tenant_id, max_concurrent, rpm, daily_tokens, updated_by)
VALUES ($1,
        CASE WHEN $2 THEN $3::integer ELSE NULL END,
        CASE WHEN $4 THEN $5::integer ELSE NULL END,
        CASE WHEN $6 THEN $7::bigint ELSE NULL END,
        $8)
ON CONFLICT (tenant_id) DO UPDATE SET
    max_concurrent = CASE WHEN $2 THEN $3::integer ELSE q.max_concurrent END,
    rpm            = CASE WHEN $4 THEN $5::integer ELSE q.rpm END,
    daily_tokens   = CASE WHEN $6 THEN $7::bigint ELSE q.daily_tokens END,
    updated_by     = EXCLUDED.updated_by,
    updated_at     = clock_timestamp()
RETURNING ` + tenantQuotaOverrideColumns + `
`

type UpsertTenantQuotaParams struct {
	TenantID           string
	MaxConcurrentSet   bool
	MaxConcurrentValue *int64
	RPMSet             bool
	RPMValue           *int64
	DailyTokensSet     bool
	DailyTokensValue   *int64
	UpdatedBy          string
}

func (q *Queries) UpsertTenantQuota(ctx context.Context, arg UpsertTenantQuotaParams) (TenantQuotaOverrideRow, error) {
	row := q.db.QueryRow(ctx, upsertTenantQuota,
		arg.TenantID,
		arg.MaxConcurrentSet, arg.MaxConcurrentValue,
		arg.RPMSet, arg.RPMValue,
		arg.DailyTokensSet, arg.DailyTokensValue,
		arg.UpdatedBy,
	)
	return scanTenantQuotaOverride(row)
}
