// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source:
// queries/tenant_token_usage.sql.

package db

import (
	"context"
	"time"

	"github.com/google/uuid"
)

const chargeTenantTokenUsage = `-- name: ChargeTenantTokenUsage :one
WITH current AS (
    SELECT tenant_id, quota_charged_tokens
    FROM vela.agent_requests
    WHERE id = $1
    FOR UPDATE
), charged AS (
    UPDATE vela.agent_requests r
       SET quota_charged_tokens = r.quota_charged_tokens + GREATEST($2::bigint - r.quota_charged_tokens, 0)
      FROM current c
     WHERE r.id = $1
       AND r.quota_charged_tokens < $2::bigint
    RETURNING r.tenant_id, GREATEST($2::bigint - c.quota_charged_tokens, 0)::bigint AS delta
)
SELECT tenant_id, delta
FROM charged
`

type ChargeTenantTokenUsageParams struct {
	ID          uuid.UUID `json:"id"`
	TotalTokens int64     `json:"total_tokens"`
}

type ChargeTenantTokenUsageRow struct {
	TenantID string `json:"tenant_id"`
	Delta    int64  `json:"delta"`
}

func (q *Queries) ChargeTenantTokenUsage(ctx context.Context, arg ChargeTenantTokenUsageParams) (ChargeTenantTokenUsageRow, error) {
	row := q.db.QueryRow(ctx, chargeTenantTokenUsage, arg.ID, arg.TotalTokens)
	var i ChargeTenantTokenUsageRow
	err := row.Scan(&i.TenantID, &i.Delta)
	return i, err
}

const addTenantTokenUsage = `-- name: AddTenantTokenUsage :exec
INSERT INTO vela.tenant_token_usage (tenant_id, day, used_tokens)
VALUES ($1, ($2::timestamptz AT TIME ZONE 'UTC')::date, $3)
ON CONFLICT (tenant_id, day) DO UPDATE
   SET used_tokens = vela.tenant_token_usage.used_tokens + EXCLUDED.used_tokens
`

type AddTenantTokenUsageParams struct {
	TenantID   string    `json:"tenant_id"`
	ObservedAt time.Time `json:"observed_at"`
	Delta      int64     `json:"delta"`
}

func (q *Queries) AddTenantTokenUsage(ctx context.Context, arg AddTenantTokenUsageParams) error {
	_, err := q.db.Exec(ctx, addTenantTokenUsage, arg.TenantID, arg.ObservedAt, arg.Delta)
	return err
}

const deleteExpiredTenantTokenUsage = `-- name: DeleteExpiredTenantTokenUsage :execrows
DELETE FROM vela.tenant_token_usage
WHERE day < ((now() AT TIME ZONE 'UTC')::date - 90)
`

func (q *Queries) DeleteExpiredTenantTokenUsage(ctx context.Context) (int64, error) {
	result, err := q.db.Exec(ctx, deleteExpiredTenantTokenUsage)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
