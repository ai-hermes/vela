-- Tenant token ledger (docs/tenant-quotas.md §5).
--
-- The charge statement advances the per-request high-water mark and returns
-- the exact delta in one atomic statement. A repeated or lower cumulative
-- total returns no row, so retries and overlapping observations never
-- double-count. The row lock is taken here as well so the delta is always
-- computed against the latest committed charge.

-- name: ChargeTenantTokenUsage :one
WITH current AS (
    SELECT req.tenant_id, req.quota_charged_tokens
    FROM vela.agent_requests req
    WHERE req.id = $1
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
FROM charged;

-- name: AddTenantTokenUsage :exec
INSERT INTO vela.tenant_token_usage (tenant_id, day, used_tokens)
VALUES ($1, ($2::timestamptz AT TIME ZONE 'UTC')::date, $3)
ON CONFLICT (tenant_id, day) DO UPDATE
   SET used_tokens = vela.tenant_token_usage.used_tokens + EXCLUDED.used_tokens;

-- Ledger rows older than 90 UTC days are removed by the existing hourly
-- cleanup loop.
-- name: DeleteExpiredTenantTokenUsage :execrows
DELETE FROM vela.tenant_token_usage
WHERE day < ((now() AT TIME ZONE 'UTC')::date - 90);
