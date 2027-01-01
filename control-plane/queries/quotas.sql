-- Tenant quota overrides and usage snapshots (docs/tenant-quotas.md §3/§7).

-- name: GetTenantQuotaOverrides :one
SELECT max_concurrent, rpm, daily_tokens, updated_by, updated_at
FROM vela.tenant_quotas
WHERE tenant_id = $1;

-- name: LockTenantQuotaOverrides :one
SELECT max_concurrent, rpm, daily_tokens, updated_by, updated_at
FROM vela.tenant_quotas
WHERE tenant_id = $1
FOR UPDATE;

-- name: GetTenantQuotaUsage :one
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
    to_char((now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD') AS day;

-- name: UpsertTenantQuota :one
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
RETURNING max_concurrent, rpm, daily_tokens, updated_by, updated_at;
