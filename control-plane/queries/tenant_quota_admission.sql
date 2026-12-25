-- Admission-time usage uses the DB clock read after the tenant advisory lock.
-- The natural-key replay has already been repeated by the caller.
-- name: GetTenantQuotaAdmissionUsage :one
WITH db_now AS MATERIALIZED (SELECT clock_timestamp() AS now),
rpm_window AS (
    SELECT count(*)::bigint AS requests, min(r.created_at) AS oldest_created_at
    FROM vela.agent_requests r
    WHERE r.tenant_id = $1
      AND r.created_at >= (SELECT now - interval '60 seconds' FROM db_now)
      AND r.created_at < (SELECT now FROM db_now)
),
today_tokens AS (
    SELECT COALESCE((
        SELECT u.used_tokens
        FROM vela.tenant_token_usage u
        WHERE u.tenant_id = $1
          AND u.day = ((SELECT now FROM db_now) AT TIME ZONE 'UTC')::date
    ), 0)::bigint AS used
)
SELECT (SELECT now FROM db_now)::timestamptz AS observed_at,
       (SELECT count(*)::bigint
          FROM vela.agent_requests r
         WHERE r.tenant_id = $1
           AND r.status IN ('queued', 'admitted')
           AND (r.status = 'queued' OR r.runtime_state IS DISTINCT FROM 'interrupted')) AS concurrent,
       rpm_window.requests AS rpm,
       rpm_window.oldest_created_at::timestamptz AS oldest_created_at,
       today_tokens.used AS daily_tokens
FROM rpm_window CROSS JOIN today_tokens;
