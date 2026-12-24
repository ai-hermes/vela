-- Request callback endpoints (batch 5.2a, migration 022).

-- name: InsertCallbackEndpoint :one
INSERT INTO vela.callback_endpoints
    (id, tenant_id, agent_id, url, enabled, events, timeout_ms, secret_ciphertext, secret_key_version)
VALUES (sqlc.arg(id), sqlc.arg(tenant_id), sqlc.narg(agent_id), sqlc.arg(endpoint_url),
        sqlc.arg(enabled), sqlc.arg(events), sqlc.arg(timeout_ms),
        sqlc.arg(secret_ciphertext), sqlc.arg(secret_key_version))
RETURNING id, tenant_id, agent_id, url, enabled, events, timeout_ms,
          secret_ciphertext, secret_key_version, created_at, updated_at;

-- name: ListCallbackEndpoints :many
SELECT id, tenant_id, agent_id, url, enabled, events, timeout_ms,
       secret_ciphertext, secret_key_version, created_at, updated_at
FROM vela.callback_endpoints
WHERE tenant_id = sqlc.arg(tenant_id)
ORDER BY created_at, id;

-- name: GetCallbackEndpoint :one
SELECT id, tenant_id, agent_id, url, enabled, events, timeout_ms,
       secret_ciphertext, secret_key_version, created_at, updated_at
FROM vela.callback_endpoints
WHERE tenant_id = sqlc.arg(tenant_id) AND id = sqlc.arg(endpoint_id);

-- name: UpdateCallbackEndpoint :one
UPDATE vela.callback_endpoints
SET agent_id = sqlc.narg(agent_id),
    enabled = sqlc.arg(enabled),
    events = sqlc.arg(events),
    timeout_ms = sqlc.arg(timeout_ms),
    secret_ciphertext = sqlc.arg(secret_ciphertext),
    secret_key_version = sqlc.arg(secret_key_version),
    updated_at = clock_timestamp()
WHERE tenant_id = sqlc.arg(tenant_id) AND id = sqlc.arg(endpoint_id)
RETURNING id, tenant_id, agent_id, url, enabled, events, timeout_ms,
          secret_ciphertext, secret_key_version, created_at, updated_at;

-- name: DeleteCallbackEndpoint :execrows
DELETE FROM vela.callback_endpoints
WHERE tenant_id = sqlc.arg(tenant_id) AND id = sqlc.arg(endpoint_id);

-- name: ResolveCallbackEndpointForRequest :one
-- FOR KEY SHARE keeps the endpoint from being deleted between resolution and
-- request insert; a concurrent delete waits and then clears the reference via
-- ON DELETE SET NULL.
SELECT id
FROM vela.callback_endpoints
WHERE tenant_id = sqlc.arg(tenant_id)
  AND url = sqlc.arg(endpoint_url)
  AND enabled
  AND (agent_id IS NULL OR agent_id = sqlc.narg(agent_id))
LIMIT 1
FOR KEY SHARE;

-- Batch 5.2b outbox/delivery queries (hand-synced with internal/db/callbacks.sql.go).

-- name: InsertCallbackDelivery :exec
INSERT INTO vela.callback_deliveries
    (id, tenant_id, endpoint_id, request_id, event, dedupe_key, payload)
VALUES (sqlc.arg(id), sqlc.arg(tenant_id), sqlc.narg(endpoint_id), sqlc.arg(request_id),
        sqlc.arg(event), sqlc.arg(dedupe_key), sqlc.arg(payload))
ON CONFLICT (dedupe_key) DO NOTHING;

-- name: ListDueCallbackEndpointsForClaim :many
-- Endpoints already at their per-endpoint cap (in-flight delivering rows with
-- an active lease) are filtered out so they do not consume candidate slots and
-- starve later endpoints (docs/callbacks.md §6.1 endpoint isolation). The
-- per-endpoint cap correctness is still enforced by the in-transaction
-- CountInFlightCallbackDeliveries read under the endpoint row lock; this
-- predicate only keeps at-cap endpoints out of the candidate set.
-- Candidates are ordered by their earliest due delivery (MIN(next_attempt_at))
-- so endpoints with older due work get priority regardless of endpoint id;
-- e.id is only a deterministic tie-break. This avoids low-id endpoints
-- consistently winning limited claim slots and delaying other endpoints.
SELECT e.id
FROM vela.callback_endpoints e
WHERE EXISTS (
    SELECT 1
    FROM vela.callback_deliveries d
    WHERE d.endpoint_id = e.id
      AND d.status IN ('pending', 'delivering')
      AND d.next_attempt_at <= clock_timestamp()
      AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
)
AND (
    SELECT count(*)
    FROM vela.callback_deliveries f
    WHERE f.endpoint_id = e.id
      AND f.status = 'delivering'
      AND f.lease_until IS NOT NULL
      AND f.lease_until > clock_timestamp()
) < sqlc.arg(per_endpoint_cap)
ORDER BY (
    SELECT min(d.next_attempt_at)
    FROM vela.callback_deliveries d
    WHERE d.endpoint_id = e.id
      AND d.status IN ('pending', 'delivering')
      AND d.next_attempt_at <= clock_timestamp()
      AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
), e.id
FOR NO KEY UPDATE OF e SKIP LOCKED
LIMIT sqlc.arg(claim_limit);

-- name: CountInFlightCallbackDeliveries :one
SELECT count(*)
FROM vela.callback_deliveries
WHERE endpoint_id = sqlc.arg(endpoint_id)
  AND status = 'delivering'
  AND lease_until IS NOT NULL
  AND lease_until > clock_timestamp();

-- name: ListDueCallbackDeliveriesForEndpointForClaim :many
SELECT d.id, d.tenant_id, d.endpoint_id, d.request_id, d.event, d.dedupe_key,
       d.payload, d.status, d.attempts, d.next_attempt_at, d.lease_until,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       COALESCE(e.timeout_ms, 10000)::int AS timeout_ms
FROM vela.callback_deliveries d
LEFT JOIN vela.callback_endpoints e ON e.id = d.endpoint_id
WHERE d.endpoint_id = sqlc.arg(endpoint_id)
  AND d.status IN ('pending', 'delivering')
  AND d.next_attempt_at <= clock_timestamp()
  AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
ORDER BY d.next_attempt_at, d.id
FOR UPDATE OF d SKIP LOCKED
LIMIT sqlc.arg(claim_limit);

-- name: ListDueCallbackDeliveriesWithoutEndpointForClaim :many
SELECT d.id, d.tenant_id, d.endpoint_id, d.request_id, d.event, d.dedupe_key,
       d.payload, d.status, d.attempts, d.next_attempt_at, d.lease_until,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       10000::int AS timeout_ms
FROM vela.callback_deliveries d
WHERE d.endpoint_id IS NULL
  AND d.status IN ('pending', 'delivering')
  AND d.next_attempt_at <= clock_timestamp()
  AND (d.lease_until IS NULL OR d.lease_until < clock_timestamp())
ORDER BY d.next_attempt_at, d.id
FOR UPDATE OF d SKIP LOCKED
LIMIT sqlc.arg(claim_limit);

-- name: ClaimCallbackDelivery :one
UPDATE vela.callback_deliveries
SET status = 'delivering',
    lease_until = clock_timestamp() + make_interval(secs => (sqlc.arg(lease_millis)::double precision / 1000.0))
WHERE id = sqlc.arg(id)
RETURNING lease_until;

-- name: ReclaimExpiredCallbackDelivery :one
UPDATE vela.callback_deliveries
SET attempts = attempts + 1,
    last_error = 'timeout',
    status = CASE WHEN attempts + 1 >= sqlc.arg(max_attempts) THEN 'dead' ELSE 'delivering' END,
    lease_until = CASE
        WHEN attempts + 1 >= sqlc.arg(max_attempts) THEN NULL
        ELSE clock_timestamp() + make_interval(secs => (sqlc.arg(lease_millis)::double precision / 1000.0))
    END,
    dead_at = CASE
        WHEN attempts + 1 >= sqlc.arg(max_attempts) THEN clock_timestamp()
        ELSE NULL
    END
WHERE id = sqlc.arg(id) AND status = 'delivering'
RETURNING status, attempts, lease_until;

-- name: CompleteCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'delivered',
    attempts = attempts + 1,
    lease_until = NULL,
    last_error = NULL,
    last_status_code = sqlc.narg(last_status_code),
    delivered_at = clock_timestamp()
WHERE id = sqlc.arg(id) AND status = 'delivering' AND lease_until = sqlc.arg(lease_until);

-- name: RetryCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'pending',
    attempts = attempts + 1,
    lease_until = NULL,
    next_attempt_at = clock_timestamp() + make_interval(secs => sqlc.arg(delay_seconds)::double precision),
    last_error = sqlc.arg(last_error),
    last_status_code = sqlc.narg(last_status_code)
WHERE id = sqlc.arg(id) AND status = 'delivering' AND lease_until = sqlc.arg(lease_until);

-- name: DeadCallbackDelivery :execrows
UPDATE vela.callback_deliveries
SET status = 'dead',
    attempts = attempts + 1,
    lease_until = NULL,
    dead_at = clock_timestamp(),
    last_error = sqlc.arg(last_error),
    last_status_code = sqlc.narg(last_status_code)
WHERE id = sqlc.arg(id) AND status = 'delivering' AND lease_until = sqlc.arg(lease_until);

-- name: DeleteExpiredDeadCallbackDeliveries :execrows
DELETE FROM vela.callback_deliveries
WHERE status = 'dead'
  AND dead_at IS NOT NULL
  AND dead_at < clock_timestamp() - interval '30 days';

-- name: DeleteExpiredDeliveredCallbackDeliveries :execrows
DELETE FROM vela.callback_deliveries
WHERE status = 'delivered'
  AND delivered_at IS NOT NULL
  AND delivered_at < clock_timestamp() - interval '7 days';

-- name: CountPendingCallbackDeliveries :one
SELECT count(*)
FROM vela.callback_deliveries
WHERE status IN ('pending', 'delivering');

-- Batch 5.2c delivery listing and dead-letter redrive queries.

-- name: ListCallbackDeliveries :many
SELECT id, endpoint_id, request_id, event, status, attempts, last_error,
       last_status_code, created_at, delivered_at, dead_at
FROM vela.callback_deliveries
WHERE tenant_id = sqlc.arg(tenant_id)
  AND (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status)::text)
  AND (sqlc.narg(request_id)::uuid IS NULL OR request_id = sqlc.narg(request_id)::uuid)
  AND (sqlc.narg(endpoint_id)::uuid IS NULL OR endpoint_id = sqlc.narg(endpoint_id)::uuid)
  AND (sqlc.narg(event)::text IS NULL OR event = sqlc.narg(event)::text)
  AND (created_at, id) < (
      COALESCE(sqlc.narg(cursor_created_at)::timestamptz, 'infinity'::timestamptz),
      COALESCE(sqlc.narg(cursor_id)::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg(limit_count)::int;

-- name: GetCallbackDeliveryForRedrive :one
SELECT d.id, d.endpoint_id, d.request_id, d.event, d.status, d.attempts,
       d.last_error, d.last_status_code, d.created_at, d.delivered_at, d.dead_at,
       (e.id IS NOT NULL)::boolean AS endpoint_exists,
       COALESCE(e.enabled, false)::boolean AS endpoint_enabled
FROM vela.callback_deliveries d
LEFT JOIN vela.callback_endpoints e
  ON e.id = d.endpoint_id AND e.tenant_id = d.tenant_id
WHERE d.tenant_id = sqlc.arg(tenant_id) AND d.id = sqlc.arg(delivery_id)
FOR UPDATE OF d;

-- name: RedriveCallbackDelivery :one
UPDATE vela.callback_deliveries
SET status = 'pending',
    attempts = 0,
    next_attempt_at = clock_timestamp(),
    lease_until = NULL,
    last_error = NULL,
    last_status_code = NULL,
    delivered_at = NULL,
    dead_at = NULL
WHERE tenant_id = sqlc.arg(tenant_id)
  AND id = sqlc.arg(delivery_id)
  AND status = 'dead'
RETURNING id, endpoint_id, request_id, event, status, attempts, last_error,
          last_status_code, created_at, delivered_at, dead_at;
