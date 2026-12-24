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
