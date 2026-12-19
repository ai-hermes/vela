-- name: AuthenticateKeyRecord :one
SELECT id, tenant_id FROM vela.tenant_api_keys
WHERE key_hash = $1 AND revoked_at IS NULL;

-- name: InsertConsoleSession :exec
INSERT INTO vela.console_sessions
    (id, token_hash, csrf_token, kind, tenant_id, api_key_id, credential_hash, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8);

-- name: GetTenantConsoleSession :one
SELECT s.id, s.csrf_token, s.kind, s.tenant_id, s.api_key_id, s.credential_hash,
       s.last_seen_at, s.expires_at
FROM vela.console_sessions s
JOIN vela.tenant_api_keys k ON k.id = s.api_key_id
WHERE s.token_hash = $1
  AND s.kind = 'tenant'
  AND s.revoked_at IS NULL
  AND s.expires_at > clock_timestamp()
  AND k.revoked_at IS NULL;

-- name: GetAdminConsoleSession :one
SELECT s.id, s.csrf_token, s.kind, s.tenant_id, s.api_key_id, s.credential_hash,
       s.last_seen_at, s.expires_at
FROM vela.console_sessions s
WHERE s.token_hash = $1
  AND s.kind = 'admin'
  AND s.revoked_at IS NULL
  AND s.expires_at > clock_timestamp()
  AND s.credential_hash = $2;

-- name: TouchConsoleSession :exec
UPDATE vela.console_sessions
SET last_seen_at = clock_timestamp()
WHERE id = $1
  AND last_seen_at < clock_timestamp() - ($2::bigint * interval '1 microsecond');

-- name: RevokeConsoleSession :exec
UPDATE vela.console_sessions
SET revoked_at = COALESCE(revoked_at, clock_timestamp())
WHERE id = $1;

-- name: RevokeConsoleSessionsByAPIKey :exec
UPDATE vela.console_sessions
SET revoked_at = COALESCE(revoked_at, clock_timestamp())
WHERE api_key_id = $1 AND revoked_at IS NULL;

-- name: DeleteOldConsoleSessions :exec
DELETE FROM vela.console_sessions
WHERE expires_at < clock_timestamp() - interval '24 hours'
   OR revoked_at < clock_timestamp() - interval '24 hours';
