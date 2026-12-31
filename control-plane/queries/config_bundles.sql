-- name: UpsertConfigBundle :one
INSERT INTO vela.config_bundles AS b (tenant_id, config_digest, schema_version, content_key, layer_diff_id,
    builder_version, skill_content_digest)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id, content_key) DO UPDATE SET
    skill_content_digest = COALESCE(b.skill_content_digest, EXCLUDED.skill_content_digest),
    builder_version = EXCLUDED.builder_version,
    layer_diff_id = EXCLUDED.layer_diff_id,
    status = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.status ELSE 'stale' END,
    layer_blob_digest = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.layer_blob_digest END,
    registry_repository = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.registry_repository END,
    manifest_digest = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.manifest_digest END,
    size_bytes = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.size_bytes END,
    lease_owner = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.lease_owner END,
    lease_expires_at = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.lease_expires_at END,
    retry_at = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.retry_at END,
    last_error = CASE WHEN b.layer_diff_id = EXCLUDED.layer_diff_id THEN b.last_error ELSE 'builder format changed' END,
    updated_at = CASE WHEN b.builder_version = EXCLUDED.builder_version THEN b.updated_at ELSE clock_timestamp() END
WHERE b.config_digest = EXCLUDED.config_digest AND b.schema_version = EXCLUDED.schema_version
    AND ((b.builder_version = EXCLUDED.builder_version AND b.layer_diff_id = EXCLUDED.layer_diff_id
        AND (b.skill_content_digest IS NULL OR EXCLUDED.skill_content_digest IS NULL
            OR b.skill_content_digest = EXCLUDED.skill_content_digest))
        OR (b.builder_version < EXCLUDED.builder_version AND b.skill_content_digest = EXCLUDED.skill_content_digest))
RETURNING *;

-- name: ClaimConfigBundle :one
UPDATE vela.config_bundles SET status = 'building', lease_owner = sqlc.arg(owner)::text,
    lease_expires_at = clock_timestamp() + sqlc.arg(lease_duration)::interval,
    attempts = attempts + 1, retry_at = NULL, last_error = NULL, updated_at = clock_timestamp()
WHERE tenant_id = $1 AND content_key = $2 AND layer_diff_id = sqlc.arg(diff_id)::text AND (
    (status IN ('pending', 'stale') AND (retry_at IS NULL OR retry_at <= clock_timestamp()))
    OR (status = 'building' AND lease_expires_at <= clock_timestamp())
)
RETURNING attempts;

-- name: RenewConfigBundle :execresult
UPDATE vela.config_bundles SET lease_expires_at = clock_timestamp() + sqlc.arg(lease_duration)::interval,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND content_key = $2 AND status = 'building'
    AND lease_owner = sqlc.arg(owner)::text AND attempts = $3 AND lease_expires_at > clock_timestamp();

-- name: MarkConfigBundleReady :one
WITH locked AS (
    SELECT b.*, b.manifest_digest IS NOT NULL AND (b.layer_blob_digest, b.manifest_digest, b.size_bytes)
        IS DISTINCT FROM (sqlc.arg(blob_digest)::text, sqlc.arg(manifest)::text, sqlc.arg(size)::bigint) AS conflict
    FROM vela.config_bundles b WHERE b.tenant_id = sqlc.arg(tenant_id)::text AND b.content_key = sqlc.arg(content_key)::text FOR UPDATE
), updated AS (
    UPDATE vela.config_bundles b SET status = 'ready', layer_blob_digest = sqlc.arg(blob_digest),
        registry_repository = sqlc.arg(repository)::text, manifest_digest = sqlc.arg(manifest), size_bytes = sqlc.arg(size),
        lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
    FROM locked l WHERE b.tenant_id = l.tenant_id AND b.content_key = l.content_key AND NOT l.conflict
        AND l.status = 'building' AND l.attempts = sqlc.arg(attempt)::integer
        AND l.lease_owner = sqlc.arg(owner)::text AND l.lease_expires_at > clock_timestamp()
    RETURNING 1
)
SELECT CASE WHEN conflict THEN 'conflict' WHEN status = 'ready' OR EXISTS (SELECT FROM updated) THEN 'ready'
    ELSE 'invalid' END::text AS outcome FROM locked;

-- name: FailConfigBundle :execresult
UPDATE vela.config_bundles SET status = CASE WHEN sqlc.arg(retryable)::boolean THEN 'pending' ELSE 'failed' END,
    retry_at = CASE WHEN sqlc.arg(retryable) THEN clock_timestamp() + LEAST(60, 1 << LEAST(attempts - 1, 6)) * interval '1 second' END,
    last_error = CASE WHEN sqlc.arg(retryable) THEN 'retryable' ELSE 'permanent' END,
    lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE tenant_id = $1 AND content_key = $2 AND status = 'building'
    AND lease_owner = sqlc.arg(owner)::text AND attempts = $3 AND lease_expires_at > clock_timestamp();

-- name: MarkConfigBundleStale :execresult
UPDATE vela.config_bundles SET status = 'stale', last_error = 'bundle image missing or corrupt', updated_at = clock_timestamp()
WHERE tenant_id = $1 AND content_key = $2 AND status = 'ready' AND attempts = $3;
