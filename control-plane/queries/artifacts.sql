-- Artifact metadata (v2 batch 5.3, migration 020).

-- name: InsertArtifact :one
INSERT INTO vela.artifacts
    (id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
     created_by, created_at, updated_at, upload_expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: InsertAgentArtifact :one
INSERT INTO vela.artifacts
    (id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
     created_by, created_at, updated_at, upload_expires_at, uploaded_at,
     source, request_id, runtime_artifact_id, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'uploaded', $8, $9, $10, $11, $12, $10,
        'agent', $13, $14, $15)
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: GetArtifact :one
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2;

-- name: GetArtifactForUpdate :one
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2
FOR UPDATE;

-- name: GetAgentArtifact :one
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE request_id = $1 AND runtime_artifact_id = $2 AND source = 'agent';

-- name: ListArtifacts :many
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE tenant_id = $1
  AND state NOT IN ('deleting', 'deleted')
  AND (source <> 'agent' OR expires_at IS NULL OR expires_at > clock_timestamp())
  AND ($2::text = '' OR source = $2::text)
  AND ($3::uuid IS NULL OR request_id = $3::uuid)
  AND (created_at, id) < (
      COALESCE($4::timestamptz, 'infinity'::timestamptz),
      COALESCE($5::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $6::int;

-- name: ListRequestArtifacts :many
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE tenant_id = $1 AND request_id = $2 AND source = 'agent'
  AND state NOT IN ('deleting', 'deleted')
  AND (expires_at IS NULL OR expires_at > clock_timestamp())
ORDER BY created_at ASC, id ASC;

-- name: ExpirePendingArtifacts :execrows
WITH due AS (
    SELECT id
    FROM vela.artifacts
    WHERE state = 'pending'
      AND upload_expires_at <= $1
    ORDER BY upload_expires_at, id
    LIMIT $2::int
    FOR UPDATE SKIP LOCKED
)
UPDATE vela.artifacts AS a
SET state = 'expired', updated_at = $1
FROM due
WHERE a.id = due.id;

-- name: MarkArtifactExpired :one
UPDATE vela.artifacts
SET state = 'expired', updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
  AND upload_expires_at <= $3
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: CompleteArtifactUpload :one
UPDATE vela.artifacts
SET state = 'uploaded',
    size = $3,
    digest = $4,
    uploaded_at = $5,
    updated_at = $5
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: MarkArtifactDeleting :one
UPDATE vela.artifacts
SET state = 'deleting',
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state NOT IN ('deleting', 'deleted')
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: FinalizeArtifactDeleted :one
UPDATE vela.artifacts
SET state = 'deleted',
    deleted_at = $3,
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state = 'deleting'
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
          source, request_id, runtime_artifact_id, expires_at;

-- name: ListDeletingArtifacts :many
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at
FROM vela.artifacts
WHERE state = 'deleting'
ORDER BY updated_at ASC, id ASC
LIMIT $1::int;

-- name: MarkDueAgentArtifactsDeleting :many
WITH due AS (
    SELECT id
    FROM vela.artifacts
    WHERE source = 'agent'
      AND state = 'uploaded'
      AND expires_at <= $1
    ORDER BY expires_at, id
    LIMIT $2::int
    FOR UPDATE SKIP LOCKED
)
UPDATE vela.artifacts AS artifact
SET state = 'deleting', updated_at = $1
FROM due
WHERE artifact.id = due.id
RETURNING artifact.id, artifact.tenant_id, artifact.name, artifact.media_type,
          artifact.size, artifact.digest, artifact.uri, artifact.state, artifact.storage_key,
          artifact.created_by, artifact.created_at, artifact.updated_at, artifact.upload_expires_at,
          artifact.uploaded_at, artifact.deleted_at, artifact.source, artifact.request_id,
          artifact.runtime_artifact_id, artifact.expires_at;
