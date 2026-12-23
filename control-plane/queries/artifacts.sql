-- Artifact metadata (v2 batch 5.3, migration 020).

-- name: InsertArtifact :one
INSERT INTO vela.artifacts
    (id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
     created_by, created_at, updated_at, upload_expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at;

-- name: GetArtifact :one
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2;

-- name: GetArtifactForUpdate :one
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2
FOR UPDATE;

-- name: ListArtifacts :many
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at
FROM vela.artifacts
WHERE tenant_id = $1
  AND state NOT IN ('deleting', 'deleted')
  AND (created_at, id) < (
      COALESCE($2::timestamptz, 'infinity'::timestamptz),
      COALESCE($3::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $4::int;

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
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at;

-- name: CompleteArtifactUpload :one
UPDATE vela.artifacts
SET state = 'uploaded',
    size = $3,
    digest = $4,
    uploaded_at = $5,
    updated_at = $5
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at;

-- name: MarkArtifactDeleting :one
UPDATE vela.artifacts
SET state = 'deleting',
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state NOT IN ('deleting', 'deleted')
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at;

-- name: FinalizeArtifactDeleted :one
UPDATE vela.artifacts
SET state = 'deleted',
    deleted_at = $3,
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state = 'deleting'
RETURNING id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
          created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at;

-- name: ListDeletingArtifacts :many
SELECT id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at
FROM vela.artifacts
WHERE state = 'deleting'
ORDER BY updated_at ASC, id ASC
LIMIT $1::int;
