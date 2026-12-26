// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/artifacts.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const artifactColumns = `id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at,
       source, request_id, runtime_artifact_id, expires_at`

const insertArtifact = `-- name: InsertArtifact :one
INSERT INTO vela.artifacts
    (id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
     created_by, created_at, updated_at, upload_expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
RETURNING ` + artifactColumns + `
`

type InsertArtifactParams struct {
	ID              uuid.UUID          `json:"id"`
	TenantID        string             `json:"tenant_id"`
	Name            pgtype.Text        `json:"name"`
	MediaType       pgtype.Text        `json:"media_type"`
	Size            pgtype.Int8        `json:"size"`
	Digest          pgtype.Text        `json:"digest"`
	Uri             string             `json:"uri"`
	State           string             `json:"state"`
	StorageKey      string             `json:"storage_key"`
	CreatedBy       string             `json:"created_by"`
	CreatedAt       pgtype.Timestamptz `json:"created_at"`
	UpdatedAt       pgtype.Timestamptz `json:"updated_at"`
	UploadExpiresAt pgtype.Timestamptz `json:"upload_expires_at"`
}

func scanArtifact(row interface{ Scan(...any) error }) (VelaArtifact, error) {
	var i VelaArtifact
	err := row.Scan(
		&i.ID, &i.TenantID, &i.Name, &i.MediaType, &i.Size, &i.Digest, &i.Uri,
		&i.State, &i.StorageKey, &i.CreatedBy, &i.CreatedAt, &i.UpdatedAt,
		&i.UploadExpiresAt, &i.UploadedAt, &i.DeletedAt, &i.Source, &i.RequestID,
		&i.RuntimeArtifactID, &i.ExpiresAt,
	)
	return i, err
}

func (q *Queries) InsertArtifact(ctx context.Context, arg InsertArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, insertArtifact,
		arg.ID, arg.TenantID, arg.Name, arg.MediaType, arg.Size, arg.Digest, arg.Uri,
		arg.State, arg.StorageKey, arg.CreatedBy, arg.CreatedAt, arg.UpdatedAt, arg.UploadExpiresAt,
	)
	return scanArtifact(row)
}

const insertAgentArtifact = `-- name: InsertAgentArtifact :one
INSERT INTO vela.artifacts
    (id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
     created_by, created_at, updated_at, upload_expires_at, uploaded_at,
     source, request_id, runtime_artifact_id, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'uploaded', $8, $9, $10, $11, $12, $10,
        'agent', $13, $14, $15)
RETURNING ` + artifactColumns + `
`

type InsertAgentArtifactParams struct {
	ID                uuid.UUID          `json:"id"`
	TenantID          string             `json:"tenant_id"`
	Name              pgtype.Text        `json:"name"`
	MediaType         pgtype.Text        `json:"media_type"`
	Size              pgtype.Int8        `json:"size"`
	Digest            pgtype.Text        `json:"digest"`
	Uri               string             `json:"uri"`
	StorageKey        string             `json:"storage_key"`
	CreatedBy         string             `json:"created_by"`
	CreatedAt         pgtype.Timestamptz `json:"created_at"`
	UpdatedAt         pgtype.Timestamptz `json:"updated_at"`
	UploadExpiresAt   pgtype.Timestamptz `json:"upload_expires_at"`
	RequestID         uuid.UUID          `json:"request_id"`
	RuntimeArtifactID string             `json:"runtime_artifact_id"`
	ExpiresAt         pgtype.Timestamptz `json:"expires_at"`
}

func (q *Queries) InsertAgentArtifact(ctx context.Context, arg InsertAgentArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, insertAgentArtifact,
		arg.ID, arg.TenantID, arg.Name, arg.MediaType, arg.Size, arg.Digest, arg.Uri,
		arg.StorageKey, arg.CreatedBy, arg.CreatedAt, arg.UpdatedAt, arg.UploadExpiresAt,
		arg.RequestID, arg.RuntimeArtifactID, arg.ExpiresAt,
	)
	return scanArtifact(row)
}

const getArtifact = `-- name: GetArtifact :one
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2
`

type GetArtifactParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) GetArtifact(ctx context.Context, arg GetArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, getArtifact, arg.TenantID, arg.ID)
	return scanArtifact(row)
}

const getArtifactForUpdate = `-- name: GetArtifactForUpdate :one
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE tenant_id = $1 AND id = $2
FOR UPDATE
`

func (q *Queries) GetArtifactForUpdate(ctx context.Context, arg GetArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, getArtifactForUpdate, arg.TenantID, arg.ID)
	return scanArtifact(row)
}

const getAgentArtifact = `-- name: GetAgentArtifact :one
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE request_id = $1 AND runtime_artifact_id = $2 AND source = 'agent'
`

type GetAgentArtifactParams struct {
	RequestID         uuid.UUID `json:"request_id"`
	RuntimeArtifactID string    `json:"runtime_artifact_id"`
}

func (q *Queries) GetAgentArtifact(ctx context.Context, arg GetAgentArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, getAgentArtifact, arg.RequestID, arg.RuntimeArtifactID)
	return scanArtifact(row)
}

const listArtifacts = `-- name: ListArtifacts :many
SELECT ` + artifactColumns + `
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
LIMIT $6::int
`

type ListArtifactsParams struct {
	TenantID        string             `json:"tenant_id"`
	Source          string             `json:"source"`
	RequestID       uuid.NullUUID      `json:"request_id"`
	CursorCreatedAt pgtype.Timestamptz `json:"cursor_created_at"`
	CursorID        uuid.NullUUID      `json:"cursor_id"`
	LimitCount      int32              `json:"limit_count"`
}

func (q *Queries) ListArtifacts(ctx context.Context, arg ListArtifactsParams) ([]VelaArtifact, error) {
	rows, err := q.db.Query(ctx, listArtifacts,
		arg.TenantID, arg.Source, arg.RequestID, arg.CursorCreatedAt, arg.CursorID, arg.LimitCount,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaArtifact{}
	for rows.Next() {
		item, err := scanArtifact(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const listRequestArtifacts = `-- name: ListRequestArtifacts :many
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE tenant_id = $1 AND request_id = $2 AND source = 'agent'
  AND state NOT IN ('deleting', 'deleted')
  AND (expires_at IS NULL OR expires_at > clock_timestamp())
ORDER BY created_at ASC, id ASC
`

type ListRequestArtifactsParams struct {
	TenantID  string    `json:"tenant_id"`
	RequestID uuid.UUID `json:"request_id"`
}

func (q *Queries) ListRequestArtifacts(ctx context.Context, arg ListRequestArtifactsParams) ([]VelaArtifact, error) {
	rows, err := q.db.Query(ctx, listRequestArtifacts, arg.TenantID, arg.RequestID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaArtifact{}
	for rows.Next() {
		item, err := scanArtifact(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const expirePendingArtifacts = `-- name: ExpirePendingArtifacts :execrows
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
`

type ExpirePendingArtifactsParams struct {
	Now   pgtype.Timestamptz `json:"now"`
	Limit int32              `json:"limit"`
}

func (q *Queries) ExpirePendingArtifacts(ctx context.Context, arg ExpirePendingArtifactsParams) (int64, error) {
	tag, err := q.db.Exec(ctx, expirePendingArtifacts, arg.Now, arg.Limit)
	return tag.RowsAffected(), err
}

const markArtifactExpired = `-- name: MarkArtifactExpired :one
UPDATE vela.artifacts
SET state = 'expired', updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
  AND upload_expires_at <= $3
RETURNING ` + artifactColumns + `
`

type MarkArtifactExpiredParams struct {
	TenantID  string             `json:"tenant_id"`
	ID        uuid.UUID          `json:"id"`
	UpdatedAt pgtype.Timestamptz `json:"updated_at"`
}

func (q *Queries) MarkArtifactExpired(ctx context.Context, arg MarkArtifactExpiredParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, markArtifactExpired, arg.TenantID, arg.ID, arg.UpdatedAt)
	return scanArtifact(row)
}

const completeArtifactUpload = `-- name: CompleteArtifactUpload :one
UPDATE vela.artifacts
SET state = 'uploaded',
    size = $3,
    digest = $4,
    uploaded_at = $5,
    updated_at = $5
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
RETURNING ` + artifactColumns + `
`

type CompleteArtifactUploadParams struct {
	TenantID   string             `json:"tenant_id"`
	ID         uuid.UUID          `json:"id"`
	Size       pgtype.Int8        `json:"size"`
	Digest     pgtype.Text        `json:"digest"`
	UploadedAt pgtype.Timestamptz `json:"uploaded_at"`
}

func (q *Queries) CompleteArtifactUpload(ctx context.Context, arg CompleteArtifactUploadParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, completeArtifactUpload, arg.TenantID, arg.ID, arg.Size, arg.Digest, arg.UploadedAt)
	return scanArtifact(row)
}

const markArtifactDeleting = `-- name: MarkArtifactDeleting :one
UPDATE vela.artifacts
SET state = 'deleting',
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state NOT IN ('deleting', 'deleted')
RETURNING ` + artifactColumns + `
`

type MarkArtifactDeletingParams struct {
	TenantID  string             `json:"tenant_id"`
	ID        uuid.UUID          `json:"id"`
	UpdatedAt pgtype.Timestamptz `json:"updated_at"`
}

func (q *Queries) MarkArtifactDeleting(ctx context.Context, arg MarkArtifactDeletingParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, markArtifactDeleting, arg.TenantID, arg.ID, arg.UpdatedAt)
	return scanArtifact(row)
}

const finalizeArtifactDeleted = `-- name: FinalizeArtifactDeleted :one
UPDATE vela.artifacts
SET state = 'deleted',
    deleted_at = $3,
    updated_at = $3
WHERE tenant_id = $1 AND id = $2 AND state = 'deleting'
RETURNING ` + artifactColumns + `
`

type FinalizeArtifactDeletedParams struct {
	TenantID  string             `json:"tenant_id"`
	ID        uuid.UUID          `json:"id"`
	DeletedAt pgtype.Timestamptz `json:"deleted_at"`
}

func (q *Queries) FinalizeArtifactDeleted(ctx context.Context, arg FinalizeArtifactDeletedParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, finalizeArtifactDeleted, arg.TenantID, arg.ID, arg.DeletedAt)
	return scanArtifact(row)
}

const listDeletingArtifacts = `-- name: ListDeletingArtifacts :many
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE state = 'deleting'
ORDER BY updated_at ASC, id ASC
LIMIT $1::int;
`

func (q *Queries) ListDeletingArtifacts(ctx context.Context, limit int32) ([]VelaArtifact, error) {
	rows, err := q.db.Query(ctx, listDeletingArtifacts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaArtifact{}
	for rows.Next() {
		item, err := scanArtifact(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

const markDueAgentArtifactsDeleting = `-- name: MarkDueAgentArtifactsDeleting :many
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
          artifact.runtime_artifact_id, artifact.expires_at
`

type MarkDueAgentArtifactsDeletingParams struct {
	Now   pgtype.Timestamptz `json:"now"`
	Limit int32              `json:"limit"`
}

func (q *Queries) MarkDueAgentArtifactsDeleting(ctx context.Context, arg MarkDueAgentArtifactsDeletingParams) ([]VelaArtifact, error) {
	rows, err := q.db.Query(ctx, markDueAgentArtifactsDeleting, arg.Now, arg.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaArtifact{}
	for rows.Next() {
		item, err := scanArtifact(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}
