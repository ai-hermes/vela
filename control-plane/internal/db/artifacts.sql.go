// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/artifacts.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const artifactColumns = `id, tenant_id, name, media_type, size, digest, uri, state, storage_key,
       created_by, created_at, updated_at, upload_expires_at, uploaded_at, deleted_at`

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
		&i.UploadExpiresAt, &i.UploadedAt, &i.DeletedAt,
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

const listArtifacts = `-- name: ListArtifacts :many
SELECT ` + artifactColumns + `
FROM vela.artifacts
WHERE tenant_id = $1
  AND state <> 'deleted'
  AND (created_at, id) < (
      COALESCE($2::timestamptz, 'infinity'::timestamptz),
      COALESCE($3::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT $4::int
`

type ListArtifactsParams struct {
	TenantID        string             `json:"tenant_id"`
	CursorCreatedAt pgtype.Timestamptz `json:"cursor_created_at"`
	CursorID        uuid.NullUUID      `json:"cursor_id"`
	LimitCount      int32              `json:"limit_count"`
}

func (q *Queries) ListArtifacts(ctx context.Context, arg ListArtifactsParams) ([]VelaArtifact, error) {
	rows, err := q.db.Query(ctx, listArtifacts,
		arg.TenantID, arg.CursorCreatedAt, arg.CursorID, arg.LimitCount,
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

const expirePendingArtifacts = `-- name: ExpirePendingArtifacts :exec
UPDATE vela.artifacts
SET state = 'expired', updated_at = clock_timestamp()
WHERE tenant_id = $1
  AND state = 'pending'
  AND upload_expires_at <= clock_timestamp()
`

func (q *Queries) ExpirePendingArtifacts(ctx context.Context, tenantID string) error {
	_, err := q.db.Exec(ctx, expirePendingArtifacts, tenantID)
	return err
}

const markArtifactExpired = `-- name: MarkArtifactExpired :one
UPDATE vela.artifacts
SET state = 'expired', updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
RETURNING ` + artifactColumns + `
`

func (q *Queries) MarkArtifactExpired(ctx context.Context, arg GetArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, markArtifactExpired, arg.TenantID, arg.ID)
	return scanArtifact(row)
}

const completeArtifactUpload = `-- name: CompleteArtifactUpload :one
UPDATE vela.artifacts
SET state = 'uploaded',
    size = $3,
    digest = $4,
    uploaded_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2 AND state = 'pending'
RETURNING ` + artifactColumns + `
`

type CompleteArtifactUploadParams struct {
	TenantID string      `json:"tenant_id"`
	ID       uuid.UUID   `json:"id"`
	Size     pgtype.Int8 `json:"size"`
	Digest   pgtype.Text `json:"digest"`
}

func (q *Queries) CompleteArtifactUpload(ctx context.Context, arg CompleteArtifactUploadParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, completeArtifactUpload, arg.TenantID, arg.ID, arg.Size, arg.Digest)
	return scanArtifact(row)
}

const markArtifactDeleted = `-- name: MarkArtifactDeleted :one
UPDATE vela.artifacts
SET state = 'deleted',
    deleted_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2 AND state <> 'deleted'
RETURNING ` + artifactColumns + `
`

func (q *Queries) MarkArtifactDeleted(ctx context.Context, arg GetArtifactParams) (VelaArtifact, error) {
	row := q.db.QueryRow(ctx, markArtifactDeleted, arg.TenantID, arg.ID)
	return scanArtifact(row)
}
