// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/callbacks.sql.

package db

import (
	"context"

	"github.com/google/uuid"
)

const callbackEndpointColumns = `id, tenant_id, agent_id, url, enabled, events, timeout_ms,
       secret_ciphertext, secret_key_version, created_at, updated_at`

func scanCallbackEndpoint(row interface{ Scan(...any) error }) (VelaCallbackEndpoint, error) {
	var i VelaCallbackEndpoint
	err := row.Scan(
		&i.ID, &i.TenantID, &i.AgentID, &i.URL, &i.Enabled, &i.Events, &i.TimeoutMs,
		&i.SecretCiphertext, &i.SecretKeyVersion, &i.CreatedAt, &i.UpdatedAt,
	)
	return i, err
}

const insertCallbackEndpoint = `-- name: InsertCallbackEndpoint :one
INSERT INTO vela.callback_endpoints
    (id, tenant_id, agent_id, url, enabled, events, timeout_ms, secret_ciphertext, secret_key_version)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
RETURNING ` + callbackEndpointColumns + `
`

type InsertCallbackEndpointParams struct {
	ID               uuid.UUID     `json:"id"`
	TenantID         string        `json:"tenant_id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	URL              string        `json:"url"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func (q *Queries) InsertCallbackEndpoint(ctx context.Context, arg InsertCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, insertCallbackEndpoint,
		arg.ID, arg.TenantID, arg.AgentID, arg.URL, arg.Enabled, arg.Events,
		arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanCallbackEndpoint(row)
}

const listCallbackEndpoints = `-- name: ListCallbackEndpoints :many
SELECT ` + callbackEndpointColumns + `
FROM vela.callback_endpoints
WHERE tenant_id = $1
ORDER BY created_at, id
`

func (q *Queries) ListCallbackEndpoints(ctx context.Context, tenantID string) ([]VelaCallbackEndpoint, error) {
	rows, err := q.db.Query(ctx, listCallbackEndpoints, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaCallbackEndpoint{}
	for rows.Next() {
		item, err := scanCallbackEndpoint(rows)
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

const getCallbackEndpoint = `-- name: GetCallbackEndpoint :one
SELECT ` + callbackEndpointColumns + `
FROM vela.callback_endpoints
WHERE tenant_id = $1 AND id = $2
`

type GetCallbackEndpointParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) GetCallbackEndpoint(ctx context.Context, arg GetCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, getCallbackEndpoint, arg.TenantID, arg.ID)
	return scanCallbackEndpoint(row)
}

const updateCallbackEndpoint = `-- name: UpdateCallbackEndpoint :one
UPDATE vela.callback_endpoints
SET agent_id = $3,
    enabled = $4,
    events = $5,
    timeout_ms = $6,
    secret_ciphertext = $7,
    secret_key_version = $8,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2
RETURNING ` + callbackEndpointColumns + `
`

type UpdateCallbackEndpointParams struct {
	TenantID         string        `json:"tenant_id"`
	ID               uuid.UUID     `json:"id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func (q *Queries) UpdateCallbackEndpoint(ctx context.Context, arg UpdateCallbackEndpointParams) (VelaCallbackEndpoint, error) {
	row := q.db.QueryRow(ctx, updateCallbackEndpoint,
		arg.TenantID, arg.ID, arg.AgentID, arg.Enabled, arg.Events,
		arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanCallbackEndpoint(row)
}

const deleteCallbackEndpoint = `-- name: DeleteCallbackEndpoint :execrows
DELETE FROM vela.callback_endpoints
WHERE tenant_id = $1 AND id = $2
`

type DeleteCallbackEndpointParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) DeleteCallbackEndpoint(ctx context.Context, arg DeleteCallbackEndpointParams) (int64, error) {
	result, err := q.db.Exec(ctx, deleteCallbackEndpoint, arg.TenantID, arg.ID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const resolveCallbackEndpointForRequest = `-- name: ResolveCallbackEndpointForRequest :one
SELECT id
FROM vela.callback_endpoints
WHERE tenant_id = $1
  AND url = $2
  AND enabled
  AND (agent_id IS NULL OR agent_id = $3)
LIMIT 1
FOR KEY SHARE
`

type ResolveCallbackEndpointForRequestParams struct {
	TenantID string    `json:"tenant_id"`
	URL      string    `json:"endpoint_url"`
	AgentID  uuid.UUID `json:"agent_id"`
}

func (q *Queries) ResolveCallbackEndpointForRequest(ctx context.Context, arg ResolveCallbackEndpointForRequestParams) (uuid.UUID, error) {
	row := q.db.QueryRow(ctx, resolveCallbackEndpointForRequest, arg.TenantID, arg.URL, arg.AgentID)
	var id uuid.UUID
	err := row.Scan(&id)
	return id, err
}
