// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/policy.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const policyHookColumns = `id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
       timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at`

const insertPolicyHook = `-- name: InsertPolicyHook :one
INSERT INTO vela.policy_hooks
    (id, tenant_id, agent_id, url, enabled, events, tool_filter, timeout_ms, secret_ciphertext, secret_key_version)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
RETURNING ` + policyHookColumns + `
`

type InsertPolicyHookParams struct {
	ID               uuid.UUID     `json:"id"`
	TenantID         string        `json:"tenant_id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	URL              string        `json:"url"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	ToolFilter       []string      `json:"tool_filter"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func scanPolicyHook(row interface{ Scan(...any) error }) (VelaPolicyHook, error) {
	var i VelaPolicyHook
	err := row.Scan(
		&i.ID, &i.TenantID, &i.AgentID, &i.URL, &i.Enabled, &i.Events, &i.ToolFilter, &i.Generation,
		&i.TimeoutMs, &i.SecretCiphertext, &i.SecretKeyVersion, &i.CreatedAt, &i.UpdatedAt,
	)
	return i, err
}

func (q *Queries) InsertPolicyHook(ctx context.Context, arg InsertPolicyHookParams) (VelaPolicyHook, error) {
	row := q.db.QueryRow(ctx, insertPolicyHook,
		arg.ID, arg.TenantID, arg.AgentID, arg.URL, arg.Enabled, arg.Events,
		arg.ToolFilter, arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanPolicyHook(row)
}

const listPolicyHooks = `-- name: ListPolicyHooks :many
SELECT ` + policyHookColumns + `
FROM vela.policy_hooks
WHERE tenant_id = $1
ORDER BY (agent_id IS NULL), created_at, id
`

func (q *Queries) ListPolicyHooks(ctx context.Context, tenantID string) ([]VelaPolicyHook, error) {
	rows, err := q.db.Query(ctx, listPolicyHooks, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VelaPolicyHook{}
	for rows.Next() {
		item, err := scanPolicyHook(rows)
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

const getPolicyHook = `-- name: GetPolicyHook :one
SELECT ` + policyHookColumns + `
FROM vela.policy_hooks
WHERE tenant_id = $1 AND id = $2
`

type GetPolicyHookParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) GetPolicyHook(ctx context.Context, arg GetPolicyHookParams) (VelaPolicyHook, error) {
	row := q.db.QueryRow(ctx, getPolicyHook, arg.TenantID, arg.ID)
	return scanPolicyHook(row)
}

const updatePolicyHook = `-- name: UpdatePolicyHook :one
UPDATE vela.policy_hooks
SET agent_id = $3,
    url = $4,
    enabled = $5,
    events = $6,
    tool_filter = $7,
    generation = generation + 1,
    timeout_ms = $8,
    secret_ciphertext = $9,
    secret_key_version = $10,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2
RETURNING ` + policyHookColumns + `
`

type UpdatePolicyHookParams struct {
	TenantID         string        `json:"tenant_id"`
	ID               uuid.UUID     `json:"id"`
	AgentID          uuid.NullUUID `json:"agent_id"`
	URL              string        `json:"url"`
	Enabled          bool          `json:"enabled"`
	Events           []string      `json:"events"`
	ToolFilter       []string      `json:"tool_filter"`
	TimeoutMs        int32         `json:"timeout_ms"`
	SecretCiphertext []byte        `json:"secret_ciphertext"`
	SecretKeyVersion int32         `json:"secret_key_version"`
}

func (q *Queries) UpdatePolicyHook(ctx context.Context, arg UpdatePolicyHookParams) (VelaPolicyHook, error) {
	row := q.db.QueryRow(ctx, updatePolicyHook,
		arg.TenantID, arg.ID, arg.AgentID, arg.URL, arg.Enabled, arg.Events,
		arg.ToolFilter, arg.TimeoutMs, arg.SecretCiphertext, arg.SecretKeyVersion,
	)
	return scanPolicyHook(row)
}

const deletePolicyHook = `-- name: DeletePolicyHook :execrows
DELETE FROM vela.policy_hooks WHERE tenant_id = $1 AND id = $2
`

type DeletePolicyHookParams struct {
	TenantID string    `json:"tenant_id"`
	ID       uuid.UUID `json:"id"`
}

func (q *Queries) DeletePolicyHook(ctx context.Context, arg DeletePolicyHookParams) (int64, error) {
	result, err := q.db.Exec(ctx, deletePolicyHook, arg.TenantID, arg.ID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const resolvePolicyHook = `-- name: ResolvePolicyHook :one
SELECT ` + policyHookColumns + `
FROM vela.policy_hooks
WHERE tenant_id = $1
  AND enabled
  AND $3 = ANY(events)
  AND (agent_id IS NULL OR agent_id = $2)
ORDER BY (agent_id IS NULL), created_at, id
LIMIT 1
`

type ResolvePolicyHookParams struct {
	TenantID string    `json:"tenant_id"`
	AgentID  uuid.UUID `json:"agent_id"`
	Event    string    `json:"event"`
}

func (q *Queries) ResolvePolicyHook(ctx context.Context, arg ResolvePolicyHookParams) (VelaPolicyHook, error) {
	row := q.db.QueryRow(ctx, resolvePolicyHook, arg.TenantID, arg.AgentID, arg.Event)
	return scanPolicyHook(row)
}

const insertPolicyWait = `-- name: InsertPolicyWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, subject_ref,
     kind, name, display, route, state, deadline_at, resolution)
VALUES ($1, $2, 'policy_decision', $3, $4, $5, 'policy', $6, $7, $8, 'open', $9, $10)
RETURNING ` + waitColumns + `
`

type InsertPolicyWaitParams struct {
	TenantID     string             `json:"tenant_id"`
	AgentID      uuid.UUID          `json:"agent_id"`
	RequestUUID  uuid.UUID          `json:"request_uuid"`
	SubmissionID pgtype.Int8        `json:"submission_id"`
	SubjectRef   pgtype.Text        `json:"subject_ref"`
	Name         pgtype.Text        `json:"name"`
	Display      []byte             `json:"display"`
	Route        []byte             `json:"route"`
	DeadlineAt   pgtype.Timestamptz `json:"deadline_at"`
	Resolution   []byte             `json:"resolution"`
}

func (q *Queries) InsertPolicyWait(ctx context.Context, arg InsertPolicyWaitParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, insertPolicyWait,
		arg.TenantID, arg.AgentID, arg.RequestUUID, arg.SubmissionID, arg.SubjectRef,
		arg.Name, arg.Display, arg.Route, arg.DeadlineAt, arg.Resolution,
	)
	return scanWait(row)
}

const lookupPolicyDecisionForCallback = `-- name: LookupPolicyDecisionForCallback :one
SELECT ` + waitColumns + `
FROM vela.request_waits
WHERE subject_type = 'policy_decision' AND kind = 'policy' AND subject_ref = $1
ORDER BY created_at DESC, id DESC
LIMIT 1
`

func (q *Queries) LookupPolicyDecisionForCallback(ctx context.Context, actionID string) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, lookupPolicyDecisionForCallback, actionID)
	return scanWait(row)
}

const getPolicyWaitByActionForUpdate = `-- name: GetPolicyWaitByActionForUpdate :one
SELECT ` + waitColumns + `
FROM vela.request_waits
WHERE tenant_id = $1 AND subject_type = 'policy_decision' AND subject_ref = $2
FOR UPDATE
`

type GetPolicyWaitByActionForUpdateParams struct {
	TenantID   string `json:"tenant_id"`
	SubjectRef string `json:"subject_ref"`
}

func (q *Queries) GetPolicyWaitByActionForUpdate(ctx context.Context, arg GetPolicyWaitByActionForUpdateParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, getPolicyWaitByActionForUpdate, arg.TenantID, arg.SubjectRef)
	return scanWait(row)
}

const findPolicyWaitByInputKey = `-- name: FindPolicyWaitByInputKey :one
SELECT ` + waitColumns + `
FROM vela.request_waits
WHERE request_uuid = $1
  AND subject_type = 'policy_decision'
  AND state IN ('open', 'resolved', 'delivering')
  AND resolution->'action'->>'idempotencyKey' = $2
ORDER BY created_at DESC, id DESC
LIMIT 1
`

type FindPolicyWaitByInputKeyParams struct {
	RequestUUID    uuid.UUID `json:"request_uuid"`
	IdempotencyKey string    `json:"idempotency_key"`
}

func (q *Queries) FindPolicyWaitByInputKey(ctx context.Context, arg FindPolicyWaitByInputKeyParams) (VelaRequestWait, error) {
	row := q.db.QueryRow(ctx, findPolicyWaitByInputKey, arg.RequestUUID, arg.IdempotencyKey)
	return scanWait(row)
}

const insertRejectedInputReceipt = `-- name: InsertRejectedInputReceipt :execrows
INSERT INTO vela.request_input_receipts
    (id, tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload,
     state, rejection_status, last_error, rejected_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'rejected', $9, $10, clock_timestamp())
ON CONFLICT (request_uuid, idempotency_key) DO NOTHING
`

type InsertRejectedInputReceiptParams struct {
	ID              uuid.UUID   `json:"id"`
	TenantID        string      `json:"tenant_id"`
	AgentID         uuid.UUID   `json:"agent_id"`
	RequestUUID     uuid.UUID   `json:"request_uuid"`
	IdempotencyKey  string      `json:"idempotency_key"`
	RequestHash     string      `json:"request_hash"`
	Kind            string      `json:"kind"`
	Payload         []byte      `json:"payload"`
	RejectionStatus int32       `json:"rejection_status"`
	LastError       pgtype.Text `json:"last_error"`
}

func (q *Queries) InsertRejectedInputReceipt(ctx context.Context, arg InsertRejectedInputReceiptParams) (int64, error) {
	result, err := q.db.Exec(ctx, insertRejectedInputReceipt,
		arg.ID, arg.TenantID, arg.AgentID, arg.RequestUUID, arg.IdempotencyKey,
		arg.RequestHash, arg.Kind, arg.Payload, arg.RejectionStatus, arg.LastError,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
