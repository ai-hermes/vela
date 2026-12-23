// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/subagents.sql.

package db

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const getSubagentParentContext = `-- name: GetSubagentParentContext :one
SELECT p.id, p.tenant_id, p.agent_id, p.aggregate_id, p.call_depth,
       p.call_path, p.root_request_id, p.created_at,
       p.budget_tokens, p.budget_deadline_at,
       COALESCE(root.created_at, p.created_at) AS root_created_at
FROM vela.agent_requests p
LEFT JOIN vela.agent_requests root
  ON root.id = COALESCE(p.root_request_id, p.id) AND root.tenant_id = p.tenant_id
WHERE p.id = $1 AND p.tenant_id = $2
`

type GetSubagentParentContextParams struct {
	ID       uuid.UUID `json:"id"`
	TenantID string    `json:"tenant_id"`
}

type GetSubagentParentContextRow struct {
	ID               uuid.UUID               `json:"id"`
	TenantID         string                  `json:"tenant_id"`
	AgentID          uuid.UUID               `json:"agent_id"`
	AggregateID      string                  `json:"aggregate_id"`
	CallDepth        int32                   `json:"call_depth"`
	CallPath         pgtype.Array[uuid.UUID] `json:"call_path"`
	RootRequestID    uuid.NullUUID           `json:"root_request_id"`
	CreatedAt        pgtype.Timestamptz      `json:"created_at"`
	BudgetTokens     pgtype.Int8             `json:"budget_tokens"`
	BudgetDeadlineAt pgtype.Timestamptz      `json:"budget_deadline_at"`
	RootCreatedAt    pgtype.Timestamptz      `json:"root_created_at"`
}

func (q *Queries) GetSubagentParentContext(ctx context.Context, arg GetSubagentParentContextParams) (GetSubagentParentContextRow, error) {
	row := q.db.QueryRow(ctx, getSubagentParentContext, arg.ID, arg.TenantID)
	var i GetSubagentParentContextRow
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.AggregateID,
		&i.CallDepth,
		&i.CallPath,
		&i.RootRequestID,
		&i.CreatedAt,
		&i.BudgetTokens,
		&i.BudgetDeadlineAt,
		&i.RootCreatedAt,
	)
	return i, err
}

const subagentTargetInAncestors = `-- name: SubagentTargetInAncestors :one
SELECT (a.agent_id = $2::uuid OR $2::uuid = ANY(a.call_path))::boolean
FROM vela.agent_requests a
WHERE a.id = $1 AND a.tenant_id = $3
`

type SubagentTargetInAncestorsParams struct {
	RequestID     uuid.UUID `json:"request_id"`
	TargetAgentID uuid.UUID `json:"target_agent_id"`
	TenantID      string    `json:"tenant_id"`
}

func (q *Queries) SubagentTargetInAncestors(ctx context.Context, arg SubagentTargetInAncestorsParams) (bool, error) {
	row := q.db.QueryRow(ctx, subagentTargetInAncestors, arg.RequestID, arg.TargetAgentID, arg.TenantID)
	var inPath bool
	err := row.Scan(&inPath)
	return inPath, err
}

const countActiveSubagentChildren = `-- name: CountActiveSubagentChildren :one
SELECT count(*)::integer
FROM vela.agent_requests
WHERE tenant_id = $1 AND parent_request_id = $2
  AND origin = 'subagent' AND status IN ('queued', 'admitted')
`

type CountActiveSubagentChildrenParams struct {
	TenantID        string    `json:"tenant_id"`
	ParentRequestID uuid.UUID `json:"parent_request_id"`
}

func (q *Queries) CountActiveSubagentChildren(ctx context.Context, arg CountActiveSubagentChildrenParams) (int32, error) {
	row := q.db.QueryRow(ctx, countActiveSubagentChildren, arg.TenantID, arg.ParentRequestID)
	var count int32
	err := row.Scan(&count)
	return count, err
}

const countSubagentTreeChildren = `-- name: CountSubagentTreeChildren :one
SELECT count(*)::integer
FROM vela.agent_requests
WHERE tenant_id = $1 AND root_request_id = $2 AND origin = 'subagent'
`

type CountSubagentTreeChildrenParams struct {
	TenantID      string    `json:"tenant_id"`
	RootRequestID uuid.UUID `json:"root_request_id"`
}

func (q *Queries) CountSubagentTreeChildren(ctx context.Context, arg CountSubagentTreeChildrenParams) (int32, error) {
	row := q.db.QueryRow(ctx, countSubagentTreeChildren, arg.TenantID, arg.RootRequestID)
	var count int32
	err := row.Scan(&count)
	return count, err
}

const lockSubagentBudget = `-- name: LockSubagentBudget :exec
SELECT pg_advisory_xact_lock(hashtextextended('subagent-budget:' || $1 || ':' || $2::text, 0))
`

func (q *Queries) LockSubagentBudget(ctx context.Context, tenantID string, rootRequestID string) error {
	_, err := q.db.Exec(ctx, lockSubagentBudget, tenantID, rootRequestID)
	return err
}

const openSubagentWait = `-- name: OpenSubagentWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
VALUES ($1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10)
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' DO NOTHING
RETURNING id
`

type OpenSubagentWaitParams struct {
	TenantID     string             `json:"tenant_id"`
	AgentID      uuid.UUID          `json:"agent_id"`
	RequestUUID  uuid.UUID          `json:"request_uuid"`
	SubmissionID int64              `json:"submission_id"`
	PendingID    string             `json:"pending_id"`
	Kind         string             `json:"kind"`
	Name         pgtype.Text        `json:"name"`
	CallID       pgtype.Text        `json:"call_id"`
	Display      []byte             `json:"display"`
	DeadlineAt   pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) OpenSubagentWait(ctx context.Context, arg OpenSubagentWaitParams) (uuid.UUID, error) {
	row := q.db.QueryRow(ctx, openSubagentWait,
		arg.TenantID,
		arg.AgentID,
		arg.RequestUUID,
		arg.SubmissionID,
		arg.PendingID,
		arg.Kind,
		arg.Name,
		arg.CallID,
		arg.Display,
		arg.DeadlineAt,
	)
	var id uuid.UUID
	err := row.Scan(&id)
	return id, err
}

const insertSubagentRequest = `-- name: InsertSubagentRequest :execrows
INSERT INTO vela.agent_requests
    (id, tenant_id, harness_id, request_id, aggregate_id, prompt, prompt_hash,
     agent_id, binding_id, status, origin, parent_request_id, root_request_id,
     parent_wait_id, call_depth, call_path, budget_tokens, budget_deadline_at, artifacts)
SELECT $1::uuid, $2::text, $3::text, $4::text, $5::text, $6::text, $7::text,
       $8::uuid, $9::uuid, 'queued', 'subagent', $10::uuid, $11::uuid, $12::uuid,
       parent.call_depth + 1, parent.call_path || ARRAY[parent.agent_id]::uuid[],
       $13::bigint, $14::timestamptz, $15::jsonb
FROM vela.agent_requests parent
WHERE parent.id = $10::uuid AND parent.tenant_id = $2::text
ON CONFLICT (parent_wait_id) WHERE parent_wait_id IS NOT NULL DO NOTHING
`

type InsertSubagentRequestParams struct {
	ID               uuid.UUID          `json:"id"`
	TenantID         string             `json:"tenant_id"`
	HarnessID        string             `json:"harness_id"`
	RequestID        string             `json:"request_id"`
	AggregateID      string             `json:"aggregate_id"`
	Prompt           string             `json:"prompt"`
	PromptHash       string             `json:"prompt_hash"`
	AgentID          uuid.UUID          `json:"agent_id"`
	BindingID        uuid.UUID          `json:"binding_id"`
	ParentRequestID  uuid.UUID          `json:"parent_request_id"`
	RootRequestID    uuid.UUID          `json:"root_request_id"`
	ParentWaitID     uuid.UUID          `json:"parent_wait_id"`
	BudgetTokens     int64              `json:"budget_tokens"`
	BudgetDeadlineAt pgtype.Timestamptz `json:"budget_deadline_at"`
	Artifacts        []byte             `json:"artifacts"`
}

func (q *Queries) InsertSubagentRequest(ctx context.Context, arg InsertSubagentRequestParams) (int64, error) {
	result, err := q.db.Exec(ctx, insertSubagentRequest,
		arg.ID,
		arg.TenantID,
		arg.HarnessID,
		arg.RequestID,
		arg.AggregateID,
		arg.Prompt,
		arg.PromptHash,
		arg.AgentID,
		arg.BindingID,
		arg.ParentRequestID,
		arg.RootRequestID,
		arg.ParentWaitID,
		arg.BudgetTokens,
		arg.BudgetDeadlineAt,
		arg.Artifacts,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getSubagentChildByParentWait = `-- name: GetSubagentChildByParentWait :one
SELECT id, tenant_id, agent_id, request_id, parent_request_id, root_request_id,
       parent_wait_id, call_depth, call_path, origin, budget_tokens,
       budget_deadline_at, artifacts
FROM vela.agent_requests
WHERE parent_wait_id = $1 AND tenant_id = $2
`

type GetSubagentChildByParentWaitParams struct {
	ParentWaitID uuid.UUID `json:"parent_wait_id"`
	TenantID     string    `json:"tenant_id"`
}

type GetSubagentChildByParentWaitRow struct {
	ID               uuid.UUID               `json:"id"`
	TenantID         string                  `json:"tenant_id"`
	AgentID          uuid.UUID               `json:"agent_id"`
	RequestID        string                  `json:"request_id"`
	ParentRequestID  uuid.NullUUID           `json:"parent_request_id"`
	RootRequestID    uuid.NullUUID           `json:"root_request_id"`
	ParentWaitID     uuid.NullUUID           `json:"parent_wait_id"`
	CallDepth        int32                   `json:"call_depth"`
	CallPath         pgtype.Array[uuid.UUID] `json:"call_path"`
	Origin           string                  `json:"origin"`
	BudgetTokens     pgtype.Int8             `json:"budget_tokens"`
	BudgetDeadlineAt pgtype.Timestamptz      `json:"budget_deadline_at"`
	Artifacts        []byte                  `json:"artifacts"`
}

func (q *Queries) GetSubagentChildByParentWait(ctx context.Context, arg GetSubagentChildByParentWaitParams) (GetSubagentChildByParentWaitRow, error) {
	row := q.db.QueryRow(ctx, getSubagentChildByParentWait, arg.ParentWaitID, arg.TenantID)
	var i GetSubagentChildByParentWaitRow
	err := row.Scan(
		&i.ID,
		&i.TenantID,
		&i.AgentID,
		&i.RequestID,
		&i.ParentRequestID,
		&i.RootRequestID,
		&i.ParentWaitID,
		&i.CallDepth,
		&i.CallPath,
		&i.Origin,
		&i.BudgetTokens,
		&i.BudgetDeadlineAt,
		&i.Artifacts,
	)
	return i, err
}

const setWaitChildRequest = `-- name: SetWaitChildRequest :execrows
UPDATE vela.request_waits
SET child_request_id = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND child_request_id IS NULL
`

type SetWaitChildRequestParams struct {
	ID             uuid.UUID     `json:"id"`
	ChildRequestID uuid.NullUUID `json:"child_request_id"`
}

func (q *Queries) SetWaitChildRequest(ctx context.Context, arg SetWaitChildRequestParams) (int64, error) {
	result, err := q.db.Exec(ctx, setWaitChildRequest, arg.ID, arg.ChildRequestID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getActiveAggregateBindingID = `-- name: GetActiveAggregateBindingID :one
SELECT active_binding_id
FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id IS NOT NULL
`

type GetActiveAggregateBindingIDParams struct {
	TenantID    string    `json:"tenant_id"`
	AgentID     uuid.UUID `json:"agent_id"`
	AggregateID string    `json:"aggregate_id"`
}

func (q *Queries) GetActiveAggregateBindingID(ctx context.Context, arg GetActiveAggregateBindingIDParams) (uuid.NullUUID, error) {
	row := q.db.QueryRow(ctx, getActiveAggregateBindingID, arg.TenantID, arg.AgentID, arg.AggregateID)
	var activeBindingID uuid.NullUUID
	err := row.Scan(&activeBindingID)
	return activeBindingID, err
}

const consumeSubagentBudget = `-- name: ConsumeSubagentBudget :execrows
UPDATE vela.agent_requests
SET budget_tokens = GREATEST(0, budget_tokens - $2::bigint)
WHERE id = $1 AND budget_tokens IS NOT NULL
`

type ConsumeSubagentBudgetParams struct {
	ID     uuid.UUID `json:"id"`
	Tokens int64     `json:"tokens"`
}

func (q *Queries) ConsumeSubagentBudget(ctx context.Context, arg ConsumeSubagentBudgetParams) (int64, error) {
	result, err := q.db.Exec(ctx, consumeSubagentBudget, arg.ID, arg.Tokens)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}
