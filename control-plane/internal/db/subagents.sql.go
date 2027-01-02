// Hand-maintained queries matching the sqlc style used by the other files in
// this package (sqlc is not run in this repository). Source: queries/subagents.sql.

package db

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const selectDBClock = `-- name: SelectDBClock :one
SELECT clock_timestamp()::timestamptz
`

func (q *Queries) SelectDBClock(ctx context.Context) (time.Time, error) {
	row := q.db.QueryRow(ctx, selectDBClock)
	var ts time.Time
	err := row.Scan(&ts)
	return ts, err
}

const getSubagentParentContext = `-- name: GetSubagentParentContext :one
SELECT p.id, p.tenant_id, p.agent_id, p.aggregate_id, p.call_depth,
       p.call_path, p.root_request_id, p.created_at
FROM vela.agent_requests p
WHERE p.id = $1 AND p.tenant_id = $2
`

type GetSubagentParentContextParams struct {
	ID       uuid.UUID `json:"id"`
	TenantID string    `json:"tenant_id"`
}

type GetSubagentParentContextRow struct {
	ID            uuid.UUID               `json:"id"`
	TenantID      string                  `json:"tenant_id"`
	AgentID       uuid.UUID               `json:"agent_id"`
	AggregateID   string                  `json:"aggregate_id"`
	CallDepth     int32                   `json:"call_depth"`
	CallPath      pgtype.Array[uuid.UUID] `json:"call_path"`
	RootRequestID uuid.NullUUID           `json:"root_request_id"`
	CreatedAt     pgtype.Timestamptz      `json:"created_at"`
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
	)
	return i, err
}

const lockSubagentRoot = `-- name: LockSubagentRoot :one
SELECT id, tenant_id, budget_tokens, budget_deadline_at, created_at
FROM vela.agent_requests
WHERE id = $1 AND tenant_id = $2
FOR UPDATE
`

type LockSubagentRootParams struct {
	ID       uuid.UUID `json:"id"`
	TenantID string    `json:"tenant_id"`
}

type LockSubagentRootRow struct {
	ID               uuid.UUID          `json:"id"`
	TenantID         string             `json:"tenant_id"`
	BudgetTokens     pgtype.Int8        `json:"budget_tokens"`
	BudgetDeadlineAt pgtype.Timestamptz `json:"budget_deadline_at"`
	CreatedAt        pgtype.Timestamptz `json:"created_at"`
}

func (q *Queries) LockSubagentRoot(ctx context.Context, arg LockSubagentRootParams) (LockSubagentRootRow, error) {
	row := q.db.QueryRow(ctx, lockSubagentRoot, arg.ID, arg.TenantID)
	var i LockSubagentRootRow
	err := row.Scan(&i.ID, &i.TenantID, &i.BudgetTokens, &i.BudgetDeadlineAt, &i.CreatedAt)
	return i, err
}

const ensureSubagentTree = `-- name: EnsureSubagentTree :execrows
INSERT INTO vela.subagent_call_trees
    (root_request_id, tenant_id, limit_tokens, used_tokens, reserved_tokens,
     root_reserved_tokens, deadline_at)
VALUES ($1, $2, $3, 0, $4, $4, $5)
ON CONFLICT (root_request_id) DO NOTHING
`

type EnsureSubagentTreeParams struct {
	RootRequestID uuid.UUID          `json:"root_request_id"`
	TenantID      string             `json:"tenant_id"`
	LimitTokens   int64              `json:"limit_tokens"`
	RootReserved  int64              `json:"root_reserved"`
	DeadlineAt    pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) EnsureSubagentTree(ctx context.Context, arg EnsureSubagentTreeParams) (int64, error) {
	result, err := q.db.Exec(ctx, ensureSubagentTree,
		arg.RootRequestID, arg.TenantID, arg.LimitTokens, arg.RootReserved, arg.DeadlineAt)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const getSubagentTreeForUpdate = `-- name: GetSubagentTreeForUpdate :one
SELECT root_request_id, tenant_id, limit_tokens, used_tokens, reserved_tokens,
       root_reserved_tokens, root_charged_tokens, deadline_at
FROM vela.subagent_call_trees
WHERE root_request_id = $1 AND tenant_id = $2
FOR UPDATE
`

type GetSubagentTreeForUpdateParams struct {
	RootRequestID uuid.UUID `json:"root_request_id"`
	TenantID      string    `json:"tenant_id"`
}

type GetSubagentTreeForUpdateRow struct {
	RootRequestID      uuid.UUID          `json:"root_request_id"`
	TenantID           string             `json:"tenant_id"`
	LimitTokens        int64              `json:"limit_tokens"`
	UsedTokens         int64              `json:"used_tokens"`
	ReservedTokens     int64              `json:"reserved_tokens"`
	RootReservedTokens int64              `json:"root_reserved_tokens"`
	RootChargedTokens  int64              `json:"root_charged_tokens"`
	DeadlineAt         pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) GetSubagentTreeForUpdate(ctx context.Context, arg GetSubagentTreeForUpdateParams) (GetSubagentTreeForUpdateRow, error) {
	row := q.db.QueryRow(ctx, getSubagentTreeForUpdate, arg.RootRequestID, arg.TenantID)
	var i GetSubagentTreeForUpdateRow
	err := row.Scan(
		&i.RootRequestID,
		&i.TenantID,
		&i.LimitTokens,
		&i.UsedTokens,
		&i.ReservedTokens,
		&i.RootReservedTokens,
		&i.RootChargedTokens,
		&i.DeadlineAt,
	)
	return i, err
}

const reserveSubagentTreeBudget = `-- name: ReserveSubagentTreeBudget :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at
`

type ReserveSubagentTreeBudgetParams struct {
	RootRequestID uuid.UUID `json:"root_request_id"`
	Reservation   int64     `json:"reservation"`
	TenantID      string    `json:"tenant_id"`
}

type ReserveSubagentTreeBudgetRow struct {
	LimitTokens        int64              `json:"limit_tokens"`
	UsedTokens         int64              `json:"used_tokens"`
	ReservedTokens     int64              `json:"reserved_tokens"`
	RootReservedTokens int64              `json:"root_reserved_tokens"`
	RootChargedTokens  int64              `json:"root_charged_tokens"`
	DeadlineAt         pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) ReserveSubagentTreeBudget(ctx context.Context, arg ReserveSubagentTreeBudgetParams) (ReserveSubagentTreeBudgetRow, error) {
	row := q.db.QueryRow(ctx, reserveSubagentTreeBudget, arg.RootRequestID, arg.Reservation, arg.TenantID)
	var i ReserveSubagentTreeBudgetRow
	err := row.Scan(&i.LimitTokens, &i.UsedTokens, &i.ReservedTokens,
		&i.RootReservedTokens, &i.RootChargedTokens, &i.DeadlineAt)
	return i, err
}

const settleSubagentTreeUsage = `-- name: SettleSubagentTreeUsage :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens - $2::bigint,
    used_tokens = used_tokens + $3::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $4
  AND reserved_tokens >= $2::bigint
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at
`

type SettleSubagentTreeUsageParams struct {
	RootRequestID uuid.UUID `json:"root_request_id"`
	Reserved      int64     `json:"reserved"`
	Tokens        int64     `json:"tokens"`
	TenantID      string    `json:"tenant_id"`
}

type SettleSubagentTreeUsageRow struct {
	LimitTokens        int64              `json:"limit_tokens"`
	UsedTokens         int64              `json:"used_tokens"`
	ReservedTokens     int64              `json:"reserved_tokens"`
	RootReservedTokens int64              `json:"root_reserved_tokens"`
	RootChargedTokens  int64              `json:"root_charged_tokens"`
	DeadlineAt         pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) SettleSubagentTreeUsage(ctx context.Context, arg SettleSubagentTreeUsageParams) (SettleSubagentTreeUsageRow, error) {
	row := q.db.QueryRow(ctx, settleSubagentTreeUsage,
		arg.RootRequestID, arg.Reserved, arg.Tokens, arg.TenantID)
	var i SettleSubagentTreeUsageRow
	err := row.Scan(&i.LimitTokens, &i.UsedTokens, &i.ReservedTokens,
		&i.RootReservedTokens, &i.RootChargedTokens, &i.DeadlineAt)
	return i, err
}

const settleSubagentRootUsage = `-- name: SettleSubagentRootUsage :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens - root_reserved_tokens,
    root_reserved_tokens = 0,
    used_tokens = used_tokens + $2::bigint,
    root_charged_tokens = root_charged_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
  AND reserved_tokens >= root_reserved_tokens
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at
`

type SettleSubagentRootUsageParams struct {
	RootRequestID uuid.UUID `json:"root_request_id"`
	Tokens        int64     `json:"tokens"`
	TenantID      string    `json:"tenant_id"`
}

type SettleSubagentRootUsageRow struct {
	LimitTokens        int64              `json:"limit_tokens"`
	UsedTokens         int64              `json:"used_tokens"`
	ReservedTokens     int64              `json:"reserved_tokens"`
	RootReservedTokens int64              `json:"root_reserved_tokens"`
	RootChargedTokens  int64              `json:"root_charged_tokens"`
	DeadlineAt         pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) SettleSubagentRootUsage(ctx context.Context, arg SettleSubagentRootUsageParams) (SettleSubagentRootUsageRow, error) {
	row := q.db.QueryRow(ctx, settleSubagentRootUsage, arg.RootRequestID, arg.Tokens, arg.TenantID)
	var i SettleSubagentRootUsageRow
	err := row.Scan(&i.LimitTokens, &i.UsedTokens, &i.ReservedTokens,
		&i.RootReservedTokens, &i.RootChargedTokens, &i.DeadlineAt)
	return i, err
}

const chargeSubagentRootUsage = `-- name: ChargeSubagentRootUsage :one
UPDATE vela.subagent_call_trees
SET used_tokens = used_tokens + $2::bigint,
    root_charged_tokens = root_charged_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at
`

type ChargeSubagentRootUsageParams struct {
	RootRequestID uuid.UUID `json:"root_request_id"`
	Tokens        int64     `json:"tokens"`
	TenantID      string    `json:"tenant_id"`
}

type ChargeSubagentRootUsageRow struct {
	LimitTokens        int64              `json:"limit_tokens"`
	UsedTokens         int64              `json:"used_tokens"`
	ReservedTokens     int64              `json:"reserved_tokens"`
	RootReservedTokens int64              `json:"root_reserved_tokens"`
	RootChargedTokens  int64              `json:"root_charged_tokens"`
	DeadlineAt         pgtype.Timestamptz `json:"deadline_at"`
}

func (q *Queries) ChargeSubagentRootUsage(ctx context.Context, arg ChargeSubagentRootUsageParams) (ChargeSubagentRootUsageRow, error) {
	row := q.db.QueryRow(ctx, chargeSubagentRootUsage, arg.RootRequestID, arg.Tokens, arg.TenantID)
	var i ChargeSubagentRootUsageRow
	err := row.Scan(&i.LimitTokens, &i.UsedTokens, &i.ReservedTokens,
		&i.RootReservedTokens, &i.RootChargedTokens, &i.DeadlineAt)
	return i, err
}

const cancelActiveSubagentRequests = `-- name: CancelActiveSubagentRequests :execrows
WITH RECURSIVE ancestors AS (
    SELECT parent_request_id AS id
    FROM vela.agent_requests
    WHERE id = $3::uuid AND parent_request_id IS NOT NULL
    UNION
    SELECT r.parent_request_id
    FROM vela.agent_requests r
    JOIN ancestors a ON r.id = a.id
    WHERE r.parent_request_id IS NOT NULL
),
due AS (
    SELECT r.id
    FROM vela.agent_requests r
    WHERE r.tenant_id = $1
      AND r.root_request_id = $2
      AND r.origin = 'subagent'
      AND r.status IN ('queued', 'admitted')
      AND r.cancel_requested_at IS NULL
      AND r.id <> $3::uuid
      AND NOT EXISTS (SELECT 1 FROM ancestors a WHERE a.id = r.id)
    ORDER BY r.id
    FOR UPDATE OF r
)
UPDATE vela.agent_requests r
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = 'subagent_budget_exceeded',
    updated_at = clock_timestamp()
FROM due
WHERE r.id = due.id
`

type CancelActiveSubagentRequestsParams struct {
	TenantID      string    `json:"tenant_id"`
	RootRequestID uuid.UUID `json:"root_request_id"`
	ExcludeID     uuid.UUID `json:"exclude_id"`
}

func (q *Queries) CancelActiveSubagentRequests(ctx context.Context, arg CancelActiveSubagentRequestsParams) (int64, error) {
	result, err := q.db.Exec(ctx, cancelActiveSubagentRequests,
		arg.TenantID, arg.RootRequestID, arg.ExcludeID)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
}

const cancelExpiredSubagentRequests = `-- name: CancelExpiredSubagentRequests :execrows
WITH due AS (
    SELECT r.id
    FROM vela.agent_requests r
    LEFT JOIN vela.subagent_call_trees t
      ON t.root_request_id = r.root_request_id AND t.tenant_id = r.tenant_id
    LEFT JOIN vela.agent_requests root
      ON root.id = r.root_request_id AND root.tenant_id = r.tenant_id
    WHERE r.origin = 'subagent'
      AND r.status IN ('queued', 'admitted')
      AND r.cancel_requested_at IS NULL
      AND ((r.budget_deadline_at IS NOT NULL AND r.budget_deadline_at <= clock_timestamp())
           OR (t.deadline_at IS NOT NULL AND t.deadline_at <= clock_timestamp())
           OR (root.budget_deadline_at IS NOT NULL AND root.budget_deadline_at <= clock_timestamp()))
    ORDER BY COALESCE(r.budget_deadline_at, t.deadline_at), r.id
    FOR UPDATE OF r SKIP LOCKED
    LIMIT $1
)
UPDATE vela.agent_requests r
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = 'subagent_budget_exceeded',
    updated_at = clock_timestamp()
FROM due
WHERE r.id = due.id
`

func (q *Queries) CancelExpiredSubagentRequests(ctx context.Context, batchLimit int32) (int64, error) {
	result, err := q.db.Exec(ctx, cancelExpiredSubagentRequests, batchLimit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected(), nil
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

const openSubagentWait = `-- name: OpenSubagentWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
SELECT $1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10
WHERE NOT EXISTS (SELECT FROM vela.request_waits
    WHERE request_uuid = $3 AND pending_id = $5 AND subject_type = 'submission_input' AND state = 'void')
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' AND state <> 'void' DO NOTHING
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
     parent_wait_id, call_depth, call_path, budget_tokens, budget_deadline_at, artifacts, model)
SELECT $1::uuid, $2::text, $3::text, $4::text, $5::text, $6::text, $7::text,
       $8::uuid, $9::uuid, 'queued', 'subagent', $10::uuid, $11::uuid, $12::uuid,
       parent.call_depth + 1, parent.call_path || ARRAY[parent.agent_id]::uuid[],
       $13::bigint, $14::timestamptz, $15::jsonb, $16::jsonb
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
	BudgetTokens     pgtype.Int8        `json:"budget_tokens"`
	BudgetDeadlineAt pgtype.Timestamptz `json:"budget_deadline_at"`
	Artifacts        []byte             `json:"artifacts"`
	Model            []byte             `json:"model"`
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
		arg.Model,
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
