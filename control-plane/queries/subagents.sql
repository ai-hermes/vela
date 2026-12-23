-- Subagent call dispatch, call-tree lineage, cycle/depth/fanout and shared
-- call-tree budget ledger (waits design §5.2, runtime protocol v2 §4.5).

-- name: SelectDBClock :one
SELECT clock_timestamp()::timestamptz;

-- name: GetSubagentParentContext :one
SELECT p.id, p.tenant_id, p.agent_id, p.aggregate_id, p.call_depth,
       p.call_path, p.root_request_id, p.created_at
FROM vela.agent_requests p
WHERE p.id = $1 AND p.tenant_id = $2;

-- name: LockSubagentRoot :one
SELECT id, tenant_id, budget_tokens, budget_deadline_at, created_at
FROM vela.agent_requests
WHERE id = $1 AND tenant_id = $2
FOR UPDATE;

-- name: EnsureSubagentTree :execrows
INSERT INTO vela.subagent_call_trees
    (root_request_id, tenant_id, limit_tokens, used_tokens, reserved_tokens,
     root_reserved_tokens, deadline_at)
VALUES ($1, $2, $3, 0, $4, $4, $5)
ON CONFLICT (root_request_id) DO NOTHING;

-- name: GetSubagentTreeForUpdate :one
SELECT root_request_id, tenant_id, limit_tokens, used_tokens, reserved_tokens,
       root_reserved_tokens, root_charged_tokens, deadline_at
FROM vela.subagent_call_trees
WHERE root_request_id = $1 AND tenant_id = $2
FOR UPDATE;

-- name: ReserveSubagentTreeBudget :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at;

-- name: SettleSubagentTreeUsage :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens - $2::bigint,
    used_tokens = used_tokens + $3::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $4
  AND reserved_tokens >= $2::bigint
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at;

-- name: SettleSubagentRootUsage :one
UPDATE vela.subagent_call_trees
SET reserved_tokens = reserved_tokens - root_reserved_tokens,
    root_reserved_tokens = 0,
    used_tokens = used_tokens + $2::bigint,
    root_charged_tokens = root_charged_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
  AND reserved_tokens >= root_reserved_tokens
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at;

-- name: ChargeSubagentRootUsage :one
UPDATE vela.subagent_call_trees
SET used_tokens = used_tokens + $2::bigint,
    root_charged_tokens = root_charged_tokens + $2::bigint,
    updated_at = clock_timestamp()
WHERE root_request_id = $1 AND tenant_id = $3
RETURNING limit_tokens, used_tokens, reserved_tokens, root_reserved_tokens,
          root_charged_tokens, deadline_at;

-- name: CancelActiveSubagentRequests :execrows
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
    FOR UPDATE OF r SKIP LOCKED
)
UPDATE vela.agent_requests r
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = 'subagent_budget_exceeded',
    updated_at = clock_timestamp()
FROM due
WHERE r.id = due.id;

-- name: CancelExpiredSubagentRequests :execrows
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
WHERE r.id = due.id;

-- name: SubagentTargetInAncestors :one
SELECT (a.agent_id = $2::uuid OR $2::uuid = ANY(a.call_path))::boolean
FROM vela.agent_requests a
WHERE a.id = $1 AND a.tenant_id = $3;

-- name: CountActiveSubagentChildren :one
SELECT count(*)::integer
FROM vela.agent_requests
WHERE tenant_id = $1 AND parent_request_id = $2
  AND origin = 'subagent' AND status IN ('queued', 'admitted');

-- name: CountSubagentTreeChildren :one
SELECT count(*)::integer
FROM vela.agent_requests
WHERE tenant_id = $1 AND root_request_id = $2 AND origin = 'subagent';

-- name: OpenSubagentWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
VALUES ($1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10)
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' DO NOTHING
RETURNING id;

-- name: InsertSubagentRequest :execrows
INSERT INTO vela.agent_requests
    (id, tenant_id, harness_id, request_id, aggregate_id, prompt, prompt_hash,
     agent_id, binding_id, status, origin, parent_request_id, root_request_id,
     parent_wait_id, call_depth, call_path, budget_tokens, budget_deadline_at, artifacts)
SELECT sqlc.arg(id)::uuid, sqlc.arg(tenant_id)::text, sqlc.arg(harness_id)::text,
       sqlc.arg(request_id)::text, sqlc.arg(aggregate_id)::text, sqlc.arg(prompt)::text,
       sqlc.arg(prompt_hash)::text, sqlc.arg(agent_id)::uuid, sqlc.arg(binding_id)::uuid,
       'queued', 'subagent', sqlc.arg(parent_request_id)::uuid,
       sqlc.arg(root_request_id)::uuid, sqlc.arg(parent_wait_id)::uuid,
       parent.call_depth + 1, parent.call_path || ARRAY[parent.agent_id]::uuid[],
       sqlc.arg(budget_tokens)::bigint, sqlc.arg(budget_deadline_at)::timestamptz,
       sqlc.arg(artifacts)::jsonb
FROM vela.agent_requests parent
WHERE parent.id = sqlc.arg(parent_request_id)::uuid
  AND parent.tenant_id = sqlc.arg(tenant_id)::text
ON CONFLICT (parent_wait_id) WHERE parent_wait_id IS NOT NULL DO NOTHING;

-- name: GetSubagentChildByParentWait :one
SELECT id, tenant_id, agent_id, request_id, parent_request_id, root_request_id,
       parent_wait_id, call_depth, call_path, origin, budget_tokens,
       budget_deadline_at, artifacts
FROM vela.agent_requests
WHERE parent_wait_id = $1 AND tenant_id = $2;

-- name: SetWaitChildRequest :execrows
UPDATE vela.request_waits
SET child_request_id = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND child_request_id IS NULL;

-- name: GetActiveAggregateBindingID :one
SELECT active_binding_id
FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id IS NOT NULL;
