-- Subagent call dispatch, call-tree lineage, cycle/depth/fanout/budget checks
-- (waits design §5.2, runtime protocol v2 §4.5).

-- name: GetSubagentParentContext :one
SELECT p.id, p.tenant_id, p.agent_id, p.aggregate_id, p.call_depth,
       p.call_path, p.root_request_id, p.created_at,
       p.budget_tokens, p.budget_deadline_at,
       COALESCE(root.created_at, p.created_at) AS root_created_at
FROM vela.agent_requests p
LEFT JOIN vela.agent_requests root
  ON root.id = COALESCE(p.root_request_id, p.id) AND root.tenant_id = p.tenant_id
WHERE p.id = $1 AND p.tenant_id = $2;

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

-- name: LockSubagentBudget :exec
SELECT pg_advisory_xact_lock(hashtextextended('subagent-budget:' || $1 || ':' || $2::text, 0));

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

-- name: ConsumeSubagentBudget :execrows
UPDATE vela.agent_requests
SET budget_tokens = GREATEST(0, budget_tokens - $2::bigint)
WHERE id = $1 AND budget_tokens IS NOT NULL;
