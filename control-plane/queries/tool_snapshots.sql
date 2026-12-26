-- name: GetRequestToolSnapshot :one
SELECT s.*, ab.suspend_claimed_at
FROM vela.request_tool_snapshots s
JOIN vela.agent_requests r ON r.id = s.request_id
LEFT JOIN vela.aggregate_bindings ab
    ON ab.tenant_id = r.tenant_id AND ab.agent_id = r.agent_id
    AND ab.aggregate_id = r.aggregate_id
WHERE s.request_id = $1;

-- name: ListRequestToolCalls :many
SELECT c.record FROM vela.request_tool_calls c
JOIN vela.request_tool_snapshots s ON s.request_id = c.request_id
WHERE c.request_id = $1 AND s.generation = sqlc.arg(generation)::bigint
  AND c.ord >= sqlc.arg(after_ord)::integer
ORDER BY ord
LIMIT sqlc.arg(limit_count)::integer;

-- name: DeleteSuspendToolSnapshot :execrows
DELETE FROM vela.request_tool_snapshots
WHERE request_id = $1 AND kind = 'suspend';

-- name: InsertRequestToolSnapshot :one
INSERT INTO vela.request_tool_snapshots
    (request_id, kind, state, record_count, truncated)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (request_id) DO NOTHING
RETURNING generation, captured_at;

-- name: InsertRequestToolCall :exec
INSERT INTO vela.request_tool_calls (request_id, ord, record)
VALUES ($1, $2, $3);

-- name: ListAdmittedRequestsForBinding :many
SELECT id, tenant_id, agent_id, binding_id, aggregate_id, harness_id,
       request_id, actor_submission_id, status
FROM vela.agent_requests
WHERE binding_id = $1 AND status = 'admitted'
ORDER BY id;

-- name: GetRequestHarvestState :one
SELECT harvest_state FROM vela.agent_requests
WHERE id = $1;
