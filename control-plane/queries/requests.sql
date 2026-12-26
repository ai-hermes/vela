-- name: InsertRequest :execrows
INSERT INTO vela.agent_requests
    (id, tenant_id, harness_id, request_id, aggregate_id, prompt, prompt_hash,
     agent_id, binding_id, status, budget_tokens, budget_deadline_at, callback_endpoint_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'queued', $10, $11, sqlc.narg(callback_endpoint_id))
ON CONFLICT (tenant_id, agent_id, request_id) DO NOTHING;

-- name: GetRequestByNaturalKey :one
SELECT *
FROM vela.agent_requests
WHERE tenant_id = $1 AND agent_id = $2 AND request_id = $3;

-- name: GetRequestForTenant :one
SELECT *
FROM vela.agent_requests
WHERE tenant_id = $1 AND id = $2;

-- name: GetRequestByID :one
SELECT *
FROM vela.agent_requests
WHERE id = $1;

-- name: MarkAdmitted :execrows
UPDATE vela.agent_requests
SET status = 'admitted', actor_submission_id = $2, last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = $1
  AND status IN ('queued', 'admitted')
  AND (actor_submission_id IS NULL OR actor_submission_id = $2);

-- name: MarkDispatchError :exec
UPDATE vela.agent_requests
SET last_error = $2, updated_at = clock_timestamp()
WHERE id = $1 AND status = 'queued';

-- name: GetRequestDispatchState :one
SELECT dispatch_attempts, dispatch_next_attempt_at
FROM vela.agent_requests
WHERE id = $1;

-- name: RecordDispatchFailure :one
UPDATE vela.agent_requests
SET dispatch_attempts = dispatch_attempts + 1,
    dispatch_next_attempt_at = $2,
    last_error = $3,
    updated_at = clock_timestamp()
WHERE id = $1 AND status = 'queued'
RETURNING dispatch_attempts;

-- name: DeferDispatch :execrows
UPDATE vela.agent_requests
SET dispatch_next_attempt_at = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND status = 'queued';

-- name: ListAdmitted :many
WITH batch AS MATERIALIZED (SELECT clock_timestamp() AS issued_at)
SELECT r.*, batch.issued_at
FROM vela.agent_requests r CROSS JOIN batch
WHERE r.status = 'admitted' AND r.id > sqlc.arg(after_id)::uuid
  AND r.harvest_state IS DISTINCT FROM 'pending'
ORDER BY r.id
LIMIT sqlc.arg(batch_limit);

-- name: ListRequests :many
SELECT *
FROM vela.agent_requests
WHERE tenant_id = sqlc.arg(tenant_id)
  AND agent_id = COALESCE(sqlc.narg(agent_id)::uuid, agent_id)
  AND status = COALESCE(sqlc.narg(status)::text, status)
  AND aggregate_id = COALESCE(sqlc.narg(aggregate_id)::text, aggregate_id)
  AND (created_at, id) < (
      COALESCE(sqlc.narg(cursor_created_at)::timestamptz, 'infinity'::timestamptz),
      COALESCE(sqlc.narg(cursor_id)::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg(limit_count)::int;

-- name: AggregateHasInFlight :one
SELECT EXISTS (
    SELECT 1 FROM vela.agent_requests
    WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
      AND status IN ('queued', 'admitted')
)::boolean;


-- name: CancelAggregateRequests :execrows
UPDATE vela.agent_requests
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = $4,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL;
