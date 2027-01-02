-- name: InsertRequest :execrows
INSERT INTO vela.agent_requests
    (id, tenant_id, harness_id, request_id, aggregate_id, prompt, prompt_hash,
     agent_id, binding_id, status, budget_tokens, budget_deadline_at, callback_endpoint_id, model)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'queued', $10, $11, sqlc.narg(callback_endpoint_id), sqlc.narg(model)::jsonb)
ON CONFLICT (tenant_id, agent_id, request_id) DO NOTHING;

-- name: GetRequestByNaturalKey :one
SELECT sqlc.embed(r), e.url AS callback_url, b.override_digest AS run_budget_override_digest
FROM vela.agent_requests r
LEFT JOIN vela.callback_endpoints e ON e.id = r.callback_endpoint_id AND e.tenant_id = r.tenant_id
LEFT JOIN vela.request_run_budgets b ON b.request_id = r.id
WHERE r.tenant_id = $1 AND r.agent_id = $2 AND r.request_id = $3;

-- name: GetRequestForTenant :one
SELECT sqlc.embed(r), e.url AS callback_url
FROM vela.agent_requests r
LEFT JOIN vela.callback_endpoints e ON e.id = r.callback_endpoint_id AND e.tenant_id = r.tenant_id
WHERE r.tenant_id = $1 AND r.id = $2;

-- name: GetRequestByID :one
SELECT sqlc.embed(r), e.url AS callback_url
FROM vela.agent_requests r
LEFT JOIN vela.callback_endpoints e ON e.id = r.callback_endpoint_id AND e.tenant_id = r.tenant_id
WHERE r.id = $1;

-- name: MarkAdmitted :execrows
UPDATE vela.agent_requests
SET status = 'admitted', actor_submission_id = $2, last_error = NULL,
    admitted_at = COALESCE(admitted_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1
  AND status IN ('queued', 'admitted')
  AND $2 > 0
  AND (actor_submission_id IS NULL OR actor_submission_id = $2);

-- name: RecordSyncCancelAccepted :exec
UPDATE vela.agent_requests
SET cancel_accepted_at = COALESCE(cancel_accepted_at, clock_timestamp())
WHERE id = $1 AND binding_id = $2 AND actor_submission_id = $3;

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
WHERE id = $1 AND status = 'queued' AND cancel_requested_at IS NULL
  AND dispatch_attempts = sqlc.arg(previous_attempts)
  AND dispatch_next_attempt_at IS NOT DISTINCT FROM sqlc.narg(previous_attempt_at)::timestamptz
RETURNING dispatch_attempts;

-- name: DeferDispatch :execrows
UPDATE vela.agent_requests
SET dispatch_next_attempt_at = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND status = 'queued' AND cancel_requested_at IS NULL
  AND dispatch_attempts = sqlc.arg(previous_attempts)
  AND dispatch_next_attempt_at IS NOT DISTINCT FROM sqlc.narg(previous_attempt_at)::timestamptz;

-- name: ListAdmitted :many
WITH batch AS MATERIALIZED (SELECT clock_timestamp() AS issued_at)
SELECT sqlc.embed(r), batch.issued_at::timestamptz AS issued_at
FROM vela.agent_requests r CROSS JOIN batch
WHERE r.status = 'admitted' AND r.id > sqlc.arg(after_id)::uuid
  AND r.harvest_state IS DISTINCT FROM 'pending'
ORDER BY r.id
LIMIT sqlc.arg(batch_limit);

-- name: ListRequests :many
SELECT sqlc.embed(r), e.url AS callback_url
FROM vela.agent_requests r
LEFT JOIN vela.callback_endpoints e ON e.id = r.callback_endpoint_id AND e.tenant_id = r.tenant_id
WHERE r.tenant_id = sqlc.arg(tenant_id)
  AND r.agent_id = COALESCE(sqlc.narg(agent_id)::uuid, r.agent_id)
  AND r.status = COALESCE(sqlc.narg(status)::text, r.status)
  AND r.aggregate_id = COALESCE(sqlc.narg(aggregate_id)::text, r.aggregate_id)
  AND (r.created_at, r.id) < (
      COALESCE(sqlc.narg(cursor_created_at)::timestamptz, 'infinity'::timestamptz),
      COALESCE(sqlc.narg(cursor_id)::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY r.created_at DESC, r.id DESC
LIMIT sqlc.arg(limit_count)::int;

-- name: ListChildRequests :many
SELECT sqlc.embed(r), e.url AS callback_url
FROM vela.agent_requests r
LEFT JOIN vela.callback_endpoints e ON e.id = r.callback_endpoint_id AND e.tenant_id = r.tenant_id
WHERE r.tenant_id = sqlc.arg(tenant_id)
  AND r.parent_request_id = sqlc.arg(parent_request_id)::uuid
  AND r.agent_id = COALESCE(sqlc.narg(agent_id)::uuid, r.agent_id)
  AND r.status = COALESCE(sqlc.narg(status)::text, r.status)
  AND r.aggregate_id = COALESCE(sqlc.narg(aggregate_id)::text, r.aggregate_id)
  AND (r.created_at, r.id) < (
      COALESCE(sqlc.narg(cursor_created_at)::timestamptz, 'infinity'::timestamptz),
      COALESCE(sqlc.narg(cursor_id)::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
  )
ORDER BY r.created_at DESC, r.id DESC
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
    cancel_reason = sqlc.arg(reason),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL;
