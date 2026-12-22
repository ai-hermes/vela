-- name: GetRequestForWaitUpdate :one
SELECT id, tenant_id, agent_id, status, actor_submission_id, runtime_state, runtime_observed_at,
       cancel_requested_at, parent_request_id, parent_wait_id, last_error
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE;

-- name: OpenSubmissionWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
VALUES ($1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10)
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' DO NOTHING
RETURNING id;

-- name: VoidMissingSubmissionWaits :execrows
UPDATE vela.request_waits
SET state = 'void',
    resolution_source = 'runtime',
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND subject_type = 'submission_input'
  AND state = 'open'
  AND (pending_id IS NULL OR NOT (pending_id = ANY($2::text[])))
  AND created_at < $3::timestamptz;

-- name: ClearMissingSubmissionWaits :execrows
UPDATE vela.request_waits
SET resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND subject_type = 'submission_input'
  AND state IN ('accepted', 'void')
  AND cleared_at IS NULL
  AND (pending_id IS NULL OR NOT (pending_id = ANY($2::text[])))
  AND created_at < $3::timestamptz;

-- name: UpdateRequestObservation :execrows
UPDATE vela.agent_requests
SET runtime_state = $2,
    runtime_observed_at = $3,
    updated_at = CASE WHEN $4::boolean THEN clock_timestamp() ELSE updated_at END
WHERE id = $1 AND status = 'admitted';

-- name: AcceptWait :one
UPDATE vela.request_waits
SET state = 'accepted',
    accepted_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
RETURNING request_uuid;

-- name: MarkRequestAccepted :execrows
UPDATE vela.agent_requests
SET runtime_state = NULL,
    runtime_observed_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE id = $1 AND status = 'admitted';

-- name: ResolveWait :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    resolution_kind = $3,
    resolution_source = $4,
    resolution = $5,
    resolution_key = $6,
    resolution_hash = $7,
    resolved_by = $8,
    resolved_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    next_attempt_at = clock_timestamp()
WHERE id = $1 AND request_uuid = $2 AND state = 'open';

-- name: VoidWait :execrows
UPDATE vela.request_waits
SET state = 'void',
    resolution_source = $2,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND state IN ('open', 'resolved', 'delivering');

-- name: CleanupWait :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND cleared_at IS NULL;

-- name: GetWait :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE id = $1;

-- name: GetWaitReceipt :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE request_uuid = $1 AND resolution_key = $2;

-- name: SettleRequest :execrows
UPDATE vela.agent_requests
SET status = $2,
    result = $3,
    last_error = $4,
    dispatch_next_attempt_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND status IN ('queued', 'admitted');

-- name: ListBindingInFlightRequestIDs :many
SELECT id
FROM vela.agent_requests
WHERE binding_id = $1 AND status IN ('queued', 'admitted')
ORDER BY id
FOR UPDATE;

-- name: VoidRequestWaits :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND cleared_at IS NULL;

-- name: ResolveParentWait :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    resolution_kind = $2,
    resolution_source = 'subagent',
    resolution = $3,
    resolved_by = $4,
    resolved_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    next_attempt_at = clock_timestamp()
WHERE id = $1 AND state = 'open';

-- name: CancelChildRequests :execrows
UPDATE vela.agent_requests
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = $2,
    updated_at = clock_timestamp()
WHERE (parent_request_id = $1
       OR parent_wait_id IN (SELECT id FROM vela.request_waits WHERE request_uuid = $1))
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL;

-- name: CancelRequestByID :execrows
UPDATE vela.agent_requests
SET cancel_requested_at = clock_timestamp(),
    cancel_reason = $2,
    updated_at = clock_timestamp()
WHERE id = $1
  AND status IN ('queued', 'admitted')
  AND cancel_requested_at IS NULL;

-- name: TouchRequestUpdatedAt :execrows
UPDATE vela.agent_requests
SET updated_at = clock_timestamp()
WHERE id = $1;
