-- name: GetRequestForWaitUpdate :one
SELECT id, tenant_id, agent_id, status, actor_submission_id, runtime_state, runtime_observed_at,
       cancel_requested_at, cancel_reason, cancel_attempts, cancel_claim_gen, cancel_accepted_at,
       parent_request_id, root_request_id, parent_wait_id, last_error, budget_tokens, budget_deadline_at
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE;

-- Ordinary observations preserve void waits as tombstones. Rollback
-- compensation inserts a successor only after verifying the restored target.
-- name: OpenSubmissionWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, pending_id,
     kind, name, call_id, display, state, deadline_at)
SELECT $1, $2, 'submission_input', $3, $4, $5, $6, $7, $8, $9, 'open', $10
WHERE NOT EXISTS (SELECT FROM vela.request_waits
    WHERE request_uuid = $3 AND pending_id = $5 AND subject_type = 'submission_input' AND state = 'void')
ON CONFLICT (request_uuid, pending_id) WHERE subject_type = 'submission_input' AND state <> 'void' DO NOTHING
RETURNING id;

-- name: VoidMissingSubmissionWaits :execrows
UPDATE vela.request_waits
SET state = 'void',
    resolution_source = 'runtime',
    resolution = NULL,
    last_rejection = NULL,
    last_rejection_status = NULL,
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
    last_rejection = NULL,
    last_rejection_status = NULL,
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
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    last_rejection = NULL,
    last_rejection_status = NULL,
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
    last_rejection = NULL,
    last_rejection_status = NULL,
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
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND state IN ('open', 'resolved', 'delivering');

-- name: CleanupWait :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    updated_at = clock_timestamp()
WHERE id = $1 AND cleared_at IS NULL;

-- name: GetWait :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE id = $1;

-- name: GetWaitReceipt :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at,
       accepted_at, cleared_at
FROM vela.request_waits
WHERE request_uuid = $1 AND resolution_key = $2;

-- name: SettleRequest :execrows
UPDATE vela.agent_requests
SET status = $2,
    result = $3,
    last_error = $4,
    dispatch_next_attempt_at = NULL,
    cancel_next_attempt_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND status IN ('queued', 'admitted');

-- name: ListBindingInFlightRequestIDs :many
SELECT id
FROM vela.agent_requests
WHERE binding_id = $1 AND status IN ('queued', 'admitted')
ORDER BY COALESCE(root_request_id, id), id
FOR UPDATE;

-- name: VoidRequestWaits :execrows
UPDATE vela.request_waits
SET state = CASE WHEN state IN ('open', 'resolved', 'delivering') THEN 'void' ELSE state END,
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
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
    last_rejection = NULL,
    last_rejection_status = NULL,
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

-- name: ClaimDueWaits :many
WITH due AS (
    SELECT id
    FROM vela.request_waits
    WHERE (state = 'resolved' AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp()))
       OR (state = 'delivering' AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp()))
    ORDER BY COALESCE(next_attempt_at, deadline_at, created_at), id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.request_waits w
SET state = 'delivering',
    delivery_attempts = w.delivery_attempts + CASE WHEN w.state = 'delivering' THEN 1 ELSE 0 END,
    claim_gen = w.claim_gen + 1,
    lease_owner = $1,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
FROM due
WHERE w.id = due.id
RETURNING w.id, w.tenant_id, w.agent_id, w.subject_type, w.request_uuid, w.subject_ref, w.submission_id, w.pending_id, w.kind, w.name, w.call_id, w.display, w.route, w.state, w.deadline_at, w.resolution_kind, w.resolution_source, w.resolution, w.resolution_key, w.resolution_hash, w.resolved_by, w.child_request_id, w.delivery_attempts, w.next_attempt_at, w.claim_gen, w.lease_owner, w.lease_expires_at, w.last_error, w.last_rejection, w.last_rejection_status, w.created_at, w.updated_at, w.resolved_at, w.accepted_at, w.cleared_at;

-- name: RetryWaitDelivery :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    delivery_attempts = delivery_attempts + 1,
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering';

-- name: RetryWaitConflict :execrows
UPDATE vela.request_waits
SET state = 'resolved',
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering';

-- name: VoidWaitDelivery :one
UPDATE vela.request_waits
SET state = 'void',
    resolution = NULL,
    display = CASE WHEN display IS NULL THEN NULL ELSE display - 'arguments' END,
    last_rejection = NULL,
    last_rejection_status = NULL,
    cleared_at = COALESCE(cleared_at, clock_timestamp()),
    delivery_attempts = delivery_attempts + 1,
    last_error = $3,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $2 AND state = 'delivering'
RETURNING request_uuid;

-- name: DueOpenWaits :many
SELECT id, tenant_id, agent_id, request_uuid, child_request_id, kind, name, pending_id
FROM vela.request_waits
WHERE state = 'open' AND deadline_at <= clock_timestamp()
  AND NOT (subject_type = 'policy_decision' AND kind = 'tool.call')
ORDER BY deadline_at, id
LIMIT $1;

-- name: ExpireWait :one
WITH target AS (
    SELECT rw.id, rw.deadline_at,
           CASE WHEN kind = 'event'
                     AND route IS NOT NULL
                     AND route->>'source' = 'timer'
                     AND route->>'at' ~ '^-?[0-9]+$'
                THEN (route->>'at')::numeric <= extract(epoch from deadline_at) * 1000
                ELSE false END AS timer_fires
    FROM vela.request_waits rw
    WHERE rw.id = $1 AND rw.state = 'open' AND rw.deadline_at <= clock_timestamp()
)
UPDATE vela.request_waits w
SET state = 'resolved',
    resolution_kind = CASE
        WHEN w.subject_type = 'policy_decision' THEN 'deny'
        WHEN t.timer_fires THEN 'result' ELSE 'error' END,
    resolution_source = CASE
        WHEN w.subject_type = 'policy_decision' THEN 'timeout'
        WHEN t.timer_fires THEN 'timer' ELSE 'timeout' END,
    resolution = CASE
        WHEN w.subject_type = 'policy_decision' THEN
            COALESCE(w.resolution, '{}'::jsonb) || jsonb_build_object('decision', jsonb_build_object(
                'decision', 'deny', 'reason', 'policy_timeout', 'source', 'timeout'))
        WHEN t.timer_fires THEN jsonb_build_object(
        'output', jsonb_build_object('source', 'timer', 'firedAt',
            to_char(t.deadline_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')))
        ELSE $2::jsonb END,
    resolved_at = clock_timestamp(),
    next_attempt_at = clock_timestamp(),
    updated_at = clock_timestamp()
FROM target t
WHERE w.id = t.id AND w.state = 'open' AND w.deadline_at <= clock_timestamp()
RETURNING w.resolution_kind, w.resolution_source, w.resolution;

-- name: DueQueuedCancellations :many
SELECT id, tenant_id, agent_id, actor_submission_id, cancel_reason
FROM vela.agent_requests
WHERE cancel_requested_at IS NOT NULL AND status = 'queued'
  AND (cancel_reason = 'emergency_stop' OR (NOT dedicated_dispatch_started AND NOT EXISTS (
      SELECT FROM vela.dispatch_claims c WHERE c.request_id = agent_requests.id)))
ORDER BY cancel_requested_at, id
FOR UPDATE SKIP LOCKED
LIMIT $1;

-- name: ClaimCancelCandidates :many
WITH due AS (
    SELECT id
    FROM vela.agent_requests
    WHERE cancel_requested_at IS NOT NULL
      AND ($3::uuid IS NULL OR id = $3)
      AND status = 'admitted'
      AND cancel_accepted_at IS NULL
      AND (cancel_next_attempt_at IS NULL OR cancel_next_attempt_at <= clock_timestamp())
    ORDER BY cancel_requested_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.agent_requests r
SET cancel_claim_gen = r.cancel_claim_gen + 1,
    cancel_next_attempt_at = clock_timestamp() + ($1::bigint * interval '1 microsecond')
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.harness_id, r.request_id, r.prompt, r.prompt_hash,
          r.status, r.actor_submission_id, r.result, r.last_error, r.created_at,
          r.updated_at, r.agent_id, r.binding_id, r.aggregate_id, r.dispatch_attempts,
          r.dispatch_next_attempt_at, r.origin, r.parent_request_id, r.root_request_id,
          r.parent_wait_id, r.call_depth, r.call_path, r.runtime_state,
          r.runtime_observed_at, r.observed_seq, r.cancel_requested_at, r.cancel_reason,
          r.cancel_attempts, r.cancel_next_attempt_at, r.cancel_claim_gen,
          r.cancel_accepted_at, r.budget_tokens, r.budget_deadline_at, r.artifacts;

-- name: RecordCancelFailure :one
UPDATE vela.agent_requests
SET cancel_attempts = cancel_attempts + 1,
    cancel_next_attempt_at = $3
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL AND cancel_accepted_at IS NULL
RETURNING cancel_attempts;

-- name: MarkCancelAccepted :execrows
UPDATE vela.agent_requests
SET cancel_accepted_at = COALESCE(cancel_accepted_at, clock_timestamp()),
    cancel_next_attempt_at = NULL
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL;

-- name: GetSubmissionWaitByPending :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2 AND pending_id = $3
  AND subject_type = 'submission_input'
ORDER BY (state <> 'void') DESC, created_at DESC, id DESC
LIMIT 1
FOR UPDATE;

-- name: LookupSubmissionWaitByPending :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2 AND pending_id = $3
  AND subject_type = 'submission_input'
ORDER BY (state <> 'void') DESC, created_at DESC, id DESC
LIMIT 1;

-- name: ClaimWaitByID :one
UPDATE vela.request_waits
SET state = 'delivering',
    claim_gen = claim_gen + 1,
    lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE id = $1 AND state = 'resolved'
RETURNING id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id, pending_id, kind, name, call_id, display, route, state, deadline_at, resolution_kind, resolution_source, resolution, resolution_key, resolution_hash, resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status, created_at, updated_at, resolved_at, accepted_at, cleared_at;

-- name: ReopenWaitUserInput :one
UPDATE vela.request_waits
SET state = 'open',
    resolution_kind = NULL,
    resolution_source = NULL,
    resolution = NULL,
    resolved_at = NULL,
    next_attempt_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = $3,
    last_rejection = $3,
    last_rejection_status = $2,
    updated_at = clock_timestamp()
WHERE id = $1 AND claim_gen = $4 AND state = 'delivering'
RETURNING request_uuid;

-- name: RequestHasOpenWait :one
SELECT EXISTS (
    SELECT 1 FROM vela.request_waits
    WHERE tenant_id = $1 AND request_uuid = $2
      AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval'
)::boolean;

-- name: ListOpenSubmissionWaits :many
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref, submission_id,
       pending_id, kind, name, call_id, display, route, state, deadline_at,
       resolution_kind, resolution_source, resolution, resolution_key, resolution_hash,
       resolved_by, child_request_id, delivery_attempts, next_attempt_at, claim_gen,
       lease_owner, lease_expires_at, last_error, last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = $2
  AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval'
ORDER BY created_at, id;

-- name: ListRequestWaiting :many
SELECT DISTINCT request_uuid
FROM vela.request_waits
WHERE tenant_id = $1 AND request_uuid = ANY($2::uuid[])
  AND subject_type = 'submission_input' AND state = 'open' AND kind <> 'approval';


-- name: DeferCancel :execrows
UPDATE vela.agent_requests
SET cancel_next_attempt_at = $3
WHERE id = $1 AND cancel_claim_gen = $2 AND status = 'admitted'
  AND cancel_requested_at IS NOT NULL AND cancel_accepted_at IS NULL;
