-- Request harvest (request-harvest.md §2). Staging keeps the request
-- admitted; the leased worker settles it after all harvest steps finish.

-- name: StageRequestSettlement :execrows
UPDATE vela.agent_requests
SET pending_settlement = $2,
    harvest_state = 'pending',
    harvest_deadline_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL,
    -- A terminal observation invalidates any cached interrupted state and
    -- advances the observation clock, so an in-flight poll issued before
    -- staging cannot repopulate it. The request must stay non-idle until
    -- harvest settles it.
    runtime_state = NULL,
    runtime_observed_at = clock_timestamp()
WHERE id = $1
  AND status = 'admitted'
  AND harvest_state IS DISTINCT FROM 'pending';

-- name: ClaimPendingHarvests :many
WITH due AS (
    SELECT id
    FROM vela.agent_requests
    WHERE harvest_state = 'pending'
      AND status = 'admitted'
      AND (harvest_lease_expires_at IS NULL OR harvest_lease_expires_at <= clock_timestamp())
    ORDER BY harvest_deadline_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
UPDATE vela.agent_requests r
SET harvest_lease_owner = $1,
    harvest_lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 microsecond')
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.agent_id, r.binding_id, r.aggregate_id, r.harness_id,
          r.request_id, r.actor_submission_id, r.status, r.pending_settlement,
          r.harvest_deadline_at, r.harvest_lease_owner, r.harvest_lease_expires_at;

-- name: LockHarvestClaim :one
SELECT harvest_state, harvest_lease_owner, harvest_lease_expires_at, pending_settlement
FROM vela.agent_requests
WHERE id = $1
FOR UPDATE;

-- name: SetRequestHarvest :execrows
UPDATE vela.agent_requests
SET harvest_state = 'done',
    harvest = COALESCE($2::jsonb, harvest, '{}'::jsonb),
    pending_settlement = NULL,
    harvest_lease_owner = NULL,
    harvest_lease_expires_at = NULL
WHERE id = $1;

-- name: SetHarvestTimeoutDiagnostic :execrows
UPDATE vela.agent_requests
SET last_error = CASE
        WHEN last_error IS NULL THEN 'request harvest timed out'
        ELSE last_error || '; request harvest timed out'
    END
WHERE id = $1;
