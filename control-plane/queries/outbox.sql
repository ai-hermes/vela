-- name: InsertOutbox :exec
INSERT INTO vela.outbox (aggregate_id, event_type, payload)
VALUES ($1, $2, $3);

-- name: ReenqueueStaleQueued :execrows
-- Update the locked request together with the insert so concurrent scans
-- recheck the cooldown on the request row even with an older outbox snapshot.
WITH candidates AS (
    SELECT r.id
    FROM vela.agent_requests r
    WHERE r.status = 'queued' AND r.cancel_requested_at IS NULL
      AND GREATEST(r.created_at, r.dispatch_reenqueued_at)
          <= statement_timestamp() - sqlc.arg(stale_after)::interval
      AND (r.dispatch_next_attempt_at IS NULL OR r.dispatch_next_attempt_at <= statement_timestamp())
      AND NOT EXISTS (
          SELECT 1 FROM vela.outbox o
          WHERE o.aggregate_id = r.id AND o.event_type = sqlc.arg(queued_event)::text
            AND o.published_at IS NULL
      )
    ORDER BY GREATEST(r.created_at, r.dispatch_reenqueued_at), r.id
    LIMIT sqlc.arg(batch_limit)::int
    FOR NO KEY UPDATE OF r SKIP LOCKED
), repaired AS (
    UPDATE vela.agent_requests r
    SET dispatch_reenqueued_at = statement_timestamp()
    FROM candidates
    WHERE r.id = candidates.id
    RETURNING r.id, r.tenant_id, r.harness_id, r.request_id, r.prompt, r.prompt_hash
)
INSERT INTO vela.outbox (aggregate_id, event_type, payload)
SELECT id, sqlc.arg(queued_event)::text, jsonb_build_object(
    'requestDbId', id, 'tenantId', tenant_id, 'harnessId', harness_id,
    'requestId', request_id, 'prompt', prompt, 'promptHash', prompt_hash
)
FROM repaired;

-- name: ClaimOutbox :many
SELECT id, aggregate_id, event_type, payload
FROM vela.outbox
WHERE published_at IS NULL AND next_attempt_at <= clock_timestamp()
ORDER BY id
FOR UPDATE SKIP LOCKED
LIMIT $1;

-- name: MarkOutboxPublished :exec
UPDATE vela.outbox
SET published_at = clock_timestamp(), attempts = attempts + 1
WHERE id = $1;

-- name: DeferOutbox :exec
UPDATE vela.outbox
SET attempts = attempts + 1,
    next_attempt_at = clock_timestamp()
        + interval '1 second' * LEAST(60, power(2, LEAST(attempts, 6)))
WHERE id = $1;
