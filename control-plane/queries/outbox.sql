-- name: InsertOutbox :exec
INSERT INTO vela.outbox (aggregate_id, event_type, payload)
VALUES ($1, $2, $3);

-- name: ListStaleQueuedDispatches :many
SELECT r.id AS request_pk, o.id AS outbox_id, o.stream_entry_id,
       GREATEST(r.created_at, r.dispatch_reenqueued_at)::timestamptz AS last_enqueued_at,
       sweep.started_at::timestamptz AS sweep_started_at
FROM vela.agent_requests r
CROSS JOIN (SELECT COALESCE(sqlc.narg(sweep_started_at)::timestamptz, statement_timestamp()) AS started_at) sweep
JOIN LATERAL (
    SELECT published.id, published.published_at, published.stream_entry_id
    FROM vela.outbox published
    WHERE published.aggregate_id = r.id AND published.event_type = sqlc.arg(queued_event)::text
    ORDER BY published.id DESC
    LIMIT 1
) o ON o.published_at IS NOT NULL
WHERE r.status = 'queued' AND r.cancel_requested_at IS NULL
  AND GREATEST(r.created_at, r.dispatch_reenqueued_at)
      <= sweep.started_at - sqlc.arg(stale_after)::interval
  AND (GREATEST(r.created_at, r.dispatch_reenqueued_at), r.id)
      > (sqlc.arg(after_time)::timestamptz, sqlc.arg(after_id)::uuid)
  AND (r.dispatch_next_attempt_at IS NULL OR r.dispatch_next_attempt_at <= statement_timestamp())
ORDER BY GREATEST(r.created_at, r.dispatch_reenqueued_at), r.id
LIMIT sqlc.arg(batch_limit)::int;

-- name: ReenqueueLostQueued :execrows
-- Update the locked request together with the insert so concurrent scans
-- recheck the cooldown on the request row even with an older outbox snapshot.
WITH candidates AS (
    SELECT r.id
    FROM vela.agent_requests r
    JOIN vela.outbox observed ON observed.aggregate_id = r.id
    WHERE observed.id = ANY(sqlc.arg(lost_outbox_ids)::bigint[])
      AND observed.event_type = sqlc.arg(queued_event)::text AND observed.published_at IS NOT NULL
      AND r.status = 'queued' AND r.cancel_requested_at IS NULL
      AND GREATEST(r.created_at, r.dispatch_reenqueued_at)
          <= statement_timestamp() - sqlc.arg(stale_after)::interval
      AND (r.dispatch_next_attempt_at IS NULL OR r.dispatch_next_attempt_at <= statement_timestamp())
      AND NOT EXISTS (
          SELECT 1 FROM vela.outbox o
          WHERE o.aggregate_id = r.id AND o.event_type = sqlc.arg(queued_event)::text
            AND o.id > observed.id
      )
      AND NOT EXISTS (
          SELECT 1 FROM vela.outbox pending
          WHERE pending.aggregate_id = r.id AND pending.event_type = sqlc.arg(queued_event)::text
            AND pending.published_at IS NULL
      )
    ORDER BY GREATEST(r.created_at, r.dispatch_reenqueued_at), r.id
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
SET published_at = clock_timestamp(), attempts = attempts + 1, stream_entry_id = sqlc.arg(entry_id)::text
WHERE id = sqlc.arg(id);

-- name: DeferOutbox :exec
UPDATE vela.outbox
SET attempts = attempts + 1,
    next_attempt_at = clock_timestamp()
        + interval '1 second' * LEAST(60, power(2, LEAST(attempts, 6)))
WHERE id = $1;
