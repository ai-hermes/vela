-- name: InsertOutbox :exec
INSERT INTO vela.outbox (aggregate_id, event_type, payload)
VALUES ($1, $2, $3);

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
