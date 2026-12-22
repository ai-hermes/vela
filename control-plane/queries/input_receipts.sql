-- Unified durable receipts and no-target message delivery queue for tenant
-- inputs (migration 016). Targeted waits keep their wait delivery state on
-- request_waits, but their tenant-input receipts also live here so replay is
-- keyed by (request_uuid, idempotency_key) across multiple keys per wait.

-- name: InsertInputReceipt :execrows
INSERT INTO vela.request_input_receipts
    (id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload, state)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10);

-- name: GetInputReceiptByKey :one
SELECT id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload,
       state, input_id, created_submission_id, rejection_status, last_error,
       delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at,
       created_at, updated_at, accepted_at, rejected_at
FROM vela.request_input_receipts
WHERE request_uuid = $1 AND idempotency_key = $2;

-- name: GetInputReceiptByID :one
SELECT id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload,
       state, input_id, created_submission_id, rejection_status, last_error,
       delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at,
       created_at, updated_at, accepted_at, rejected_at
FROM vela.request_input_receipts
WHERE id = $1;

-- name: ClaimMessageInputByID :one
UPDATE vela.request_input_receipts r
SET state = 'delivering',
    claim_gen = r.claim_gen + 1,
    lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE r.id = $1 AND r.wait_id IS NULL AND r.state = 'queued'
  AND NOT EXISTS (
    SELECT 1
    FROM vela.request_input_receipts e
    WHERE e.wait_id IS NULL
      AND e.request_uuid = r.request_uuid
      AND e.state IN ('queued', 'delivering')
      AND (e.created_at, e.id) < (r.created_at, r.id)
  )
RETURNING r.id, r.tenant_id, r.agent_id, r.request_uuid, r.wait_id, r.idempotency_key, r.request_hash, r.kind, r.payload,
          r.state, r.input_id, r.created_submission_id, r.rejection_status, r.last_error,
          r.delivery_attempts, r.next_attempt_at, r.claim_gen, r.lease_owner, r.lease_expires_at,
          r.created_at, r.updated_at, r.accepted_at, r.rejected_at;

-- name: ClaimDueMessageInputs :many
WITH due AS (
    SELECT r.id
    FROM vela.request_input_receipts r
    WHERE r.wait_id IS NULL
      AND (
        (r.state = 'queued'
          AND (r.next_attempt_at IS NULL OR r.next_attempt_at <= clock_timestamp())
          AND EXISTS (
            SELECT 1 FROM vela.agent_requests req
            WHERE req.id = r.request_uuid
              AND req.status = 'admitted'
              AND req.actor_submission_id IS NOT NULL
          ))
        OR
        (r.state = 'delivering'
          AND (r.lease_expires_at IS NULL OR r.lease_expires_at <= clock_timestamp()))
      )
      AND NOT EXISTS (
        SELECT 1
        FROM vela.request_input_receipts e
        WHERE e.wait_id IS NULL
          AND e.request_uuid = r.request_uuid
          AND e.state IN ('queued', 'delivering')
          AND (e.created_at, e.id) < (r.created_at, r.id)
      )
    ORDER BY r.created_at, r.id
    FOR UPDATE SKIP LOCKED
    LIMIT $2
)
UPDATE vela.request_input_receipts r
SET state = 'delivering',
    delivery_attempts = r.delivery_attempts + CASE WHEN r.state = 'delivering' THEN 1 ELSE 0 END,
    claim_gen = r.claim_gen + 1,
    lease_owner = $1,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
FROM due
WHERE r.id = due.id
RETURNING r.id, r.tenant_id, r.agent_id, r.request_uuid, r.wait_id, r.idempotency_key, r.request_hash, r.kind, r.payload,
          r.state, r.input_id, r.created_submission_id, r.rejection_status, r.last_error,
          r.delivery_attempts, r.next_attempt_at, r.claim_gen, r.lease_owner, r.lease_expires_at,
          r.created_at, r.updated_at, r.accepted_at, r.rejected_at;

-- name: AcceptMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'accepted',
    input_id = $2,
    created_submission_id = $3,
    accepted_at = COALESCE(accepted_at, clock_timestamp()),
    rejection_status = NULL,
    rejected_at = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND state <> 'accepted';

-- name: RejectMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = $3,
    last_error = $4,
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering';

-- name: RetryMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'queued',
    delivery_attempts = delivery_attempts + 1,
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering';

-- name: DeferMessageInput :execrows
UPDATE vela.request_input_receipts
SET state = 'queued',
    next_attempt_at = $3,
    last_error = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering';

-- name: RejectRequestMessageInputs :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = 409,
    last_error = 'message input cannot target a terminal submission',
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND wait_id IS NULL AND state = 'queued';

-- name: RejectRequestWaitReceipts :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = 409,
    last_error = 'input already resolved',
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND wait_id IS NOT NULL AND state IN ('queued', 'delivering');

-- name: AcceptWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'accepted',
    rejection_status = NULL,
    last_error = NULL,
    rejected_at = NULL,
    accepted_at = COALESCE(r.accepted_at, clock_timestamp()),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND (w.resolution_key IS NULL OR r.idempotency_key = w.resolution_key)
  AND r.state <> 'accepted';

-- name: RejectWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'rejected',
    rejection_status = $2,
    last_error = $3,
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND w.resolution_key IS NOT NULL
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND r.idempotency_key = w.resolution_key
  AND r.state IN ('queued', 'delivering');

-- name: RetryWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'queued',
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
FROM vela.request_waits w
WHERE w.id = $1
  AND w.resolution_key IS NOT NULL
  AND r.wait_id = w.id
  AND r.request_uuid = w.request_uuid
  AND r.idempotency_key = w.resolution_key
  AND r.state IN ('queued', 'delivering');
