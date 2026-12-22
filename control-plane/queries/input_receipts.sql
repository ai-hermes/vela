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
UPDATE vela.request_input_receipts
SET state = 'delivering',
    claim_gen = claim_gen + 1,
    lease_owner = $2,
    lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND state = 'queued'
RETURNING id, tenant_id, agent_id, request_uuid, wait_id, idempotency_key, request_hash, kind, payload,
          state, input_id, created_submission_id, rejection_status, last_error,
          delivery_attempts, next_attempt_at, claim_gen, lease_owner, lease_expires_at,
          created_at, updated_at, accepted_at, rejected_at;

-- name: ClaimDueMessageInputs :many
WITH due AS (
    SELECT id
    FROM vela.request_input_receipts
    WHERE wait_id IS NULL
      AND ((state = 'queued' AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp()))
        OR (state = 'delivering' AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())))
    ORDER BY COALESCE(next_attempt_at, created_at), id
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
    input_id = $3,
    created_submission_id = $4,
    accepted_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE id = $1 AND wait_id IS NULL AND claim_gen = $2 AND state = 'delivering';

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

-- name: RejectRequestMessageInputs :execrows
UPDATE vela.request_input_receipts
SET state = 'rejected',
    rejection_status = 409,
    last_error = 'message input cannot target a terminal submission',
    rejected_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE request_uuid = $1 AND wait_id IS NULL AND state IN ('queued', 'delivering');

-- name: AcceptWaitReceipt :execrows
UPDATE vela.request_input_receipts r
SET state = 'accepted',
    rejection_status = NULL,
    last_error = NULL,
    accepted_at = clock_timestamp(),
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
