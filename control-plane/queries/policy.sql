-- Policy hooks and policy decision waits (v2 batch 4.8, migration 019).

-- name: InsertPolicyHook :one
INSERT INTO vela.policy_hooks
    (id, tenant_id, agent_id, url, enabled, events, tool_filter, timeout_ms, secret_ciphertext, secret_key_version)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
RETURNING id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
          timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at;

-- name: ListPolicyHooks :many
SELECT id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
       timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at
FROM vela.policy_hooks
WHERE tenant_id = $1
ORDER BY (agent_id IS NULL), created_at, id;

-- name: GetPolicyHook :one
SELECT id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
       timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at
FROM vela.policy_hooks
WHERE tenant_id = $1 AND id = $2;

-- name: UpdatePolicyHook :one
UPDATE vela.policy_hooks
SET agent_id = $3,
    url = $4,
    enabled = $5,
    events = $6,
    tool_filter = $7,
    generation = generation + 1,
    timeout_ms = $8,
    secret_ciphertext = $9,
    secret_key_version = $10,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND id = $2
RETURNING id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
          timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at;

-- name: DeletePolicyHook :execrows
DELETE FROM vela.policy_hooks WHERE tenant_id = $1 AND id = $2;

-- name: ResolvePolicyHook :one
SELECT id, tenant_id, agent_id, url, enabled, events, tool_filter, generation,
       timeout_ms, secret_ciphertext, secret_key_version, created_at, updated_at
FROM vela.policy_hooks
WHERE tenant_id = $1
  AND enabled
  AND $3 = ANY(events)
  AND (agent_id IS NULL OR agent_id = $2)
ORDER BY (agent_id IS NULL), created_at, id
LIMIT 1;

-- name: InsertPolicyWait :one
INSERT INTO vela.request_waits
    (tenant_id, agent_id, subject_type, request_uuid, submission_id, subject_ref,
     kind, name, display, route, state, deadline_at, resolution)
VALUES ($1, $2, 'policy_decision', $3, $4, $5, 'policy', $6, $7, $8, 'open', $9, $10)
RETURNING id, tenant_id, agent_id, subject_type, request_uuid, subject_ref,
          submission_id, pending_id, kind, name, call_id, display, route, state,
          deadline_at, resolution_kind, resolution_source, resolution, resolution_key,
          resolution_hash, resolved_by, child_request_id, delivery_attempts,
          next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error,
          last_rejection, last_rejection_status,
          created_at, updated_at, resolved_at, accepted_at, cleared_at;

-- name: LookupPolicyDecisionForCallback :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref,
       submission_id, pending_id, kind, name, call_id, display, route, state,
       deadline_at, resolution_kind, resolution_source, resolution, resolution_key,
       resolution_hash, resolved_by, child_request_id, delivery_attempts,
       next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error,
       last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE subject_type = 'policy_decision' AND kind = 'policy' AND subject_ref = $1
ORDER BY created_at DESC, id DESC
LIMIT 1;

-- name: GetPolicyWaitByActionForUpdate :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref,
       submission_id, pending_id, kind, name, call_id, display, route, state,
       deadline_at, resolution_kind, resolution_source, resolution, resolution_key,
       resolution_hash, resolved_by, child_request_id, delivery_attempts,
       next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error,
       last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE tenant_id = $1 AND subject_type = 'policy_decision' AND subject_ref = $2
FOR UPDATE;

-- name: FindPolicyWaitByInputKey :one
SELECT id, tenant_id, agent_id, subject_type, request_uuid, subject_ref,
       submission_id, pending_id, kind, name, call_id, display, route, state,
       deadline_at, resolution_kind, resolution_source, resolution, resolution_key,
       resolution_hash, resolved_by, child_request_id, delivery_attempts,
       next_attempt_at, claim_gen, lease_owner, lease_expires_at, last_error,
       last_rejection, last_rejection_status,
       created_at, updated_at, resolved_at, accepted_at, cleared_at
FROM vela.request_waits
WHERE request_uuid = $1
  AND subject_type = 'policy_decision'
  AND state IN ('open', 'resolved', 'delivering')
  AND resolution->'action'->>'idempotencyKey' = $2
ORDER BY created_at DESC, id DESC
LIMIT 1;

-- name: InsertRejectedInputReceipt :execrows
INSERT INTO vela.request_input_receipts
    (id, tenant_id, agent_id, request_uuid, idempotency_key, request_hash, kind, payload,
     state, rejection_status, last_error, rejected_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'rejected', $9, $10, clock_timestamp())
ON CONFLICT (request_uuid, idempotency_key) DO NOTHING;
