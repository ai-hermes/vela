-- name: InsertAggregateBindingPlaceholder :exec
INSERT INTO vela.aggregate_bindings
    (tenant_id, agent_id, aggregate_id, desired_actor_name, state, lease_owner, lease_expires_at, updated_at)
VALUES ($1, $2, $3, $4, 'provisioning', $5,
        clock_timestamp() + ($6::bigint * interval '1 microsecond'), clock_timestamp())
ON CONFLICT (tenant_id, agent_id, aggregate_id) DO NOTHING;

-- name: GetAggregateBindingForUpdate :one
SELECT * FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
FOR UPDATE;

-- name: GetAggregateBinding :one
SELECT * FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3;

-- name: ClaimAggregateBinding :one
UPDATE vela.aggregate_bindings
SET state = 'provisioning',
    lease_owner = $4,
    lease_expires_at = clock_timestamp() + ($5::bigint * interval '1 microsecond'),
    last_error = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
RETURNING *;

-- name: ClaimAggregateResumeLease :one
UPDATE vela.aggregate_bindings
SET lease_owner = sqlc.arg(lease_owner)::text,
    lease_expires_at = clock_timestamp() + (sqlc.arg(lease_micros)::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'suspended' AND active_binding_id IS NOT NULL
RETURNING lease_expires_at, updated_at, config_fence_epoch;

-- name: CheckAggregateResumeLease :one
SELECT EXISTS (
    SELECT 1 FROM vela.aggregate_bindings
    WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
      AND state = 'suspended' AND active_binding_id = sqlc.arg(active_binding_id)::uuid AND lease_owner = sqlc.arg(lease_owner)::text
      AND config_fence_epoch = sqlc.arg(config_fence_epoch)::bigint AND lease_expires_at > clock_timestamp()
);

-- name: CountNonRetiredAggregateBindings :one
SELECT count(*)::integer FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND state <> 'retired';

-- name: CountOtherNonRetiredAggregateBindings :one
SELECT count(*)::integer FROM vela.aggregate_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id <> $3 AND state <> 'retired';

-- name: TouchAggregateBinding :exec
UPDATE vela.aggregate_bindings
SET last_activity_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3;

-- name: SetAggregateBindingActive :exec
UPDATE vela.aggregate_bindings
SET state = 'active',
    active_binding_id = $4,
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    retry_count = 0,
    next_retry_at = NULL,
    egress_template_hash = $5,
    suspended_at = NULL,
    last_activity_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3;

-- name: CommitAggregateResume :execrows
UPDATE vela.aggregate_bindings
SET state = 'active',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = NULL,
    suspended_at = NULL,
    last_activity_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'suspended' AND active_binding_id = sqlc.arg(active_binding_id)::uuid AND lease_owner = sqlc.arg(lease_owner)::text
  AND config_fence_epoch = sqlc.arg(config_fence_epoch)::bigint AND lease_expires_at > clock_timestamp()
  AND NOT EXISTS (SELECT FROM vela.binding_rollback_states st
    WHERE st.binding_id = sqlc.arg(active_binding_id)::uuid
      AND (st.revert_pending OR st.revert_epoch > st.reconciled_epoch));

-- name: FailAggregateResume :execrows
UPDATE vela.aggregate_bindings
SET lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = sqlc.arg(last_error)::text,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'suspended' AND active_binding_id = sqlc.arg(active_binding_id)::uuid AND lease_owner = sqlc.arg(lease_owner)::text
  AND config_fence_epoch = sqlc.arg(config_fence_epoch)::bigint AND lease_expires_at > clock_timestamp();

-- name: FailAggregateBinding :execrows
UPDATE vela.aggregate_bindings
SET state = 'failed',
    last_error = $5,
    lease_owner = NULL,
    lease_expires_at = NULL,
    retry_count = retry_count + 1,
    next_retry_at = clock_timestamp() + (LEAST($7::double precision, $6::double precision * power(2, LEAST(retry_count, 30)))::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'provisioning' AND lease_owner = $4;

-- name: FailLostAggregateBinding :execrows
UPDATE vela.aggregate_bindings
SET state = 'failed',
    last_error = $5,
    lease_owner = NULL,
    lease_expires_at = NULL,
    suspended_at = NULL,
    retry_count = retry_count + 1,
    next_retry_at = clock_timestamp() + (LEAST($7::double precision, $6::double precision * power(2, LEAST(retry_count, 30)))::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = $4 AND state IN ('active', 'suspended');

-- name: ReclaimExpiredProvisioning :execrows
UPDATE vela.aggregate_bindings
SET state = 'failed',
    last_error = 'provisioning lease expired',
    lease_owner = NULL,
    lease_expires_at = NULL,
    retry_count = retry_count + 1,
    next_retry_at = clock_timestamp() + (LEAST($2::double precision, $1::double precision * power(2, LEAST(retry_count, 30)))::bigint * interval '1 microsecond'),
    updated_at = clock_timestamp()
WHERE state = 'provisioning'
  AND (lease_expires_at IS NULL OR lease_expires_at < clock_timestamp());

-- name: SuspendAggregateBinding :execrows
UPDATE vela.aggregate_bindings
SET state = 'suspended',
    suspended_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'active' AND active_binding_id = $4;

-- name: UpdateAggregateEgressHash :execrows
UPDATE vela.aggregate_bindings
SET egress_template_hash = $5,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = $4 AND state IN ('active', 'suspended');

-- name: ClaimAggregateDeleting :execrows
UPDATE vela.aggregate_bindings b
SET state = 'deleting',
    updated_at = clock_timestamp()
WHERE b.tenant_id = $1 AND b.agent_id = $2 AND b.aggregate_id = $3
  AND b.active_binding_id = $4
  AND (b.state = 'deleting' OR (b.state = 'suspended' AND NOT EXISTS (
      SELECT 1 FROM vela.agent_requests r
      WHERE r.binding_id = $4 AND r.status IN ('queued', 'admitted')
  )));

-- name: RetireAggregateBindingAfterDelete :execrows
UPDATE vela.aggregate_bindings
SET state = 'retired',
    suspended_at = NULL,
    last_error = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = $4 AND state IN ('deleting', 'suspended');

-- name: FailAggregateDelete :execrows
UPDATE vela.aggregate_bindings
SET last_error = $5,
    lease_owner = NULL, lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = $4 AND state = 'deleting';

-- name: RetireAggregateBinding :one
UPDATE vela.aggregate_bindings
SET state = 'retired',
    suspended_at = NULL,
    last_error = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
RETURNING *;

-- name: ResetAggregateBinding :one
UPDATE vela.aggregate_bindings
SET generation = generation + 1,
    desired_actor_name = $4,
    state = 'retired',
    active_binding_id = NULL,
    suspended_at = NULL,
    last_error = NULL,
    lease_owner = NULL,
    lease_expires_at = NULL,
    retry_count = 0,
    next_retry_at = NULL,
    last_activity_at = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
RETURNING *;

-- name: ListRetryableFailed :many
SELECT * FROM vela.aggregate_bindings
WHERE state = 'failed'
  AND retry_count < $1
  AND (next_retry_at IS NULL OR next_retry_at <= $2)
ORDER BY COALESCE(next_retry_at, 'epoch'::timestamptz), tenant_id, agent_id, aggregate_id
LIMIT $3;

-- name: ListIdleActive :many
SELECT ab.* FROM vela.aggregate_bindings ab
WHERE ab.state = 'active'
  AND ab.active_binding_id IS NOT NULL
  AND COALESCE(ab.last_activity_at, ab.created_at) < $1
  AND NOT EXISTS (
      SELECT 1 FROM vela.agent_requests r
      WHERE r.binding_id = ab.active_binding_id
        AND (r.status = 'queued'
             OR (r.status = 'admitted' AND COALESCE(r.runtime_state, '') <> 'interrupted')
             OR (r.status IN ('queued', 'admitted') AND r.cancel_requested_at IS NOT NULL)
             OR EXISTS (SELECT 1 FROM vela.request_waits w
                        WHERE w.request_uuid = r.id AND w.state IN ('resolved', 'delivering')))
  )
ORDER BY COALESCE(ab.last_activity_at, ab.created_at), ab.tenant_id, ab.agent_id, ab.aggregate_id
LIMIT $2;

-- name: ClaimAggregateSuspending :execrows
UPDATE vela.aggregate_bindings ab
SET state = 'suspending',
    lease_owner = $4,
    lease_expires_at = clock_timestamp() + ($5::bigint * interval '1 microsecond'),
    suspend_claimed_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE ab.tenant_id = $1 AND ab.agent_id = $2 AND ab.aggregate_id = $3
  AND ab.state = 'active'
  AND ab.active_binding_id = $6
  AND ab.last_activity_at IS NOT DISTINCT FROM $7::timestamptz
  AND NOT EXISTS (
      SELECT 1 FROM vela.agent_requests r
      WHERE r.binding_id = ab.active_binding_id
        AND (r.status = 'queued'
             OR (r.status = 'admitted' AND COALESCE(r.runtime_state, '') <> 'interrupted')
             OR (r.status IN ('queued', 'admitted') AND r.cancel_requested_at IS NOT NULL)
             OR EXISTS (SELECT 1 FROM vela.request_waits w
                        WHERE w.request_uuid = r.id AND w.state IN ('resolved', 'delivering')))
  );

-- name: RestoreAggregateSuspending :execrows
UPDATE vela.aggregate_bindings
SET state = 'active',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_activity_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'suspending' AND active_binding_id = $4 AND lease_owner = $5;

-- name: CommitAggregateSuspending :execrows
UPDATE vela.aggregate_bindings
SET state = 'suspended',
    suspended_at = clock_timestamp(),
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'suspending' AND active_binding_id = $4 AND lease_owner = $5;

-- name: ReclaimExpiredSuspending :execrows
UPDATE vela.aggregate_bindings
SET state = 'active',
    lease_owner = NULL,
    lease_expires_at = NULL,
    updated_at = clock_timestamp()
WHERE state = 'suspending'
  AND (lease_expires_at IS NULL OR lease_expires_at < clock_timestamp());

-- name: TouchAggregateActivity :execrows
UPDATE vela.aggregate_bindings
SET last_activity_at = clock_timestamp(),
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND state = 'active' AND active_binding_id = $4;

-- name: ListEgressCandidates :many
SELECT * FROM vela.aggregate_bindings
WHERE active_binding_id IS NOT NULL AND (state IN ('active', 'suspended') OR
    (state = 'config_switching' AND switch_kind = 'egress' AND lease_expires_at <= clock_timestamp()))
ORDER BY updated_at, tenant_id, agent_id, aggregate_id
LIMIT $1;

-- name: ListIdentityCandidates :many
SELECT * FROM vela.aggregate_bindings
WHERE state IN ('active', 'suspended') AND active_binding_id IS NOT NULL
ORDER BY updated_at, tenant_id, agent_id, aggregate_id
LIMIT $1;

-- name: ListDeleteCandidates :many
SELECT ab.* FROM vela.aggregate_bindings ab
WHERE ab.active_binding_id IS NOT NULL
  AND (
      ab.state = 'deleting'
      OR (ab.state = 'suspended'
          AND COALESCE(ab.last_activity_at, ab.suspended_at, ab.updated_at) < $1)
  )
ORDER BY COALESCE(ab.last_activity_at, ab.suspended_at, ab.updated_at), ab.tenant_id, ab.agent_id, ab.aggregate_id
LIMIT $2;

-- name: TouchAggregateBindingForBinding :execrows
UPDATE vela.aggregate_bindings
SET last_activity_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3 AND active_binding_id = $4;

-- name: ListAggregateBindings :many
SELECT ab.tenant_id, ab.agent_id, ab.aggregate_id, ab.state,
       ab.desired_actor_name, ab.generation, b.actor_uid, ab.active_binding_id, b.harness_id,
       ab.last_activity_at, ab.last_error, ab.created_at, ab.updated_at
FROM vela.aggregate_bindings ab
LEFT JOIN vela.actor_bindings b
    ON b.tenant_id = ab.tenant_id AND b.agent_id = ab.agent_id AND b.id = ab.active_binding_id
WHERE ab.tenant_id = $1 AND ab.agent_id = $2
ORDER BY ab.aggregate_id;

-- name: GetAggregateBindingView :one
SELECT ab.tenant_id, ab.agent_id, ab.aggregate_id, ab.state,
       ab.desired_actor_name, ab.generation, b.actor_uid, ab.active_binding_id, b.harness_id,
       ab.last_activity_at, ab.last_error, ab.created_at, ab.updated_at
FROM vela.aggregate_bindings ab
LEFT JOIN vela.actor_bindings b
    ON b.tenant_id = ab.tenant_id AND b.agent_id = ab.agent_id AND b.id = ab.active_binding_id
WHERE ab.tenant_id = $1 AND ab.agent_id = $2 AND ab.aggregate_id = $3;
