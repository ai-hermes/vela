-- An expired switch can be recovered only by the same kind of worker.
-- name: ClaimAggregateConfigSwitching :one
UPDATE vela.aggregate_bindings
SET state = 'config_switching',
    switch_kind = sqlc.arg(switch_kind)::text,
    switch_phase = COALESCE(switch_phase, 'claimed'),
    lease_owner = sqlc.arg(lease_owner)::text,
    lease_expires_at = clock_timestamp() + (sqlc.arg(lease_micros)::bigint * interval '1 microsecond'),
    config_prepared_epoch = CASE WHEN config_prepared_epoch = config_fence_epoch THEN config_fence_epoch + 1 END,
    config_fence_epoch = config_fence_epoch + 1,
    updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = sqlc.arg(binding_id)::uuid
  AND (state IN ('active', 'suspended')
       OR (state = 'config_switching' AND switch_kind = sqlc.arg(switch_kind)::text))
  AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
  AND sqlc.arg(lease_micros)::bigint > 0 AND sqlc.arg(lease_owner)::text <> ''
RETURNING config_fence_epoch, switch_phase;

-- name: AdvanceAggregateConfigSwitching :execrows
UPDATE vela.aggregate_bindings
SET switch_phase = sqlc.arg(next_phase)::text, updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = sqlc.arg(binding_id)::uuid AND state = 'config_switching'
  AND lease_owner = sqlc.arg(lease_owner)::text AND config_fence_epoch = sqlc.arg(fence_epoch)::bigint
  AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = active_binding_id)
  AND lease_expires_at > clock_timestamp();

-- name: ReleaseAggregateConfigSwitching :execrows
UPDATE vela.aggregate_bindings
SET state = sqlc.arg(target_state)::text,
    suspended_at = CASE WHEN sqlc.arg(target_state)::text = 'suspended'
                        THEN COALESCE(suspended_at, clock_timestamp()) END,
    last_activity_at = CASE WHEN sqlc.arg(target_state)::text = 'active'
                            THEN clock_timestamp() ELSE last_activity_at END,
    switch_kind = NULL, switch_phase = NULL,
    lease_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id = $3
  AND active_binding_id = sqlc.arg(binding_id)::uuid AND state = 'config_switching'
  AND lease_owner = sqlc.arg(lease_owner)::text AND config_fence_epoch = sqlc.arg(fence_epoch)::bigint
  AND lease_expires_at > clock_timestamp()
  AND NOT EXISTS (SELECT FROM vela.dispatch_claims WHERE binding_id = active_binding_id)
  AND sqlc.arg(target_state)::text IN ('active', 'suspended');
