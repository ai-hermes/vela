-- name: InsertTenant :exec
INSERT INTO vela.tenants(id) VALUES ($1);

-- name: EnsureTenant :exec
INSERT INTO vela.tenants(id) VALUES ($1) ON CONFLICT DO NOTHING;

-- name: InsertAPIKey :exec
INSERT INTO vela.tenant_api_keys(id, tenant_id, key_hash) VALUES ($1, $2, $3);

-- name: AuthenticateKey :one
SELECT tenant_id FROM vela.tenant_api_keys WHERE key_hash = $1 AND revoked_at IS NULL;

-- name: RevokeAPIKey :execrows
UPDATE vela.tenant_api_keys SET revoked_at = COALESCE(revoked_at, clock_timestamp())
WHERE tenant_id = $1 AND id = $2;

-- name: InsertAgent :one
INSERT INTO vela.agents(id, tenant_id, name, is_default, isolation_policy, harness_adapter)
VALUES ($1, $2, $3, $4, $5, $6) RETURNING *;

-- name: InsertAgentLegacy :one
INSERT INTO vela.agents(id, tenant_id, name, is_default)
VALUES ($1, $2, $3, $4)
RETURNING id, tenant_id, name, enabled, is_default, created_at,
          'shared'::text AS isolation_policy, 'pi-durable'::text AS harness_adapter;

-- name: InsertBinding :exec
INSERT INTO vela.actor_bindings
(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref, aggregate_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10);

-- name: InsertBindingLegacy :exec
INSERT INTO vela.actor_bindings
(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);

-- name: GetAgent :one
SELECT * FROM vela.agents WHERE tenant_id = $1 AND id = $2;

-- name: GetAgentForKeyShare :one
-- Request admission lock: FOR KEY SHARE lets concurrent submissions for the
-- same Agent proceed and does not block unrelated FK key-share checks, while
-- still conflicting with the FOR UPDATE lock taken by enable/disable and
-- config revision mutations.
SELECT * FROM vela.agents WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE;

-- name: LockAgentForUpdate :one
-- Exclusive row lock for Agent enable/disable and config revision transitions
-- that must serialize with each other and with admission's FOR KEY SHARE lock.
SELECT * FROM vela.agents WHERE tenant_id = $1 AND id = $2 FOR UPDATE;

-- name: GetAgentByName :one
SELECT * FROM vela.agents WHERE tenant_id = $1 AND name = $2;

-- name: ListAgents :many
SELECT * FROM vela.agents WHERE tenant_id = $1 ORDER BY created_at, id;

-- name: GetDefaultAgent :one
SELECT id FROM vela.agents WHERE tenant_id = $1 AND is_default;

-- name: SetAgentEnabled :one
UPDATE vela.agents SET enabled = $3 WHERE tenant_id = $1 AND id = $2 RETURNING *;

-- name: GetBinding :one
SELECT * FROM vela.actor_bindings WHERE id = $1;

-- name: GetAgentBinding :one
SELECT * FROM vela.actor_bindings
WHERE tenant_id = $1 AND agent_id = $2 AND aggregate_id IS NULL;

-- name: BackfillBinding :exec
UPDATE vela.agent_requests SET agent_id = $3, binding_id = $4
WHERE tenant_id = $1 AND harness_id = $2 AND agent_id IS NULL;

-- name: ListTenants :many
SELECT id, created_at FROM vela.tenants ORDER BY created_at, id;

-- name: GetTenant :one
SELECT id, created_at FROM vela.tenants WHERE id = $1;

-- name: ListAPIKeys :many
SELECT id, tenant_id, created_at, revoked_at
FROM vela.tenant_api_keys
WHERE tenant_id = $1
ORDER BY created_at, id;

-- name: LookupActorBinding :one
SELECT b.tenant_id, b.agent_id, a.isolation_policy, b.aggregate_id, ab.generation
FROM vela.actor_bindings b
JOIN vela.agents a
  ON a.tenant_id = b.tenant_id AND a.id = b.agent_id
LEFT JOIN vela.aggregate_bindings ab
  ON ab.tenant_id = b.tenant_id AND ab.agent_id = b.agent_id AND ab.active_binding_id = b.id
WHERE b.atespace = $1 AND b.actor_name = $2 AND b.actor_uid = $3
  -- Fail closed: a disabled agent has no live identity, and a dedicated
  -- aggregate that is being deleted or has been retired is no longer a binding
  -- (RetireAggregateBindingAfterDelete keeps active_binding_id, so the old LEFT
  -- JOIN alone would still resolve it with a generation).
  AND a.enabled
  AND NOT EXISTS (
      SELECT 1 FROM vela.aggregate_bindings ex
      WHERE ex.tenant_id = b.tenant_id AND ex.agent_id = b.agent_id
        AND ex.aggregate_id = b.aggregate_id
        AND ex.state IN ('retired', 'deleting')
  );

-- name: ListOboBindingRows :many
SELECT b.id, b.tenant_id, b.agent_id, b.atespace, b.actor_name, b.actor_uid,
       b.aggregate_id, a.enabled AS agent_enabled, a.isolation_policy,
       t.suspended_at AS tenant_suspended_at,
       g.suspended_at AS global_suspended_at,
       ab.active_binding_id, ab.state AS aggregate_state
FROM vela.actor_bindings b
JOIN vela.agents a
  ON a.tenant_id = b.tenant_id AND a.id = b.agent_id
JOIN vela.tenants t
  ON t.id = b.tenant_id
CROSS JOIN vela.global_kill_switch g
LEFT JOIN vela.aggregate_bindings ab
  ON b.aggregate_id IS NOT NULL
 AND ab.tenant_id = b.tenant_id
 AND ab.agent_id = b.agent_id
 AND ab.aggregate_id = b.aggregate_id
WHERE b.cluster_id = $1 AND b.actor_uid = $2;

-- name: ActorNameInUse :one
SELECT (
    EXISTS (
        SELECT 1 FROM vela.actor_bindings b
        WHERE b.cluster_id = $1 AND b.atespace = $2 AND b.actor_name = $3
          AND b.aggregate_id IS NULL
    )
    OR EXISTS (
        SELECT 1 FROM vela.aggregate_bindings ab
        JOIN vela.actor_bindings b
          ON b.tenant_id = ab.tenant_id AND b.agent_id = ab.agent_id AND b.id = ab.active_binding_id
        WHERE b.cluster_id = $1 AND b.atespace = $2 AND b.actor_name = $3
          AND ab.state <> 'retired'
    )
    OR EXISTS (
        SELECT 1 FROM vela.aggregate_bindings ab
        JOIN vela.actor_bindings b
          ON b.tenant_id = ab.tenant_id AND b.agent_id = ab.agent_id AND b.aggregate_id IS NULL
        WHERE b.cluster_id = $1 AND b.atespace = $2
          AND ab.desired_actor_name = $3
          AND ab.state NOT IN ('retired', 'failed')
    )
)::boolean;
