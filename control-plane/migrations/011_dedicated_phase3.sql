-- Dedicated actors per aggregate (phase 3): generation-based actor names,
-- immutable bindings may now gain new rows for the same aggregate/actor name
-- (actor loss recovery, generation rotation), and historical rows no longer
-- block reuse. The immutable_binding trigger is intentionally unchanged.
ALTER TABLE vela.aggregate_bindings
    ADD COLUMN generation integer NOT NULL DEFAULT 1 CHECK (generation >= 1);

-- Allow a recreated Actor with the same deterministic name (and therefore the
-- same pi-durable harness id) to receive a new immutable binding row while
-- preserving old binding/request history.
ALTER TABLE vela.actor_bindings
    DROP CONSTRAINT IF EXISTS actor_bindings_cluster_id_atespace_actor_name_key;
ALTER TABLE vela.actor_bindings
    DROP CONSTRAINT IF EXISTS actor_bindings_harness_id_key;
DROP INDEX IF EXISTS actor_bindings_agent_aggregate_idx;

-- Retained constraints: actor_bindings_agent_shared_idx (agent_id where
-- aggregate_id IS NULL), actor_bindings_tenant_agent_id_key,
-- actor_bindings_tenant_agent_id_harness_id_key, and the cluster/actor_uid
-- uniqueness. Lookup indexes replace the dropped unique indexes.
CREATE INDEX actor_bindings_actor_name_idx
    ON vela.actor_bindings (cluster_id, atespace, actor_name);
CREATE INDEX actor_bindings_tenant_agent_aggregate_idx
    ON vela.actor_bindings (tenant_id, agent_id, aggregate_id);
