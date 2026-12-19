-- Dedicated actors per aggregate (phase 1). Existing Agents remain shared.
ALTER TABLE vela.agents
    ADD COLUMN isolation_policy text NOT NULL DEFAULT 'shared'
    CHECK (isolation_policy IN ('shared', 'dedicated'));

ALTER TABLE vela.actor_bindings ADD COLUMN aggregate_id text;
ALTER TABLE vela.actor_bindings DROP CONSTRAINT actor_bindings_agent_id_key;
CREATE UNIQUE INDEX actor_bindings_agent_shared_idx
    ON vela.actor_bindings (agent_id) WHERE aggregate_id IS NULL;
CREATE UNIQUE INDEX actor_bindings_agent_aggregate_idx
    ON vela.actor_bindings (tenant_id, agent_id, aggregate_id) WHERE aggregate_id IS NOT NULL;
ALTER TABLE vela.actor_bindings
    ADD CONSTRAINT actor_bindings_tenant_agent_id_key UNIQUE (tenant_id, agent_id, id);

CREATE TABLE vela.aggregate_bindings (
    tenant_id text NOT NULL,
    agent_id uuid NOT NULL,
    aggregate_id text NOT NULL,
    active_binding_id uuid,
    desired_actor_name text NOT NULL,
    state text NOT NULL CHECK (state IN ('provisioning','active','suspended','deleting','failed','retired')),
    lease_owner text,
    lease_expires_at timestamptz,
    last_activity_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, agent_id, aggregate_id),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents(tenant_id, id),
    FOREIGN KEY (tenant_id, agent_id, active_binding_id) REFERENCES vela.actor_bindings(tenant_id, agent_id, id),
    CHECK (state <> 'active' OR active_binding_id IS NOT NULL)
);
CREATE INDEX aggregate_bindings_state_idx ON vela.aggregate_bindings (state);
