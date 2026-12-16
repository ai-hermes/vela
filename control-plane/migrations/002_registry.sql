CREATE TABLE vela.tenants (
    id text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE vela.tenant_api_keys (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES vela.tenants(id),
    key_hash text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz
);

CREATE TABLE vela.agents (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES vela.tenants(id),
    name text NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    is_default boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, id),
    UNIQUE (tenant_id, name)
);
CREATE UNIQUE INDEX agents_default_idx ON vela.agents (tenant_id) WHERE is_default;

CREATE TABLE vela.actor_bindings (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL,
    agent_id uuid NOT NULL UNIQUE,
    cluster_id text NOT NULL,
    atespace text NOT NULL,
    actor_name text NOT NULL,
    actor_uid text NOT NULL,
    harness_id text NOT NULL UNIQUE,
    credential_ref text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents(tenant_id, id),
    UNIQUE (cluster_id, atespace, actor_name),
    UNIQUE (cluster_id, actor_uid),
    UNIQUE (tenant_id, agent_id, id, harness_id)
);

ALTER TABLE vela.agent_requests ADD COLUMN agent_id uuid;
ALTER TABLE vela.agent_requests ADD COLUMN binding_id uuid;
