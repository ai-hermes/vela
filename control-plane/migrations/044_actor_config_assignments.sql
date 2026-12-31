CREATE TABLE vela.actor_config_assignments (
    binding_id uuid NOT NULL REFERENCES vela.actor_bindings (id),
    actor_uid text NOT NULL CHECK (actor_uid <> ''),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'applying', 'ready', 'retry_wait', 'blocked', 'stale', 'retired')),
    blocked_reason text,
    mounted_digests text[] NOT NULL DEFAULT '{}',
    target_digest text,
    composite_digest text,
    switch_phase text,
    fence_epoch bigint NOT NULL DEFAULT 0 CHECK (fence_epoch >= 0),
    derived_template text,
    base_uid text,
    base_version text,
    lease_owner text,
    lease_expires_at timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    retry_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (binding_id, actor_uid),
    CHECK ((status = 'blocked') = (blocked_reason IS NOT NULL)),
    CHECK ((status = 'retry_wait') = (retry_at IS NOT NULL)),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

CREATE INDEX agent_requests_binding_idx ON vela.agent_requests (binding_id);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON vela.actor_config_assignments TO vela_control_runtime;
    END IF;
END;
$$;
