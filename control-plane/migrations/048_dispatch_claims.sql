CREATE TABLE vela.dispatch_claims (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests(id) ON DELETE CASCADE,
    binding_id uuid NOT NULL REFERENCES vela.actor_bindings(id) ON DELETE CASCADE,
    owner uuid NOT NULL,
    fence_epoch bigint NOT NULL,
    expires_at timestamptz NOT NULL
);

CREATE INDEX dispatch_claims_binding_idx ON vela.dispatch_claims (binding_id);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE, DELETE ON vela.dispatch_claims TO vela_control_runtime;
    END IF;
END;
$$;
