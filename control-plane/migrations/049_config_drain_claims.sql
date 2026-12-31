CREATE TABLE vela.config_drain_claims (
    id uuid PRIMARY KEY,
    binding_id uuid NOT NULL REFERENCES vela.actor_bindings(id) ON DELETE CASCADE,
    fence_epoch bigint NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX config_drain_claims_binding_idx ON vela.config_drain_claims (binding_id, expires_at);
ALTER TABLE vela.aggregate_bindings ADD COLUMN config_prepared_epoch bigint;

DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, DELETE ON vela.config_drain_claims TO vela_control_runtime;
    END IF;
END $$;
