CREATE TABLE vela.binding_config_gates (
    binding_id uuid PRIMARY KEY REFERENCES vela.actor_bindings(id),
    mode text NOT NULL CHECK (mode IN ('', 'false', 'echo', 'verify')),
    substrate_version text NOT NULL,
    measured_at timestamptz NOT NULL
);
ALTER TABLE vela.actor_config_assignments
    ADD COLUMN desired_digests text[] NOT NULL DEFAULT '{}',
    ADD COLUMN base_template text;
ALTER TABLE vela.config_bundles
    ADD COLUMN unpacked_bytes bigint CHECK (unpacked_bytes > 0),
    ADD COLUMN unpacked_diff_id text;
ALTER TABLE vela.request_input_receipts
    ADD COLUMN child_checked_at timestamptz,
    ADD COLUMN child_terminal boolean NOT NULL DEFAULT false;

DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON vela.binding_config_gates TO vela_control_runtime;
        GRANT UPDATE (unpacked_bytes, unpacked_diff_id) ON vela.config_bundles TO vela_control_runtime;
    END IF;
END $$;
