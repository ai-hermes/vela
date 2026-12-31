-- Rows built before 046 can pin their skill digest when format 1 reproduces the layer.
ALTER TABLE vela.config_bundles
    ADD COLUMN builder_version integer NOT NULL DEFAULT 1 CHECK (builder_version > 0),
    ADD COLUMN skill_content_digest text CHECK (skill_content_digest ~ '^sha256:[0-9a-f]{64}$');

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT INSERT (builder_version, skill_content_digest),
            UPDATE (builder_version, skill_content_digest, layer_diff_id)
            ON vela.config_bundles TO vela_control_runtime;
    END IF;
END;
$$;
