-- Revision IDs and digests are immutable. Referencing one revision row keeps
-- the pair together and leaves requests without a revision unpinned.
CREATE TABLE vela.request_config_pins (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    config_revision_id uuid NOT NULL REFERENCES vela.agent_config_revisions (id)
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT ON vela.request_config_pins TO vela_control_runtime;
    END IF;
END;
$$;
