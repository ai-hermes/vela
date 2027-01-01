CREATE TABLE vela.tool_audit_collection (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests(id) ON DELETE CASCADE,
    binding_id uuid NOT NULL,
    submission_id bigint NOT NULL CHECK (submission_id > 0),
    revision bigint NOT NULL DEFAULT 0,
    cursor jsonb NOT NULL DEFAULT '{}',
    closed boolean NOT NULL DEFAULT false
);

CREATE INDEX tool_audit_collection_open ON vela.tool_audit_collection (request_id) WHERE NOT closed;

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON vela.tool_audit_collection TO vela_control_runtime;
    END IF;
END $$;
