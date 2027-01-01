CREATE TABLE vela.tool_call_evaluations (
    wait_id uuid PRIMARY KEY REFERENCES vela.request_waits(id) ON DELETE CASCADE,
    policy_wait_id uuid REFERENCES vela.request_waits(id) ON DELETE SET NULL,
    claim_gen bigint NOT NULL DEFAULT 0,
    claim_until timestamptz,
    decision text CHECK (decision IN ('allow', 'deny')),
    reason text NOT NULL DEFAULT '',
    CHECK (decision IS NULL OR claim_until IS NULL)
);

CREATE INDEX request_waits_open_tool_call
    ON vela.request_waits (created_at, id)
    WHERE subject_type = 'submission_input' AND kind = 'approval' AND state = 'open';

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON vela.tool_call_evaluations TO vela_control_runtime;
    END IF;
END;
$$;
