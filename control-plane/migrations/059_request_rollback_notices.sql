CREATE TABLE vela.request_rollback_notices (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id text NOT NULL,
    agent_id uuid NOT NULL,
    request_uuid uuid NOT NULL,
    binding_id uuid NOT NULL,
    revert_epoch bigint NOT NULL CHECK (revert_epoch >= 0),
    receipt_id uuid NULL,
    wait_id uuid NULL,
    created_submission_id bigint NULL CHECK (created_submission_id IS NULL OR created_submission_id > 0),
    reason text NOT NULL CHECK (reason IN ('workspace_rollback', 'snapshot_rollback')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant_id, agent_id, request_uuid)
        REFERENCES vela.agent_requests (tenant_id, agent_id, id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX request_rollback_notices_dedupe ON vela.request_rollback_notices
    (request_uuid, revert_epoch, reason, COALESCE(wait_id, '00000000-0000-0000-0000-000000000000'::uuid),
     COALESCE(receipt_id, '00000000-0000-0000-0000-000000000000'::uuid), COALESCE(created_submission_id, -1));
CREATE INDEX request_rollback_notices_receipt
    ON vela.request_rollback_notices (receipt_id, revert_epoch) WHERE receipt_id IS NOT NULL;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT ON vela.request_rollback_notices TO vela_control_runtime;
        GRANT USAGE ON SEQUENCE vela.request_rollback_notices_id_seq TO vela_control_runtime;
    END IF;
END $$;
