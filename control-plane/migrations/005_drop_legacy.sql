-- Remove the pre-Agent request identity and the never-written dispatching state.
ALTER TABLE vela.agent_requests
    DROP CONSTRAINT IF EXISTS agent_requests_tenant_id_harness_id_request_id_key;
ALTER TABLE vela.agent_requests
    DROP CONSTRAINT IF EXISTS agent_requests_status_check;
ALTER TABLE vela.agent_requests
    ADD CONSTRAINT agent_requests_status_check
    CHECK (status IN ('queued', 'admitted', 'completed', 'failed'));
