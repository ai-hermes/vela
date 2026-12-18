ALTER TABLE vela.agent_requests
    ADD COLUMN aggregate_id text NOT NULL DEFAULT 'default';

CREATE INDEX requests_tenant_created_idx
    ON vela.agent_requests (tenant_id, created_at DESC, id DESC);
CREATE INDEX requests_tenant_agent_created_idx
    ON vela.agent_requests (tenant_id, agent_id, created_at DESC, id DESC);
CREATE INDEX requests_tenant_agent_aggregate_created_idx
    ON vela.agent_requests (tenant_id, agent_id, aggregate_id, created_at DESC, id DESC);
