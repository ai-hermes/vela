-- Immutable settlement-time snapshot of a request's imported agent artifacts
-- (agent-artifacts.md §6-§7). Terminal SSE frames and callback payloads replay
-- this snapshot, so later artifact deletion or expiry cannot rewrite event
-- data. GET /v1/requests/:id keeps live row visibility and excludes
-- deleting/deleted artifacts.
CREATE TABLE vela.request_produced_artifacts (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    tenant_id  text NOT NULL,
    artifacts  jsonb NOT NULL CHECK (jsonb_typeof(artifacts) = 'array'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
