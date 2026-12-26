-- Agent-produced artifacts (agent-artifacts.md §5.2). Request harvest imports
-- runtime-published files directly into the uploaded state; tenant uploads keep
-- source='upload' and never set the request/runtime columns.
ALTER TABLE vela.artifacts
    ADD COLUMN source text NOT NULL DEFAULT 'upload'
        CHECK (source IN ('upload', 'agent')),
    ADD COLUMN request_id uuid NULL REFERENCES vela.agent_requests (id) ON DELETE SET NULL,
    ADD COLUMN runtime_artifact_id text NULL,
    ADD COLUMN expires_at timestamptz NULL,
    ADD CONSTRAINT artifacts_agent_shape CHECK (
        (source = 'upload' AND request_id IS NULL AND runtime_artifact_id IS NULL)
        OR (source = 'agent' AND runtime_artifact_id IS NOT NULL AND expires_at IS NOT NULL)
    );

-- A retried harvest must not import the same runtime artifact twice.
CREATE UNIQUE INDEX artifacts_request_runtime_id
    ON vela.artifacts (request_id, runtime_artifact_id)
    WHERE source = 'agent';

-- Bounded TTL cleanup scans only due, still-live agent imports.
CREATE INDEX artifacts_agent_expiry
    ON vela.artifacts (expires_at)
    WHERE source = 'agent' AND state = 'uploaded';
