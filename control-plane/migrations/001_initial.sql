CREATE SCHEMA IF NOT EXISTS vela;

CREATE TABLE IF NOT EXISTS vela.agent_requests (
    id uuid PRIMARY KEY,
    tenant_id text NOT NULL,
    harness_id text NOT NULL,
    request_id text NOT NULL,
    prompt text NOT NULL,
    prompt_hash text NOT NULL,
    status text NOT NULL CHECK (status IN ('queued', 'dispatching', 'admitted', 'completed', 'failed')),
    actor_submission_id bigint,
    result jsonb,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, harness_id, request_id)
);

CREATE INDEX IF NOT EXISTS agent_requests_reconcile_idx
    ON vela.agent_requests (status, updated_at)
    WHERE status = 'admitted';

CREATE TABLE IF NOT EXISTS vela.outbox (
    id bigserial PRIMARY KEY,
    aggregate_id uuid NOT NULL REFERENCES vela.agent_requests(id) ON DELETE CASCADE,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx
    ON vela.outbox (next_attempt_at, id)
    WHERE published_at IS NULL;
