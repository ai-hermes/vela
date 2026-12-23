-- Request callback endpoints and outbox (batch 5.2a, docs/callbacks.md §2,
-- §3, §5.1). 5.2b adds outbox writes and delivery; only the schema and
-- endpoint registration/request linkage land here.

CREATE TABLE vela.callback_endpoints (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    agent_id            uuid NULL,
    url                 text NOT NULL CHECK (
                            url ~ '^https://'
                            AND octet_length(url) <= 2048
                            AND url !~ '[[:space:]]'
                            AND position('#' in url) = 0
                            AND url !~ '^https://[^/?#]*@'
                        ),
    enabled             boolean NOT NULL DEFAULT true,
    events              text[] NOT NULL DEFAULT ARRAY['request.completed','request.failed','request.waiting']::text[],
    timeout_ms          integer NOT NULL DEFAULT 10000 CHECK (timeout_ms >= 1000 AND timeout_ms <= 30000),
    secret_ciphertext   bytea NOT NULL CHECK (octet_length(secret_ciphertext) > 0),
    secret_key_version  integer NOT NULL DEFAULT 1 CHECK (secret_key_version > 0),
    created_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (cardinality(events) > 0),
    CHECK (events <@ ARRAY['request.completed','request.failed','request.waiting']::text[]),
    UNIQUE (tenant_id, url),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX callback_endpoints_tenant_created_idx
    ON vela.callback_endpoints (tenant_id, created_at, id);

-- Outbox rows for signed callback delivery. Events are inserted in the same
-- transaction as the triggering state change (5.2b); dedupe_key makes outbox
-- writes idempotent per logical event.
CREATE TABLE vela.callback_deliveries (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    endpoint_id       uuid NULL REFERENCES vela.callback_endpoints (id) ON DELETE SET NULL,
    request_id        uuid NOT NULL,
    event             text NOT NULL CHECK (event IN ('request.completed', 'request.failed', 'request.waiting')),
    dedupe_key        text NOT NULL UNIQUE CHECK (char_length(dedupe_key) > 0),
    payload           jsonb NOT NULL CHECK (octet_length(payload::text) <= 65536),
    status            text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivering', 'delivered', 'dead')),
    attempts          integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_until       timestamptz NULL,
    last_error        text NULL,
    last_status_code  integer NULL,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    delivered_at      timestamptz NULL,
    dead_at           timestamptz NULL,
    FOREIGN KEY (tenant_id, request_id) REFERENCES vela.agent_requests (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX callback_deliveries_due_idx
    ON vela.callback_deliveries (next_attempt_at)
    WHERE status IN ('pending', 'delivering');
CREATE INDEX callback_deliveries_endpoint_idx
    ON vela.callback_deliveries (endpoint_id)
    WHERE endpoint_id IS NOT NULL;
CREATE INDEX callback_deliveries_request_idx
    ON vela.callback_deliveries (request_id, created_at DESC, id DESC);
CREATE INDEX callback_deliveries_tenant_idx
    ON vela.callback_deliveries (tenant_id, created_at DESC, id DESC);

-- Requests reference a registered endpoint. Deleting the endpoint clears the
-- reference without touching the request route/identity; already submitted
-- requests keep their original admission.
ALTER TABLE vela.agent_requests
    ADD COLUMN callback_endpoint_id uuid NULL
    REFERENCES vela.callback_endpoints (id) ON DELETE SET NULL;

CREATE INDEX agent_requests_callback_endpoint_idx
    ON vela.agent_requests (callback_endpoint_id)
    WHERE callback_endpoint_id IS NOT NULL;
