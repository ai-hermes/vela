-- Policy hooks (v2 batch 4.8): per-agent and per-tenant default webhook
-- configuration for request.input policy evaluation. Secrets are required and
-- stored only as AES-GCM ciphertext with the encryption key version required
-- for rotation, never plaintext or an unused credential reference.

CREATE TABLE vela.policy_hooks (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    agent_id            uuid NULL,
    url                 text NOT NULL,
    enabled             boolean NOT NULL DEFAULT true,
    events              text[] NOT NULL DEFAULT ARRAY['request.input']::text[],
    timeout_ms          integer NOT NULL DEFAULT 3000 CHECK (timeout_ms >= 100 AND timeout_ms <= 30000),
    secret_ciphertext   bytea NOT NULL CHECK (octet_length(secret_ciphertext) > 0),
    secret_key_version  integer NOT NULL DEFAULT 1 CHECK (secret_key_version > 0),
    created_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (cardinality(events) > 0),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents (tenant_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX policy_hooks_tenant_default_uq
    ON vela.policy_hooks (tenant_id) WHERE agent_id IS NULL;
CREATE UNIQUE INDEX policy_hooks_agent_uq
    ON vela.policy_hooks (tenant_id, agent_id) WHERE agent_id IS NOT NULL;
CREATE INDEX policy_hooks_lookup
    ON vela.policy_hooks (tenant_id, agent_id) WHERE enabled;

-- Policy decision waits keep their stored action/decision payload in
-- resolution (cleared on settle); these indexes cover open lookup by request +
-- idempotency key and callback lookup by action id (subject_ref).
CREATE INDEX request_waits_policy_open
    ON vela.request_waits (request_uuid)
    WHERE subject_type = 'policy_decision' AND state = 'open';
CREATE INDEX request_waits_policy_action
    ON vela.request_waits (subject_ref)
    WHERE subject_type = 'policy_decision';
CREATE UNIQUE INDEX request_waits_policy_input_key
    ON vela.request_waits (request_uuid, (resolution->'action'->>'idempotencyKey'))
    WHERE subject_type = 'policy_decision' AND state = 'open';
