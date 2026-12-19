-- Server-side console sessions (schema v10). Non-destructive: adds a new
-- table only; existing bearer API clients are unaffected.
CREATE TABLE vela.console_sessions (
    id uuid PRIMARY KEY,
    token_hash text NOT NULL UNIQUE,
    csrf_token text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('tenant', 'admin')),
    tenant_id text,
    api_key_id uuid REFERENCES vela.tenant_api_keys(id),
    credential_hash text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz,
    CHECK ((kind = 'tenant' AND tenant_id IS NOT NULL AND api_key_id IS NOT NULL AND credential_hash IS NULL)
        OR (kind = 'admin' AND tenant_id IS NULL AND api_key_id IS NULL AND credential_hash IS NOT NULL))
);

CREATE INDEX console_sessions_expires_idx ON vela.console_sessions (expires_at);
CREATE INDEX console_sessions_api_key_idx ON vela.console_sessions (api_key_id)
    WHERE api_key_id IS NOT NULL;
