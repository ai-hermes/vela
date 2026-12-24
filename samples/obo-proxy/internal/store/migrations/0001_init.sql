-- obo-proxy reference sample: sample-owned schema.
-- Applied automatically at startup when OBO_DATABASE_URL is set (see
-- OBO_AUTO_MIGRATE), or manually with psql. The schema is isolated under
-- "obo" so it never collides with control-plane tables.

CREATE SCHEMA IF NOT EXISTS obo;

CREATE TABLE IF NOT EXISTS obo.providers (
    id                 TEXT PRIMARY KEY,
    tenant             TEXT NOT NULL,
    token_endpoint     TEXT NOT NULL,
    client_id          TEXT NOT NULL,
    secret_ciphertext  BYTEA NOT NULL,
    secret_key_version INTEGER NOT NULL,
    scopes             TEXT[] NOT NULL DEFAULT '{}',
    agents             TEXT[] NOT NULL DEFAULT '{}',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS obo_providers_tenant_idx ON obo.providers (tenant);

CREATE TABLE IF NOT EXISTS obo.audit_events (
    id       BIGSERIAL PRIMARY KEY,
    tenant   TEXT NOT NULL,
    provider TEXT NOT NULL,
    agent    TEXT NOT NULL DEFAULT '',
    result   TEXT NOT NULL,
    at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS obo_audit_tenant_at_idx ON obo.audit_events (tenant, at DESC);