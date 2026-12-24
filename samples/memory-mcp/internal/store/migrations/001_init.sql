-- Sample-owned schema. This is intentionally separate from Vela's control-plane
-- migrations and lives in the memory_mcp schema.
CREATE SCHEMA IF NOT EXISTS memory_mcp;

CREATE TABLE IF NOT EXISTS memory_mcp.memory_entries (
    id text PRIMARY KEY,
    tenant text NOT NULL CHECK (char_length(tenant) > 0),
    agent text NOT NULL CHECK (char_length(agent) > 0),
    aggregate text NOT NULL CHECK (char_length(aggregate) > 0),
    collection text NOT NULL CHECK (char_length(collection) > 0),
    content text NOT NULL,
    tags jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    deleted_at timestamptz,
    idempotency_key text,
    content_hash text,
    bytes bigint NOT NULL CHECK (bytes >= 0)
);

CREATE UNIQUE INDEX IF NOT EXISTS memory_entries_idem_idx
    ON memory_mcp.memory_entries (tenant, agent, aggregate, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS memory_entries_scope_collection_created_idx
    ON memory_mcp.memory_entries (tenant, agent, aggregate, collection, created_at DESC, id DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS memory_entries_expires_idx
    ON memory_mcp.memory_entries (expires_at);

CREATE INDEX IF NOT EXISTS memory_entries_tenant_idx
    ON memory_mcp.memory_entries (tenant);

-- Defense in depth: every scoped transaction sets memory.tenant/agent/aggregate
-- locally; admin operations set memory.admin='on'. FORCE makes the policy apply
-- even to the table owner used by this service, so a missing scope predicate
-- fails closed instead of silently reading other scopes.
ALTER TABLE memory_mcp.memory_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_mcp.memory_entries FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS memory_scope_isolation ON memory_mcp.memory_entries;
CREATE POLICY memory_scope_isolation ON memory_mcp.memory_entries
    USING (
        current_setting('memory.admin', true) = 'on'
        OR (
            tenant = current_setting('memory.tenant', true)
            AND agent = current_setting('memory.agent', true)
            AND aggregate = current_setting('memory.aggregate', true)
        )
    )
    WITH CHECK (
        current_setting('memory.admin', true) = 'on'
        OR (
            tenant = current_setting('memory.tenant', true)
            AND agent = current_setting('memory.agent', true)
            AND aggregate = current_setting('memory.aggregate', true)
        )
    );
