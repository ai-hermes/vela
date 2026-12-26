-- Tenant quotas (docs/tenant-quotas.md §3).
--
-- tenant_quotas stores per-tenant overrides. A NULL column means "use the
-- global default from CONTROL_TENANT_QUOTA_*". tenant_token_usage is the
-- UTC-day token ledger written by reconciler observation; quota_charged_tokens
-- is the per-request high-water mark that keeps observation deltas from
-- double-counting. The two agent_requests indexes back the admission-time
-- concurrent/rpm counts and the read-only usage snapshot.

CREATE TABLE vela.tenant_quotas (
    tenant_id      text PRIMARY KEY REFERENCES vela.tenants (id) ON DELETE CASCADE,
    max_concurrent integer NULL CHECK (max_concurrent IS NULL OR max_concurrent >= 0),
    rpm            integer NULL CHECK (rpm IS NULL OR rpm >= 0),
    daily_tokens   bigint  NULL CHECK (daily_tokens IS NULL OR daily_tokens >= 0),
    updated_by     text NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE vela.tenant_token_usage (
    tenant_id   text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    day         date NOT NULL,
    used_tokens bigint NOT NULL DEFAULT 0 CHECK (used_tokens >= 0),
    PRIMARY KEY (tenant_id, day)
);

ALTER TABLE vela.agent_requests
    ADD COLUMN quota_charged_tokens bigint NOT NULL DEFAULT 0;

CREATE INDEX agent_requests_tenant_created_idx
    ON vela.agent_requests (tenant_id, created_at);

CREATE INDEX agent_requests_tenant_active_idx
    ON vela.agent_requests (tenant_id)
    WHERE status IN ('queued', 'admitted');
