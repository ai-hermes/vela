CREATE TABLE vela.config_bundles (
    tenant_id text NOT NULL REFERENCES vela.tenants (id),
    config_digest text NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version > 0),
    content_key text NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'building', 'ready', 'failed', 'stale')),
    layer_diff_id text NOT NULL,
    layer_blob_digest text,
    registry_repository text,
    manifest_digest text,
    composite_manifest_digest text,
    size_bytes bigint CHECK (size_bytes > 0),
    lease_owner text,
    lease_expires_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    retry_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, content_key),
    CONSTRAINT config_bundles_tenant_config_key UNIQUE (tenant_id, config_digest, schema_version)
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT ON vela.config_bundles TO vela_control_runtime;
        REVOKE INSERT ON vela.config_bundles FROM vela_control_runtime;
        GRANT INSERT (tenant_id, config_digest, schema_version, content_key, layer_diff_id),
            UPDATE (status, layer_blob_digest, registry_repository, manifest_digest, size_bytes,
                lease_owner, lease_expires_at, attempts, retry_at, last_error, updated_at)
            ON vela.config_bundles TO vela_control_runtime;
    END IF;
END;
$$;
