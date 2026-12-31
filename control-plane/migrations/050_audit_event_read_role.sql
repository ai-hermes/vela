DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'vela_control_runtime') THEN
        RETURN;
    END IF;

    ALTER TABLE vela.audit_events ENABLE ROW LEVEL SECURITY;
    -- Preserve existing grants for the owner and other roles. This policy
    -- does not itself grant table or column privileges.
    CREATE POLICY audit_events_existing_acl ON vela.audit_events USING (true);
    CREATE POLICY audit_events_runtime_read_scope ON vela.audit_events AS RESTRICTIVE
        FOR SELECT TO vela_control_runtime
        USING (tenant_id = NULLIF(current_setting('vela.audit_tenant_id', true), ''));

    GRANT SELECT (id, tenant_id, event, result, actor, attrs, created_at)
        ON vela.audit_events TO vela_control_runtime;
END;
$$;
