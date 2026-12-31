DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        RAISE WARNING 'vela_control_runtime is absent; runtime grants were skipped. Provision the role, apply 041_control_runtime_privileges.sql, and check grants on objects created since 041';
        RETURN;
    END IF;

    GRANT USAGE ON SCHEMA vela TO vela_control_runtime;
    GRANT SELECT ON vela.schema_migrations, vela.global_kill_switch TO vela_control_runtime;
    GRANT SELECT, INSERT ON
        vela.actor_bindings,
        vela.agent_config_aliases,
        vela.agent_config_revisions,
        vela.agent_requests,
        vela.agents,
        vela.aggregate_bindings,
        vela.artifacts,
        vela.callback_deliveries,
        vela.callback_endpoints,
        vela.console_sessions,
        vela.emergency_orphan_actors,
        vela.outbox,
        vela.policy_hooks,
        vela.request_input_receipts,
        vela.request_produced_artifacts,
        vela.request_run_budgets,
        vela.request_tool_calls,
        vela.request_tool_snapshots,
        vela.request_waits,
        vela.subagent_call_trees,
        vela.tenant_api_keys,
        vela.tenant_quotas,
        vela.tenant_token_usage,
        vela.tenants
        TO vela_control_runtime;
    GRANT UPDATE ON
        vela.agent_config_revisions,
        vela.agent_requests,
        vela.agents,
        vela.aggregate_bindings,
        vela.artifacts,
        vela.callback_deliveries,
        vela.callback_endpoints,
        vela.console_sessions,
        vela.emergency_orphan_actors,
        vela.global_kill_switch,
        vela.outbox,
        vela.policy_hooks,
        vela.request_input_receipts,
        vela.request_produced_artifacts,
        vela.request_waits,
        vela.subagent_call_trees,
        vela.tenant_api_keys,
        vela.tenant_quotas,
        vela.tenant_token_usage,
        vela.tenants
        TO vela_control_runtime;
    GRANT DELETE ON
        vela.callback_deliveries,
        vela.callback_endpoints,
        vela.console_sessions,
        vela.emergency_orphan_actors,
        vela.policy_hooks,
        vela.request_tool_snapshots,
        vela.tenant_token_usage
        TO vela_control_runtime;
    GRANT USAGE ON SEQUENCE vela.outbox_id_seq, vela.request_tool_snapshots_generation_seq TO vela_control_runtime;
    GRANT SELECT, INSERT ON vela.pricing_versions, vela.pricing_publications TO vela_control_runtime;
    GRANT SELECT, UPDATE ON vela.pricing_current TO vela_control_runtime;
    GRANT USAGE ON SEQUENCE vela.pricing_version_seq TO vela_control_runtime;
    GRANT SELECT, INSERT ON vela.request_pricing_pins TO vela_control_runtime;

    ALTER DEFAULT PRIVILEGES IN SCHEMA vela
        GRANT SELECT, INSERT ON TABLES TO vela_control_runtime;
    ALTER DEFAULT PRIVILEGES IN SCHEMA vela
        GRANT USAGE ON SEQUENCES TO vela_control_runtime;

    -- 038 skipped these grants if the runtime group had not been created yet.
    REVOKE ALL ON vela.audit_events, vela.audit_chain_heads, vela.audit_outbox FROM PUBLIC, vela_control_runtime;
    REVOKE ALL ON FUNCTION vela.claim_audit_event(), vela.finish_audit_event(text, timestamptz, bytea, bytea) FROM PUBLIC;
    GRANT SELECT (source_id, enqueued_at, consumed_at),
        INSERT (source_id, id, tenant_id, event, result, actor, attrs)
        ON vela.audit_outbox TO vela_control_runtime;
    GRANT EXECUTE ON FUNCTION vela.claim_audit_event(), vela.finish_audit_event(text, timestamptz, bytea, bytea)
        TO vela_control_runtime;
END;
$$;
