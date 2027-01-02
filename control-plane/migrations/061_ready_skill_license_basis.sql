-- Ready layer license basis for the #249 B3 migration to the B.2 skill
-- redistribution policy. basis_source distinguishes historical approvals
-- imported from the rollout inventory from current policy decisions recorded by
-- a successful authorized publish or activation.
CREATE TABLE vela.ready_skill_license_basis (
    tenant_id       text NOT NULL REFERENCES vela.tenants (id),
    agent_id        uuid NOT NULL,
    revision_id     text NOT NULL,
    config_digest   text NOT NULL,
    content_key     text NOT NULL,
    manifest_digest text NOT NULL,
    basis_source    text NOT NULL CHECK (basis_source IN ('historical_approval', 'policy_decision')),
    recorded_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, agent_id, revision_id, config_digest, content_key),
    FOREIGN KEY (tenant_id, agent_id, revision_id)
        REFERENCES vela.agent_config_revisions (tenant_id, agent_id, revision_id)
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON vela.ready_skill_license_basis TO vela_control_runtime;
    END IF;
END $$;
