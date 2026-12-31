CREATE TABLE vela.request_run_budgets (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    config_revision_id uuid NOT NULL REFERENCES vela.agent_config_revisions (id),
    override_digest text NOT NULL,
    budget jsonb NOT NULL
);
