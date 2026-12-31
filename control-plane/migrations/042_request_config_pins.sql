-- Revision IDs and digests are immutable. Referencing one revision row keeps
-- the pair together and leaves requests without a revision unpinned.
CREATE TABLE vela.request_config_pins (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    config_revision_id uuid NOT NULL REFERENCES vela.agent_config_revisions (id)
);
