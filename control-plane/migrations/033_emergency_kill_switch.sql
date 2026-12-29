ALTER TABLE vela.tenants
    ADD COLUMN suspended_at timestamptz,
    ADD COLUMN suspended_reason text,
    ADD COLUMN suspended_by text,
    ADD COLUMN kill_cutoff timestamptz;

CREATE TABLE vela.global_kill_switch (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    suspended_at timestamptz,
    suspended_reason text,
    suspended_by text,
    kill_cutoff timestamptz
);
INSERT INTO vela.global_kill_switch DEFAULT VALUES;

CREATE INDEX emergency_cancel_candidates_idx ON vela.agent_requests (created_at, id)
    WHERE status IN ('queued', 'admitted') AND cancel_requested_at IS NULL;

ALTER TABLE vela.agent_requests
    ADD COLUMN dedicated_dispatch_started boolean NOT NULL DEFAULT false;

CREATE INDEX emergency_stop_requests_idx ON vela.agent_requests (binding_id)
    WHERE (actor_submission_id IS NOT NULL AND (
        (status = 'admitted' AND harvest_state IS DISTINCT FROM 'pending')
        OR (status = 'failed' AND last_error = 'cancel_unconfirmed')
    )) OR (dedicated_dispatch_started AND actor_submission_id IS NULL AND status IN ('queued', 'failed'));

CREATE INDEX emergency_stop_bindings_idx ON vela.aggregate_bindings (active_binding_id)
    WHERE state IN ('active', 'suspended');
