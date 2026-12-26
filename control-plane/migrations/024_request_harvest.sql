-- Request harvest (request-harvest.md §2): a terminal runtime observation is
-- staged on the request, a leased worker runs the harvest steps, and only then
-- is the request settled. This keeps request.completed/request.failed
-- callbacks after harvest (Q24-3).
--
-- TEMPORARY NUMBER: this file is 024 on the D2a branch because the migrator
-- requires contiguous filenames. Renumber it (next free is 025 if D1a lands
-- first) when rebasing.
ALTER TABLE vela.agent_requests
    ADD COLUMN pending_settlement   jsonb NULL,
    ADD COLUMN harvest_state        text NULL
        CHECK (harvest_state IN ('pending','done')),
    ADD COLUMN harvest_deadline_at  timestamptz NULL,
    ADD COLUMN harvest_lease_owner  text NULL,
    ADD COLUMN harvest_lease_expires_at timestamptz NULL,
    ADD COLUMN harvest_claim_token  uuid NULL,
    ADD COLUMN harvest              jsonb NULL;

-- Only pending rows need scanning; settled requests keep their harvest result
-- but never re-enter the worker.
CREATE INDEX agent_requests_harvest_pending
    ON vela.agent_requests (harvest_deadline_at, id)
    WHERE harvest_state = 'pending';

-- Harvest bookkeeping (staging, deadline and lease columns) is internal and
-- must not wake SSE consumers. The final `harvest` object is written together
-- with settlement and notifies as usual.
CREATE OR REPLACE FUNCTION vela.notify_agent_request() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND (to_jsonb(NEW) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq'
            - 'budget_tokens' - 'budget_deadline_at' - 'artifacts'
            - 'pending_settlement' - 'harvest_state' - 'harvest_deadline_at'
            - 'harvest_lease_owner' - 'harvest_lease_expires_at' - 'harvest_claim_token')
           IS NOT DISTINCT FROM
           (to_jsonb(OLD) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq'
            - 'budget_tokens' - 'budget_deadline_at' - 'artifacts'
            - 'pending_settlement' - 'harvest_state' - 'harvest_deadline_at'
            - 'harvest_lease_owner' - 'harvest_lease_expires_at' - 'harvest_claim_token') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_notify('vela_requests', NEW.id::text);
    RETURN NEW;
END;
$$;
