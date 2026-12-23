-- Subagent call-tree budget ledger and call_agent artifacts storage
-- (waits design §5.2 implementation note, v2 §4.5 / §7.2).
--
-- Root requests carry the call-tree token limit in budget_tokens and the
-- absolute wall-clock deadline in budget_deadline_at (both derived from the DB
-- clock at creation). Children carry their reserved token allocation in
-- budget_tokens and inherit the tree deadline in budget_deadline_at. The
-- authoritative shared call-tree ledger lives in vela.subagent_call_trees.
-- artifacts stores normalized §7.2 references from call_agent arguments; they
-- are exposed as request metadata and are not injected into the child prompt.

ALTER TABLE vela.agent_requests
    ADD COLUMN budget_tokens bigint NULL,
    ADD COLUMN budget_deadline_at timestamptz NULL,
    ADD COLUMN artifacts jsonb NULL;

-- Constraints are added NOT VALID and validated separately so adding them to
-- a large existing table does not hold an ACCESS EXCLUSIVE lock while scanning.
ALTER TABLE vela.agent_requests
    ADD CONSTRAINT requests_budget_tokens_nonnegative
        CHECK (budget_tokens IS NULL OR budget_tokens >= 0) NOT VALID;
ALTER TABLE vela.agent_requests
    VALIDATE CONSTRAINT requests_budget_tokens_nonnegative;

CREATE TABLE vela.subagent_call_trees (
    root_request_id uuid PRIMARY KEY,
    tenant_id       text NOT NULL,
    limit_tokens    bigint NOT NULL CHECK (limit_tokens >= 0),
    used_tokens     bigint NOT NULL DEFAULT 0 CHECK (used_tokens >= 0),
    reserved_tokens bigint NOT NULL DEFAULT 0 CHECK (reserved_tokens >= 0),
    -- reserved_tokens includes the root's fair-share reservation
    -- (root_reserved_tokens) plus active child reservations. Root usage is
    -- tracked separately so live-observed GET usage can be charged as a delta
    -- and final root settlement never double-charges.
    root_reserved_tokens bigint NOT NULL DEFAULT 0 CHECK (root_reserved_tokens >= 0),
    root_charged_tokens  bigint NOT NULL DEFAULT 0 CHECK (root_charged_tokens >= 0),
    deadline_at     timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (tenant_id, root_request_id)
        REFERENCES vela.agent_requests (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX agent_requests_subagent_deadline
    ON vela.agent_requests (budget_deadline_at)
    WHERE origin = 'subagent'
      AND status IN ('queued', 'admitted')
      AND cancel_requested_at IS NULL;

-- Budget bookkeeping is internal: do not wake SSE consumers when child
-- settlement changes the shared ledger or budget metadata columns.
CREATE OR REPLACE FUNCTION vela.notify_agent_request() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND (to_jsonb(NEW) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq'
            - 'budget_tokens' - 'budget_deadline_at' - 'artifacts')
           IS NOT DISTINCT FROM
           (to_jsonb(OLD) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq'
            - 'budget_tokens' - 'budget_deadline_at' - 'artifacts') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_notify('vela_requests', NEW.id::text);
    RETURN NEW;
END;
$$;
