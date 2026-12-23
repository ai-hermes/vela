-- Subagent call-tree budget propagation and call_agent artifacts transport
-- (waits design §5.2 implementation note, v2 §4.5 / §7.2).
--
-- budget_tokens is the remaining token budget inherited from the parent at
-- child creation (root requests start at CONTROL_SUBAGENT_MAX_TOKENS).
-- budget_deadline_at is the absolute wall-clock deadline inherited from the
-- parent (root requests start at created_at + CONTROL_SUBAGENT_MAX_DURATION).
-- artifacts stores the normalized §7.2 references from call_agent arguments;
-- the same references are appended to the child prompt for the child runtime.

ALTER TABLE vela.agent_requests
    ADD COLUMN budget_tokens bigint NULL CHECK (budget_tokens IS NULL OR budget_tokens >= 0),
    ADD COLUMN budget_deadline_at timestamptz NULL,
    ADD COLUMN artifacts jsonb NULL;

-- Budget bookkeeping is internal: do not wake SSE consumers when a child
-- settlement decrements a parent's remaining token budget.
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
