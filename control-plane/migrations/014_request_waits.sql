-- Request waits + ordered runtime observation state (v2 batch 4.4a, waits design §3).
-- request_waits and agent_requests reference each other; create waits first
-- without the request FKs, then extend agent_requests, then add the composite
-- tenant/agent FKs that depend on the new unique keys.

CREATE TABLE vela.request_waits (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         text NOT NULL,
    agent_id          uuid NOT NULL,
    subject_type      text NOT NULL CHECK (subject_type IN ('submission_input','config_revision','policy_decision')),
    request_uuid      uuid NULL,
    subject_ref       text NULL,
    submission_id     bigint NULL,
    pending_id        text NULL,
    kind              text NOT NULL,
    name              text NULL,
    call_id           text NULL,
    display           jsonb NULL,
    route             jsonb NULL,
    state             text NOT NULL CHECK (state IN ('open','resolved','delivering','accepted','void')),
    deadline_at       timestamptz NOT NULL,
    resolution_kind   text NULL,
    resolution_source text NULL CHECK (resolution_source IN ('user','subagent','event','timer','timeout','policy','cancel','runtime')),
    resolution        jsonb NULL,
    resolution_key    text NULL,
    resolution_hash   text NULL,
    resolved_by       text NULL,
    child_request_id  uuid NULL,
    delivery_attempts integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NULL,
    claim_gen         bigint NOT NULL DEFAULT 0,
    lease_owner       text NULL,
    lease_expires_at  timestamptz NULL,
    last_error        text NULL,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    resolved_at       timestamptz NULL,
    accepted_at       timestamptz NULL,
    cleared_at        timestamptz NULL,
    CHECK (subject_type <> 'submission_input'
           OR (request_uuid IS NOT NULL AND pending_id IS NOT NULL AND submission_id IS NOT NULL)),
    CHECK (subject_type <> 'policy_decision' OR request_uuid IS NOT NULL OR subject_ref IS NOT NULL),
    CHECK (state = 'open' OR state = 'void' OR resolution_kind IS NOT NULL),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents (tenant_id, id)
);

CREATE UNIQUE INDEX request_waits_pending_uq ON vela.request_waits (request_uuid, pending_id)
    WHERE subject_type = 'submission_input';
CREATE INDEX request_waits_open_deadline ON vela.request_waits (deadline_at) WHERE state = 'open';
CREATE INDEX request_waits_delivery ON vela.request_waits (next_attempt_at)
    WHERE state IN ('resolved','delivering');
CREATE UNIQUE INDEX request_waits_receipt_uq ON vela.request_waits (request_uuid, resolution_key)
    WHERE resolution_key IS NOT NULL;
CREATE INDEX request_waits_event_key ON vela.request_waits (tenant_id, (route->>'key'))
    WHERE state = 'open' AND kind = 'event';
CREATE INDEX request_waits_request ON vela.request_waits (request_uuid, state);
CREATE UNIQUE INDEX request_waits_child_uq ON vela.request_waits (child_request_id)
    WHERE child_request_id IS NOT NULL;

-- Unique keys exist only to support tenant-scoped composite FKs.
ALTER TABLE vela.agent_requests
    ADD CONSTRAINT requests_tenant_id_key UNIQUE (tenant_id, id),
    ADD CONSTRAINT requests_tenant_agent_id_key UNIQUE (tenant_id, agent_id, id);

ALTER TABLE vela.agent_requests
    ADD COLUMN origin            text NOT NULL DEFAULT 'tenant' CHECK (origin IN ('tenant','subagent')),
    ADD COLUMN parent_request_id uuid NULL,
    ADD COLUMN root_request_id   uuid NULL,
    ADD COLUMN parent_wait_id    uuid NULL REFERENCES vela.request_waits(id),
    ADD COLUMN call_depth        integer NOT NULL DEFAULT 0 CHECK (call_depth >= 0),
    ADD COLUMN call_path         uuid[] NOT NULL DEFAULT '{}'::uuid[],
    ADD COLUMN runtime_state     text NULL,
    ADD COLUMN runtime_observed_at timestamptz NULL,
    ADD COLUMN observed_seq      bigint NULL,
    ADD COLUMN cancel_requested_at timestamptz NULL,
    ADD COLUMN cancel_reason     text NULL,
    ADD CONSTRAINT requests_parent_fk FOREIGN KEY (tenant_id, parent_request_id)
        REFERENCES vela.agent_requests (tenant_id, id),
    ADD CONSTRAINT requests_root_fk FOREIGN KEY (tenant_id, root_request_id)
        REFERENCES vela.agent_requests (tenant_id, id),
    ADD CONSTRAINT requests_subagent_shape CHECK (
        (origin = 'tenant'   AND parent_request_id IS NULL AND parent_wait_id IS NULL AND call_depth = 0) OR
        (origin = 'subagent' AND parent_request_id IS NOT NULL AND parent_wait_id IS NOT NULL
                             AND root_request_id IS NOT NULL AND call_depth > 0));

CREATE UNIQUE INDEX agent_requests_parent_wait_uq ON vela.agent_requests (parent_wait_id)
    WHERE parent_wait_id IS NOT NULL;
CREATE INDEX agent_requests_parent ON vela.agent_requests (parent_request_id)
    WHERE parent_request_id IS NOT NULL;
CREATE INDEX agent_requests_cancel ON vela.agent_requests (cancel_requested_at)
    WHERE cancel_requested_at IS NOT NULL AND status IN ('queued','admitted');

ALTER TABLE vela.request_waits
    ADD CONSTRAINT request_waits_request_fk
        FOREIGN KEY (tenant_id, agent_id, request_uuid)
        REFERENCES vela.agent_requests (tenant_id, agent_id, id) ON DELETE CASCADE,
    ADD CONSTRAINT request_waits_child_request_fk
        FOREIGN KEY (tenant_id, child_request_id)
        REFERENCES vela.agent_requests (tenant_id, id);

-- Preserve every 003 immutability check and extend it to the call-tree columns.
CREATE OR REPLACE FUNCTION vela.protect_request_route() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.tenant_id, NEW.agent_id, NEW.binding_id, NEW.harness_id, NEW.request_id, NEW.prompt, NEW.prompt_hash)
       IS DISTINCT FROM ROW(OLD.tenant_id, OLD.agent_id, OLD.binding_id, OLD.harness_id, OLD.request_id, OLD.prompt, OLD.prompt_hash) THEN
        RAISE EXCEPTION 'request identity, payload and route are immutable';
    END IF;
    IF ROW(NEW.origin, NEW.parent_request_id, NEW.root_request_id, NEW.parent_wait_id, NEW.call_depth, NEW.call_path)
       IS DISTINCT FROM ROW(OLD.origin, OLD.parent_request_id, OLD.root_request_id, OLD.parent_wait_id, OLD.call_depth, OLD.call_path) THEN
        RAISE EXCEPTION 'request call tree is immutable';
    END IF;
    IF OLD.cancel_requested_at IS NOT NULL AND NEW.cancel_requested_at IS DISTINCT FROM OLD.cancel_requested_at THEN
        RAISE EXCEPTION 'request cancel intent is immutable';
    END IF;
    RETURN NEW;
END;
$$;

-- Observation cache writes (runtime_state / runtime_observed_at / observed_seq)
-- are internal: do not wake SSE consumers unless another request column
-- (including updated_at for tenant-visible wait changes) changed.
CREATE OR REPLACE FUNCTION vela.notify_agent_request() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND (to_jsonb(NEW) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq')
           IS NOT DISTINCT FROM (to_jsonb(OLD) - 'runtime_state' - 'runtime_observed_at' - 'observed_seq') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_notify('vela_requests', NEW.id::text);
    RETURN NEW;
END;
$$;
