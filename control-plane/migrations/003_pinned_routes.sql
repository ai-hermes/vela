-- The migrator backfills explicit bootstrap mappings before this migration.
-- Unmapped historical requests must fail rather than acquiring guessed routes.
ALTER TABLE vela.agent_requests ALTER COLUMN agent_id SET NOT NULL;
ALTER TABLE vela.agent_requests ALTER COLUMN binding_id SET NOT NULL;
ALTER TABLE vela.agent_requests ADD CONSTRAINT requests_binding_fk
    FOREIGN KEY (tenant_id, agent_id, binding_id, harness_id)
    REFERENCES vela.actor_bindings(tenant_id, agent_id, id, harness_id);
ALTER TABLE vela.agent_requests ADD CONSTRAINT requests_agent_key
    UNIQUE (tenant_id, agent_id, request_id);

CREATE FUNCTION vela.protect_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'actor bindings are immutable';
END;
$$;
CREATE TRIGGER immutable_binding BEFORE UPDATE OR DELETE ON vela.actor_bindings
    FOR EACH ROW EXECUTE FUNCTION vela.protect_binding();

CREATE FUNCTION vela.protect_request_route() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.tenant_id, NEW.agent_id, NEW.binding_id, NEW.harness_id, NEW.request_id, NEW.prompt, NEW.prompt_hash)
       IS DISTINCT FROM ROW(OLD.tenant_id, OLD.agent_id, OLD.binding_id, OLD.harness_id, OLD.request_id, OLD.prompt, OLD.prompt_hash) THEN
        RAISE EXCEPTION 'request identity, payload and route are immutable';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER immutable_request_route BEFORE UPDATE ON vela.agent_requests
    FOR EACH ROW EXECUTE FUNCTION vela.protect_request_route();

CREATE INDEX requests_reconcile_cursor_idx ON vela.agent_requests(id) WHERE status = 'admitted';
