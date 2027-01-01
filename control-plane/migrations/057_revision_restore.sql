ALTER TABLE vela.agent_config_revisions
    ADD COLUMN restored_from_revision_id text,
    ADD COLUMN restore_idempotency_key uuid,
    ADD FOREIGN KEY (tenant_id, agent_id, restored_from_revision_id)
        REFERENCES vela.agent_config_revisions (tenant_id, agent_id, revision_id),
    ADD CHECK ((restored_from_revision_id IS NULL) = (restore_idempotency_key IS NULL)
               AND restored_from_revision_id IS DISTINCT FROM revision_id);

CREATE UNIQUE INDEX agent_config_restore_key
    ON vela.agent_config_revisions (tenant_id, agent_id, restore_idempotency_key)
    WHERE restore_idempotency_key IS NOT NULL;

CREATE OR REPLACE FUNCTION vela.protect_agent_config_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'agent config revisions are immutable and cannot be deleted';
    END IF;
    IF TG_OP = 'INSERT' THEN
        IF NEW.config IS DISTINCT FROM convert_from(NEW.canonical_config, 'UTF8')::jsonb THEN
            RAISE EXCEPTION 'agent config revision canonical bytes do not match config';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.tenant_id, NEW.agent_id, NEW.revision_id, NEW.digest, NEW.config,
           NEW.canonical_config, NEW.created_by, NEW.restored_from_revision_id, NEW.restore_idempotency_key)
       IS DISTINCT FROM ROW(OLD.tenant_id, OLD.agent_id, OLD.revision_id, OLD.digest,
                            OLD.config, OLD.canonical_config, OLD.created_by,
                            OLD.restored_from_revision_id, OLD.restore_idempotency_key) THEN
        RAISE EXCEPTION 'agent config revision content is immutable';
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        IF NOT (
            (OLD.status = 'draft' AND NEW.status IN ('pending_approval', 'active', 'rejected', 'archived'))
            OR (OLD.status = 'pending_approval' AND NEW.status IN ('active', 'rejected', 'archived'))
            OR (OLD.status = 'active' AND NEW.status = 'archived')
            OR (OLD.status = 'rejected' AND NEW.status = 'archived')
        ) THEN
            RAISE EXCEPTION 'invalid agent config revision status transition from % to %', OLD.status, NEW.status;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;
