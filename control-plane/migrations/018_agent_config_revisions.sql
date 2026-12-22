-- Agent config revisions + subagent alias table (v2 batch 4.7; design:
-- docs/agent-config-revisions.md).
--
-- Revisions are immutable versioned configuration snapshots scoped to one
-- (tenant_id, agent_id). Exactly one revision per Agent may be active at a
-- time; activation archives the previous active revision transactionally.
-- The API canonicalizes configs with RFC 8785 (JCS); canonical_config stores
-- those exact bytes so responses can be re-hashed to digest without jsonb
-- key/number rewriting. The jsonb config column mirrors the same document for
-- validation/querying and is protected against drift by the trigger.
-- Subagent aliases declared by a revision live in a normalized table so the
-- target Agent is validated by a tenant-scoped FK (waits design Q5 / H2).

CREATE TABLE vela.agent_config_revisions (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id           text NOT NULL,
    agent_id            uuid NOT NULL,
    revision_id         text NOT NULL
                        CHECK (revision_id <> 'active'
                               AND char_length(revision_id) BETWEEN 1 AND 128
                               AND revision_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    digest              text NOT NULL
                        CHECK (digest ~ '^sha256:[0-9a-f]{64}$'),
    status              text NOT NULL
                        CHECK (status IN ('draft', 'pending_approval', 'active', 'rejected', 'archived')),
    config              jsonb NOT NULL
                        CHECK (jsonb_typeof(config) = 'object'
                               AND octet_length(config::text) <= 262144),
    canonical_config    bytea NOT NULL
                        CHECK (octet_length(canonical_config) BETWEEN 1 AND 262144),
    created_by          text NOT NULL CHECK (char_length(created_by) BETWEEN 1 AND 200),
    created_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    activated_at        timestamptz NULL,
    rejected_reason     text NULL CHECK (rejected_reason IS NULL OR char_length(rejected_reason) <= 1024),
    rejected_at         timestamptz NULL,
    archived_at         timestamptz NULL,
    materialized_at     timestamptz NULL,
    materialized_skills jsonb NULL
                        CHECK (materialized_skills IS NULL OR jsonb_typeof(materialized_skills) = 'array'),
    UNIQUE (tenant_id, agent_id, revision_id),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES vela.agents (tenant_id, id),
    CHECK (status <> 'active' OR activated_at IS NOT NULL)
);

CREATE UNIQUE INDEX agent_config_revisions_active_uq
    ON vela.agent_config_revisions (tenant_id, agent_id) WHERE status = 'active';
CREATE INDEX agent_config_revisions_agent_created_idx
    ON vela.agent_config_revisions (tenant_id, agent_id, created_at DESC, id DESC);
CREATE INDEX agent_config_revisions_agent_status_idx
    ON vela.agent_config_revisions (tenant_id, agent_id, status);

CREATE TABLE vela.agent_config_aliases (
    tenant_id       text NOT NULL,
    agent_id        uuid NOT NULL,
    revision_id     text NOT NULL,
    alias           text NOT NULL
                    CHECK (char_length(alias) BETWEEN 1 AND 64
                           AND alias ~ '^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$'),
    target_agent_id uuid NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, agent_id, revision_id, alias),
    CHECK (target_agent_id <> agent_id),
    FOREIGN KEY (tenant_id, agent_id, revision_id)
        REFERENCES vela.agent_config_revisions (tenant_id, agent_id, revision_id),
    FOREIGN KEY (tenant_id, target_agent_id) REFERENCES vela.agents (tenant_id, id)
);

CREATE INDEX agent_config_aliases_target_idx
    ON vela.agent_config_aliases (tenant_id, target_agent_id);

CREATE FUNCTION vela.protect_agent_config_alias() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'agent config aliases are immutable';
END;
$$;
CREATE TRIGGER immutable_agent_config_alias BEFORE UPDATE OR DELETE ON vela.agent_config_aliases
    FOR EACH ROW EXECUTE FUNCTION vela.protect_agent_config_alias();

CREATE FUNCTION vela.protect_agent_config_revision() RETURNS trigger LANGUAGE plpgsql AS $$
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
           NEW.canonical_config, NEW.created_by)
       IS DISTINCT FROM ROW(OLD.tenant_id, OLD.agent_id, OLD.revision_id, OLD.digest,
                            OLD.config, OLD.canonical_config, OLD.created_by) THEN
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
CREATE TRIGGER immutable_agent_config_revision BEFORE INSERT OR UPDATE OR DELETE ON vela.agent_config_revisions
    FOR EACH ROW EXECUTE FUNCTION vela.protect_agent_config_revision();
