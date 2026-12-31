CREATE TABLE vela.audit_events (
    id uuid PRIMARY KEY,
    tenant_id text,
    event text NOT NULL,
    result text NOT NULL,
    actor text NOT NULL,
    attrs jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    prev_hash bytea NOT NULL CHECK (octet_length(prev_hash) = 32),
    hash bytea NOT NULL CHECK (octet_length(hash) = 32),
    UNIQUE NULLS NOT DISTINCT (tenant_id, created_at)
);
CREATE TABLE vela.audit_chain_heads (
    tenant_id text UNIQUE NULLS NOT DISTINCT,
    created_at timestamptz,
    hash bytea NOT NULL DEFAULT decode(repeat('00', 32), 'hex')
);
CREATE TABLE vela.audit_outbox (
    source_id text PRIMARY KEY CHECK (source_id <> ''),
    id uuid NOT NULL,
    tenant_id text,
    event text NOT NULL,
    result text NOT NULL,
    actor text NOT NULL,
    attrs jsonb NOT NULL CHECK (jsonb_typeof(attrs) = 'object'),
    enqueued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    consumed_at timestamptz
);
CREATE INDEX audit_outbox_pending_idx ON vela.audit_outbox (enqueued_at, source_id)
    WHERE consumed_at IS NULL;

CREATE FUNCTION vela.reject_audit_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit events are append-only' USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER audit_events_no_change BEFORE UPDATE OR DELETE ON vela.audit_events
    FOR EACH ROW EXECUTE FUNCTION vela.reject_audit_mutation();
CREATE TRIGGER audit_events_no_truncate BEFORE TRUNCATE ON vela.audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION vela.reject_audit_mutation();

-- One claim per transaction keeps consumers from holding locks across chains.
CREATE FUNCTION vela.claim_audit_event()
RETURNS TABLE (source_id text, id uuid, tenant_id text, event text, result text,
               actor text, attrs jsonb, previous_at timestamptz, previous_hash bytea, now_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE pending vela.audit_outbox%ROWTYPE;
    head vela.audit_chain_heads%ROWTYPE;
BEGIN
    SELECT o.* INTO pending FROM vela.audit_outbox o WHERE o.consumed_at IS NULL
        ORDER BY o.enqueued_at, o.source_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    INSERT INTO vela.audit_chain_heads (tenant_id) VALUES (pending.tenant_id)
        ON CONFLICT ON CONSTRAINT audit_chain_heads_tenant_id_key DO NOTHING;
    SELECT h.* INTO STRICT head FROM vela.audit_chain_heads h
        WHERE h.tenant_id = pending.tenant_id OR (h.tenant_id IS NULL AND pending.tenant_id IS NULL) FOR UPDATE;
    RETURN QUERY SELECT pending.source_id, pending.id, pending.tenant_id, pending.event,
        pending.result, pending.actor, pending.attrs, head.created_at, head.hash, clock_timestamp();
END;
$$;

CREATE FUNCTION vela.finish_audit_event(p_source text, p_time timestamptz, p_prev bytea, p_row bytea)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE pending vela.audit_outbox%ROWTYPE;
    digest bytea := sha256(p_prev || p_row);
BEGIN
    SELECT * INTO STRICT pending FROM vela.audit_outbox
        WHERE source_id = p_source AND consumed_at IS NULL FOR UPDATE;
    IF convert_from(p_row, 'UTF8')::jsonb IS DISTINCT FROM jsonb_build_object(
        'id', pending.id, 'tenant_id', pending.tenant_id, 'event', pending.event, 'result', pending.result,
        'actor', pending.actor, 'attrs', pending.attrs,
        'created_at', to_char(p_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')) THEN
        RAISE EXCEPTION 'audit row differs from pending event';
    END IF;
    UPDATE vela.audit_chain_heads SET created_at = p_time, hash = digest
        WHERE (tenant_id = pending.tenant_id OR (tenant_id IS NULL AND pending.tenant_id IS NULL))
          AND hash = p_prev AND (created_at IS NULL OR created_at < p_time)
          AND p_time <= GREATEST(clock_timestamp(), created_at + interval '1 microsecond');
    IF NOT FOUND THEN RAISE EXCEPTION 'audit chain head changed or timestamp is invalid'; END IF;
    INSERT INTO vela.audit_events VALUES (pending.id, pending.tenant_id, pending.event,
        pending.result, pending.actor, pending.attrs, p_time, p_prev, digest);
    UPDATE vela.audit_outbox SET consumed_at = clock_timestamp() WHERE source_id = p_source;
END;
$$;
REVOKE ALL ON vela.audit_events, vela.audit_chain_heads, vela.audit_outbox FROM PUBLIC;
REVOKE ALL ON FUNCTION vela.claim_audit_event(), vela.finish_audit_event(text, timestamptz, bytea, bytea) FROM PUBLIC;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'vela_control_runtime') THEN
        REVOKE ALL ON vela.audit_events, vela.audit_chain_heads, vela.audit_outbox FROM vela_control_runtime;
        GRANT SELECT (source_id, enqueued_at, consumed_at),
            INSERT (source_id, id, tenant_id, event, result, actor, attrs)
            ON vela.audit_outbox TO vela_control_runtime;
        GRANT EXECUTE ON FUNCTION vela.claim_audit_event(), vela.finish_audit_event(text, timestamptz, bytea, bytea)
            TO vela_control_runtime;
    END IF;
END;
$$;
