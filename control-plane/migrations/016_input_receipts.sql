-- Unified tenant input receipts (waits design §5.1, v2 §4.3 / §6).
--
-- One durable receipt row per (request_uuid, idempotency_key) is the single
-- idempotency authority for all tenant inputs: targeted wait decisions and
-- no-target messages. Receipts are written before the first delivery attempt
-- and retain their outcome (accepted or rejected status/message) forever,
-- independent of wait state or request settlement, so a later key can never
-- overwrite an earlier key's replay result.
--
-- Targeted waits additionally keep resolution_key/resolution_hash for
-- wait-level audit and the wait delivery queue; no-target messages use this
-- table as their durable delivery queue (wait_id IS NULL, claim_gen fencing).

ALTER TABLE vela.request_waits
    ADD COLUMN last_rejection text NULL,
    ADD COLUMN last_rejection_status integer NULL;

CREATE TABLE vela.request_input_receipts (
    id                    uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id             text NOT NULL,
    agent_id              uuid NOT NULL,
    request_uuid          uuid NOT NULL,
    wait_id               uuid NULL REFERENCES vela.request_waits(id) ON DELETE SET NULL,
    idempotency_key       text NOT NULL,
    request_hash          text NOT NULL,
    kind                  text NOT NULL CHECK (kind IN ('approve', 'reject', 'message')),
    payload               jsonb NOT NULL,
    state                 text NOT NULL CHECK (state IN ('queued', 'delivering', 'accepted', 'rejected')),
    input_id              text NULL,
    created_submission_id bigint NULL,
    rejection_status      integer NULL,
    last_error            text NULL,
    delivery_attempts     integer NOT NULL DEFAULT 0 CHECK (delivery_attempts >= 0),
    next_attempt_at       timestamptz NULL,
    claim_gen             bigint NOT NULL DEFAULT 0,
    lease_owner           text NULL,
    lease_expires_at      timestamptz NULL,
    created_at            timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at            timestamptz NOT NULL DEFAULT clock_timestamp(),
    accepted_at           timestamptz NULL,
    rejected_at           timestamptz NULL,
    FOREIGN KEY (tenant_id, request_uuid) REFERENCES vela.agent_requests (tenant_id, id) ON DELETE CASCADE,
    UNIQUE (request_uuid, idempotency_key)
);

CREATE INDEX request_input_receipts_delivery ON vela.request_input_receipts (next_attempt_at)
    WHERE wait_id IS NULL AND state IN ('queued', 'delivering');

CREATE INDEX request_input_receipts_wait ON vela.request_input_receipts (wait_id)
    WHERE wait_id IS NOT NULL;
