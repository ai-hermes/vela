-- Tenant input receipts for kind:"message" without a target (waits design §5.1,
-- v2 §6) and rejection feedback on request waits (v2 §4.3 / Q3).
--
-- Target-wait receipts continue to live on vela.request_waits
-- (resolution_key/resolution_hash); no-target messages are not wait resolutions,
-- so they get a focused durable receipt/queue table with the same claim_gen
-- fencing as wait delivery.

ALTER TABLE vela.request_waits
    ADD COLUMN last_rejection text NULL,
    ADD COLUMN last_rejection_status integer NULL;

CREATE TABLE vela.request_input_receipts (
    id                    uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id             text NOT NULL,
    agent_id              uuid NOT NULL,
    request_uuid          uuid NOT NULL,
    idempotency_key       text NOT NULL,
    request_hash          text NOT NULL,
    kind                  text NOT NULL CHECK (kind IN ('message')),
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
    WHERE state IN ('queued', 'delivering');
