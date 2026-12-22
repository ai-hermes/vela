-- Durable cancel intent bookkeeping for the canceler (waits design §5.2).
-- cancel_attempts counts failures only (bounded by CONTROL_CANCEL_MAX_ATTEMPTS);
-- cancel_claim_gen fences result writes across workers and lease reclaims;
-- cancel_accepted_at records an accepted/terminal runtime cancel so it is not
-- retried or counted as a failure.
ALTER TABLE vela.agent_requests
    ADD COLUMN cancel_attempts integer NOT NULL DEFAULT 0 CHECK (cancel_attempts >= 0),
    ADD COLUMN cancel_next_attempt_at timestamptz NULL,
    ADD COLUMN cancel_claim_gen bigint NOT NULL DEFAULT 0,
    ADD COLUMN cancel_accepted_at timestamptz NULL;
