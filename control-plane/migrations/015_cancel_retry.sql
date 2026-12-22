-- Durable cancel intent retry bookkeeping for the canceler (waits design §5.2).
-- cancel_attempts doubles as the claim generation for result write fencing.
ALTER TABLE vela.agent_requests
    ADD COLUMN cancel_attempts integer NOT NULL DEFAULT 0 CHECK (cancel_attempts >= 0),
    ADD COLUMN cancel_next_attempt_at timestamptz NULL;
