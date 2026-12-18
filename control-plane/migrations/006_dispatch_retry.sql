-- Dispatch retry accounting: attempts and the earliest time to retry a queued
-- request. Existing rows start with zero attempts and no scheduled retry.
ALTER TABLE vela.agent_requests
    ADD COLUMN dispatch_attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN dispatch_next_attempt_at timestamptz;
