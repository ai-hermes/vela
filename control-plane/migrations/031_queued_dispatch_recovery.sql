ALTER TABLE vela.agent_requests
    ADD COLUMN dispatch_reenqueued_at timestamptz;

CREATE INDEX agent_requests_queued_recovery_idx
    ON vela.agent_requests (GREATEST(created_at, dispatch_reenqueued_at), id)
    WHERE status = 'queued' AND cancel_requested_at IS NULL;

CREATE INDEX outbox_pending_aggregate_event_idx
    ON vela.outbox (aggregate_id, event_type)
    WHERE published_at IS NULL;
