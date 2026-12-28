ALTER TABLE vela.outbox ADD COLUMN stream_entry_id text;

CREATE INDEX outbox_aggregate_event_latest_idx
    ON vela.outbox (aggregate_id, event_type, id DESC);
