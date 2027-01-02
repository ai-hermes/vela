ALTER TABLE vela.actor_config_assignments
    ADD COLUMN busy_window_seconds integer NOT NULL DEFAULT 0 CHECK (busy_window_seconds >= 0);

ALTER TABLE vela.aggregate_bindings
    ADD COLUMN config_busy_until timestamptz,
    ADD COLUMN config_busy_recheck_scheduled boolean NOT NULL DEFAULT false;
