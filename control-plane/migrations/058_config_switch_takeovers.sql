ALTER TABLE vela.aggregate_bindings
    ADD COLUMN config_switch_takeovers integer NOT NULL DEFAULT 0 CHECK (config_switch_takeovers >= 0);
