ALTER TABLE vela.actor_config_assignments
    ADD COLUMN shared_switch_target jsonb,
    ADD CHECK (shared_switch_target IS NULL OR (status = 'applying' AND switch_phase IS NOT NULL));
