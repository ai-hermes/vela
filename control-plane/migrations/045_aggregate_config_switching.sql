ALTER TABLE vela.aggregate_bindings
    DROP CONSTRAINT aggregate_bindings_state_check,
    ADD CONSTRAINT aggregate_bindings_state_check CHECK (state IN (
        'provisioning', 'active', 'suspending', 'suspended', 'deleting', 'failed',
        'retired', 'emergency_stopping', 'emergency_failed', 'config_switching'
    )),
    ADD COLUMN config_fence_epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN switch_kind text,
    ADD COLUMN switch_phase text,
    ADD CONSTRAINT aggregate_config_switch_check CHECK (
        (state = 'config_switching' AND active_binding_id IS NOT NULL
         AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL
         AND switch_kind IS NOT NULL AND switch_kind IN ('config', 'egress', 'recover')
         AND switch_phase IS NOT NULL AND switch_phase <> '')
        OR (state <> 'config_switching' AND switch_kind IS NULL AND switch_phase IS NULL)
    );
