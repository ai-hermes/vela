-- Emergency stop failure recovery (#191): persist repeated DeleteActor
-- failures and add the recoverable emergency_failed state.
ALTER TABLE vela.aggregate_bindings
    ADD COLUMN emergency_stop_failures integer NOT NULL DEFAULT 0
        CHECK (emergency_stop_failures >= 0),
    ADD COLUMN emergency_stop_first_failed_at timestamptz;

ALTER TABLE vela.aggregate_bindings
    DROP CONSTRAINT aggregate_bindings_state_check,
    ADD CONSTRAINT aggregate_bindings_state_check
        CHECK (state IN ('provisioning', 'active', 'suspending', 'suspended', 'deleting', 'failed', 'retired', 'emergency_stopping', 'emergency_failed')),
    ADD CONSTRAINT emergency_failed_claim_check
        CHECK (state <> 'emergency_failed' OR
               (active_binding_id IS NOT NULL AND emergency_stop_failures > 0
                AND lease_owner IS NULL AND lease_expires_at IS NULL));

CREATE INDEX emergency_stop_failed_idx ON vela.aggregate_bindings (updated_at)
    WHERE state = 'emergency_failed';
