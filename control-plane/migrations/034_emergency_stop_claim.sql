ALTER TABLE vela.aggregate_bindings
    DROP CONSTRAINT aggregate_bindings_state_check,
    ADD CONSTRAINT aggregate_bindings_state_check
        CHECK (state IN ('provisioning', 'active', 'suspending', 'suspended', 'deleting', 'failed', 'retired', 'emergency_stopping')),
    ADD CONSTRAINT emergency_stop_claim_check
        CHECK (state <> 'emergency_stopping' OR
               (active_binding_id IS NOT NULL AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL));

CREATE INDEX emergency_stop_claims_idx ON vela.aggregate_bindings (active_binding_id)
    WHERE state = 'emergency_stopping';
