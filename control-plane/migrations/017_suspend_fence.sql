-- Suspend fence (waits design §6): add the transient suspending state while
-- prepare-sleep / external suspend run, and index expired suspending leases
-- for crash-recovery reclaim.
ALTER TABLE vela.aggregate_bindings
    DROP CONSTRAINT IF EXISTS aggregate_bindings_state_check;
ALTER TABLE vela.aggregate_bindings
    ADD CONSTRAINT aggregate_bindings_state_check
    CHECK (state IN ('provisioning', 'active', 'suspending', 'suspended', 'deleting', 'failed', 'retired'));

CREATE INDEX aggregate_bindings_suspending_lease_idx
    ON vela.aggregate_bindings (lease_expires_at) WHERE state = 'suspending';
