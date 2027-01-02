-- Guarded Revert recovery state (#176 P3c2). The actor_bindings table is
-- immutable, so per-binding rollback state and captured runtime references live
-- in separate mutable tables.
CREATE TABLE vela.binding_rollback_states (
    binding_id uuid PRIMARY KEY REFERENCES vela.actor_bindings(id) ON DELETE CASCADE,
    revert_epoch bigint NOT NULL DEFAULT 0 CHECK (revert_epoch >= 0),
    reconciled_epoch bigint NOT NULL DEFAULT 0 CHECK (reconciled_epoch >= 0 AND reconciled_epoch <= revert_epoch),
    revert_pending boolean NOT NULL DEFAULT false,
    suspend_worker text NULL,
    suspend_worker_uid text NULL,
    suspend_lease_owner text NULL,
    suspend_lease_epoch bigint NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE vela.rollback_runtime_refs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    binding_id uuid NOT NULL REFERENCES vela.actor_bindings(id) ON DELETE CASCADE,
    revert_epoch bigint NOT NULL CHECK (revert_epoch > 0),
    submission_id bigint NOT NULL CHECK (submission_id > 0),
    kind text NOT NULL CHECK (kind IN ('request', 'wait', 'message', 'child_submission')),
    request_uuid uuid NULL,
    receipt_id uuid NULL,
    wait_id uuid NULL,
    pending_id text NULL,
    created_submission_id bigint NULL CHECK (created_submission_id IS NULL OR created_submission_id > 0),
    outcome text NOT NULL DEFAULT 'pending' CHECK (outcome IN ('pending', 'alive', 'missing', 'skipped')),
    failure_kind text NULL,
    failure_reason text NULL,
    checked_at timestamptz NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE UNIQUE INDEX rollback_runtime_refs_dedupe ON vela.rollback_runtime_refs
    (binding_id, revert_epoch, kind, submission_id,
     COALESCE(request_uuid, '00000000-0000-0000-0000-000000000000'::uuid),
     COALESCE(wait_id, '00000000-0000-0000-0000-000000000000'::uuid),
     COALESCE(receipt_id, '00000000-0000-0000-0000-000000000000'::uuid),
     COALESCE(created_submission_id, -1));
CREATE INDEX rollback_runtime_refs_pending
    ON vela.rollback_runtime_refs (binding_id, revert_epoch)
    WHERE outcome = 'pending';

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT, UPDATE ON
            vela.binding_rollback_states, vela.rollback_runtime_refs
            TO vela_control_runtime;
        GRANT USAGE ON SEQUENCE vela.rollback_runtime_refs_id_seq TO vela_control_runtime;
    END IF;
END $$;
