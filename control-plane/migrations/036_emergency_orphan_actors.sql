-- Track dedicated Actors abandoned by emergency force_reset until the worker
-- confirms the pinned UID is gone. This is additive and never touches binding
-- history or the replacement Actor.
CREATE TABLE vela.emergency_orphan_actors (
    binding_id uuid PRIMARY KEY,
    tenant_id text NOT NULL,
    agent_id uuid NOT NULL,
    aggregate_id text NOT NULL,
    cluster_id text NOT NULL,
    atespace text NOT NULL,
    actor_name text NOT NULL,
    actor_uid text NOT NULL CHECK (actor_uid <> ''),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_owner text,
    lease_expires_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

CREATE INDEX emergency_orphan_actors_due_idx
    ON vela.emergency_orphan_actors (next_attempt_at, binding_id);

DROP INDEX IF EXISTS vela.emergency_stop_failed_idx;
