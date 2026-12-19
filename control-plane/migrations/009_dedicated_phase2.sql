-- Dedicated actors per aggregate (phase 2): failure retry backoff, egress
-- template drift tracking, and idle suspension bookkeeping. Non-destructive:
-- existing rows keep their mapping and get defaults/NULLs.
ALTER TABLE vela.aggregate_bindings
    ADD COLUMN retry_count integer NOT NULL DEFAULT 0,
    ADD COLUMN next_retry_at timestamptz,
    ADD COLUMN egress_template_hash text,
    ADD COLUMN suspended_at timestamptz;

CREATE INDEX aggregate_bindings_failed_retry_idx
    ON vela.aggregate_bindings (next_retry_at) WHERE state = 'failed';
CREATE INDEX aggregate_bindings_provisioning_lease_idx
    ON vela.aggregate_bindings (lease_expires_at) WHERE state = 'provisioning';
