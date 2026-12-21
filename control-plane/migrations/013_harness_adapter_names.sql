-- Harness adapter names are operator-defined: the control plane validates the
-- name format and checks the cluster profile's adapterTemplates, so the
-- database must not keep the original two-value allow-list. Enforce the same
-- DNS-1123-label-like format as domain.ValidHarnessAdapterName.
ALTER TABLE vela.agents
    DROP CONSTRAINT agents_harness_adapter_check;

ALTER TABLE vela.agents
    ADD CONSTRAINT agents_harness_adapter_check
    CHECK (harness_adapter ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$');
