-- Per-Agent harness adapter selection. Switching an adapter means registering a
-- new Agent/harness; the column is immutable after registration like
-- isolation_policy. Existing rows default to the pi-durable harness.
ALTER TABLE vela.agents
    ADD COLUMN harness_adapter text NOT NULL DEFAULT 'pi-durable'
    CHECK (harness_adapter IN ('pi-durable', 'openai-agents'));
