-- Policy hook tool.call subscriptions (tool-policy.md D7/D12/D13 A): nullable
-- tool_filter for the admission pin's selector set, plus a generation counter
-- that bumps on every admin update so the admission pin can detect a changed,
-- disabled, or deleted subscription version (D13 A). Existing rows keep
-- generation 1 with no filter; a NULL tool_filter means the selected hook
-- matches all tools, while an empty array matches none (D12 A).

ALTER TABLE vela.policy_hooks
    ADD COLUMN tool_filter text[] NULL,
    ADD COLUMN generation bigint NOT NULL DEFAULT 1;

ALTER TABLE vela.policy_hooks
    ADD CONSTRAINT policy_hooks_tool_filter_entries CHECK (
        tool_filter IS NULL OR cardinality(tool_filter) <= 64
    );
