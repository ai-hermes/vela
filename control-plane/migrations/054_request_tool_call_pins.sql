-- Admission-pinned tool.call gate instruction (tool-policy.md D7 A): the
-- control plane freezes the selected hook id, its generation and the selector
-- instruction with the request at admission, alongside the config pin, so the
-- runtime only ever sees the fixed conditions. match_all distinguishes an
-- omitted filter (all tools) from an explicit [] (matches none, D12 A).

CREATE TABLE vela.request_tool_call_pins (
    request_id uuid PRIMARY KEY REFERENCES vela.agent_requests (id) ON DELETE CASCADE,
    hook_id uuid NOT NULL REFERENCES vela.policy_hooks (id),
    generation bigint NOT NULL,
    match_all boolean NOT NULL DEFAULT false,
    selectors text[] NOT NULL DEFAULT '{}'
);

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vela_control_runtime') THEN
        GRANT SELECT, INSERT ON vela.request_tool_call_pins TO vela_control_runtime;
    END IF;
END;
$$;
