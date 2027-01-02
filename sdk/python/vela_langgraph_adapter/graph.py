"""LangGraph agent graph for the Vela runtime adapter.

One submission maps to one LangGraph thread (``thread_id == str(submissionId)``).
The graph is a two-node loop (``agent`` -> ``tools`` -> ``agent``) using an
OpenAI-compatible Chat Completions model. Tools that need approval or park on
external input call LangGraph's ``interrupt()``; the adapter resolves all
pending inputs and resumes with ``Command(resume=...)``.
"""

from __future__ import annotations

import json
from hashlib import sha256
from typing import Annotated, Any, Mapping, TypedDict
from uuid import uuid4

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import Command, interrupt

from vela_runtime_sdk.protocol import ModelRef, json_dumps_compact, stable_stringify
from vela_runtime_sdk.tool_call_policy import ToolCallPolicy

from .config import LangGraphConfig
from .run_budget_gate import ModelCallBlocked, PreparedModelCall
from .tool_context import ToolContext, bind_tool_context
from .tool_policy import ToolPolicy, permits
from .tools import (
    cap_tool_output,
    execute_local_tool_result,
    pending_size_error,
    tool_recovery_policy,
    validate_call_agent,
    validate_wait_for_event,
)


class RunCancelled(Exception):
    """Raised inside a graph node after cooperative cancel."""


class RunShutdown(Exception):
    """Raised inside a graph node after adapter shutdown."""


_MESSAGE_ID_PREFIX = "vela-ai:"
MAX_AUTOMATIC_RERUNS = 4
_RECOVERY_POLICIES = ("idempotent", "retryable", "requiresManualResolution")
_INTERRUPTED = "interrupted: execution started without a committed result"
_TOOL_DENIED = ("tool_denied", "Tool call denied by policy.")
_APPROVAL_REQUIRED = ("approval_required", "Tool call requires approval.")
_PENDING_TOOLS = {"call_agent": "subagent_call", "wait_for_event": "event"}


class AgentState(TypedDict, total=False):
    messages: Annotated[list[Any], add_messages]
    answer: str
    usage: list[dict[str, Any]]


def _extract_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                text = item.get("text")
                if isinstance(text, str):
                    parts.append(text)
        return "".join(parts)
    if content is None:
        return ""
    return str(content)


def _merge_usage(
    usage_list: list[dict[str, Any]],
    ai_message: AIMessage,
    fallback_model: str,
) -> list[dict[str, Any]]:
    metadata = getattr(ai_message, "usage_metadata", None) or {}
    input_tokens = metadata.get("input_tokens")
    output_tokens = metadata.get("output_tokens")
    if (
        isinstance(input_tokens, bool)
        or not isinstance(input_tokens, (int, float))
        or isinstance(output_tokens, bool)
        or not isinstance(output_tokens, (int, float))
    ):
        return usage_list
    response_metadata = getattr(ai_message, "response_metadata", None) or {}
    model_name = response_metadata.get("model_name")
    model = model_name if isinstance(model_name, str) and model_name else fallback_model
    entry = next((item for item in usage_list if item.get("model") == model), None)
    if entry is None:
        entry = {
            "model": model,
            "inputTokens": input_tokens,
            "outputTokens": output_tokens,
            "requests": 1,
        }
        usage_list.append(entry)
    else:
        entry["inputTokens"] = entry.get("inputTokens", 0) + input_tokens
        entry["outputTokens"] = entry.get("outputTokens", 0) + output_tokens
        entry["requests"] = int(entry.get("requests", 0)) + 1
    input_details = metadata.get("input_token_details")
    if isinstance(input_details, dict):
        cached = input_details.get("cache_read")
        if isinstance(cached, (int, float)) and not isinstance(cached, bool) and cached > 0:
            entry["cachedInputTokens"] = entry.get("cachedInputTokens", 0) + cached
    output_details = metadata.get("output_token_details")
    if isinstance(output_details, dict):
        reasoning = output_details.get("reasoning")
        if (
            isinstance(reasoning, (int, float))
            and not isinstance(reasoning, bool)
            and reasoning > 0
        ):
            entry["reasoningTokens"] = entry.get("reasoningTokens", 0) + reasoning
    return usage_list


def render_output(value: Any, artifacts: Any = None) -> str:
    if artifacts:
        try:
            return json_dumps_compact({"output": value, "artifacts": artifacts})
        except (TypeError, ValueError):
            return f"{value}\n{artifacts}"
    if isinstance(value, str):
        return value
    try:
        return json_dumps_compact(value)
    except (TypeError, ValueError):
        return str(value)


def _classify_tool_call(
    config: LangGraphConfig,
    call: dict[str, Any],
    message_id: str,
    position: int,
    registry: Mapping[str, str],
    policy: ToolPolicy | None,
) -> dict[str, Any]:
    call_id = call.get("id")
    if not isinstance(call_id, str) or not call_id:
        raise ValueError("Tool call is missing a provider call ID")
    name = call.get("name") if isinstance(call.get("name"), str) else ""
    raw_args = call.get("args")
    arguments = raw_args if isinstance(raw_args, dict) else {}
    source = stable_stringify([message_id, position, call_id, name, arguments])
    base = {
        "callId": call_id,
        "name": name,
        "arguments": arguments,
        "fingerprint": sha256(source.encode("utf-8", "backslashreplace")).hexdigest(),
    }
    if not name:
        return {**base, "action": "error", "error": "Validation failed: tool call has no name"}
    if policy is not None:
        known = name in registry or name in _PENDING_TOOLS or name in policy["allowed"] or name in registry.values()
        if known and not permits(policy, registry, name):
            return {**base, "action": "reject", "rejection": _TOOL_DENIED}
        needs_approval = name in policy["approvals"]
    else:
        needs_approval = name not in _PENDING_TOOLS and name in config.approval_tools
    if needs_approval:
        if not config.durable_pending:
            if policy is not None:
                return {**base, "action": "reject", "rejection": _APPROVAL_REQUIRED}
            return {
                **base,
                "action": "error",
                "error": "approval_required: approvals are not supported",
            }
        size_error = pending_size_error("tool_approval", arguments)
        if size_error is not None:
            return {**base, "action": "error", "error": size_error}
        return {
            **base,
            "action": "pending",
            "pending_kind": "tool_approval",
            "arguments": arguments,
            "summary": f"approve {name}",
        }
    if name in _PENDING_TOOLS:
        if not config.durable_pending:
            feature = "subagentCalls" if name == "call_agent" else "eventWaits"
            return {**base, "action": "error",
                    "error": f"Validation failed: {name} is not supported ({feature} disabled)"}
        return {**base, **_protocol_pending(name, arguments)}
    if name in registry:
        return {**base, "action": "direct"}
    return {**base, "action": "error", "error": f"Validation failed: unknown tool {name}"}


def _protocol_pending(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    kind = _PENDING_TOOLS[name]
    validator = validate_call_agent if name == "call_agent" else validate_wait_for_event
    validation = validator(arguments)
    if validation.error is not None:
        return {"action": "error", "error": validation.error, "arguments": arguments}
    normalized = validation.arguments
    assert normalized is not None
    size_error = pending_size_error(kind, normalized)
    if size_error is not None:
        return {"action": "error", "error": size_error, "arguments": normalized}
    field = "agent" if name == "call_agent" else "source"
    return {"action": "pending", "pending_kind": kind, "arguments": normalized,
            "summary": f"{name} {normalized.get(field, '')}"}


def saved_tool_plan(
    config: LangGraphConfig, state: AgentState, registry: Mapping[str, str], policy: ToolPolicy | None,
    hook_policy: ToolCallPolicy | None = None,
) -> list[dict[str, Any]]:
    messages = state.get("messages") or []
    message = messages[-1] if messages else None
    if not isinstance(message, AIMessage) or not message.id or not message.tool_calls:
        raise ValueError("Tool node is missing its saved AI message")
    plan = []
    for position, call in enumerate(message.tool_calls):
        item = _classify_tool_call(config, call, message.id, position, registry, policy)
        item["legacy"] = not message.id.startswith(_MESSAGE_ID_PREFIX)
        canonical = registry.get(item["name"])
        if (hook_policy is not None and canonical is not None and item["action"] in ("direct", "pending")
                and hook_policy.matches(item["name"], canonical)):
            if pending_size_error("approval", item["arguments"]) is not None:
                item.update(action="reject", rejection=("arguments_too_large", "Tool arguments exceed 8 KiB."))
            else:
                item.update(action="pending", afterHook=item.get("pending_kind"), pending_kind="approval")
        plan.append(item)
    return plan


def _plan_recovery(
    config: LangGraphConfig, item: dict[str, Any], execution: dict[str, Any],
) -> None:
    item.update(action="direct", execution=execution, arguments=execution["arguments"])
    if execution["result"] is not None:
        return
    item.update(action="error", error=_INTERRUPTED)
    if execution["recoveryAttempts"]:
        return
    stored = execution["recoveryPolicy"]
    current = tool_recovery_policy(execution["name"])
    policy = max((stored, current), key=_RECOVERY_POLICIES.index)
    automatic = policy == "idempotent" or (
        policy == "retryable" and current == "retryable" and execution["idempotencyKey"] is not None
    )
    if automatic:
        if execution["automaticReruns"] < MAX_AUTOMATIC_RERUNS:
            item.update(action="direct", attempt="automaticReruns")
    elif config.durable_pending:
        error = pending_size_error("tool_recovery", item["arguments"])
        if error is not None:
            item["error"] = error
            return
        item.update(action="pending", pending_kind="tool_recovery", attempt="recoveryAttempts")
        item["summary"] = (
            f'{item["name"]} may not have started or may have partially run and requires manual resolution'
        )


def _decision_text(decision: dict[str, Any]) -> str:
    payload = decision.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    kind = decision.get("kind")
    if kind == "reject":
        reason = payload.get("reason")
        return reason if isinstance(reason, str) and reason else "rejected"
    if kind == "error":
        code = str(payload.get("code", "error"))
        message = payload.get("message", "")
        return f"{code}: {message}" if message else code
    if kind == "result":
        return render_output(payload.get("output"), payload.get("artifacts"))
    return "error: invalid pending decision"


def _approved_arguments(item: dict[str, Any], decision: dict[str, Any]) -> dict[str, Any]:
    payload = decision.get("payload")
    override = payload.get("arguments") if isinstance(payload, dict) else None
    return override if isinstance(override, dict) else item["arguments"]


def _is_connection_loss(error: BaseException) -> bool:
    name = type(error).__name__
    if name in (
        "APIConnectionError", "APITimeoutError", "ConnectionError", "TimeoutError",
        "EOFError", "ReadTimeout", "ConnectTimeout", "RemoteProtocolError",
        "ReadError", "WriteError", "TransportError", "ProtocolError",
        "ServerDisconnectedError", "ClientConnectionError", "ClientOSError",
        "ConnectError", "PoolTimeout",
    ):
        return True
    text = str(error)
    return any(
        token in text
        for token in (
            "Connection refused", "connection refused", "connection reset", "reset by peer",
            "socket", "timed out", "timeout", "ECONN", "ETIMEDOUT", "getaddrinfo",
            "Network is unreachable", "connect failed", "Server disconnected",
            "server disconnected", "disconnected without sending", "connection closed",
            "Connection error", "peer closed", "remote end closed",
        )
    )


def _canonical_json(value: Any) -> str:
    if isinstance(value, list):
        return "[" + ",".join(_canonical_json(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ",".join(
            f"{json.dumps(key, ensure_ascii=False)}:{_canonical_json(value[key])}"
            for key in sorted(value)
        ) + "}"
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def build_agent_graph(
    config: LangGraphConfig,
    saver: Any,
    adapter: Any,
    run: Any,
    *,
    tool_identity: tuple[str | None, str | None],
    system_texts: list[str],
    policy: ToolPolicy | None = None,
    hook_policy: ToolCallPolicy | None = None,
    model: ModelRef,
):
    system_messages = [SystemMessage(content=text) for text in system_texts]
    llm = ChatOpenAI(
        model=model.id,
        api_key=config.llm_api_key,
        base_url=config.llm_base_url,
        temperature=0,
        streaming=False,
        disable_streaming=True,
        max_retries=0,
        request_timeout=config.request_timeout_seconds,
    )
    registry = adapter._tool_registry
    definitions = [
        definition for definition in adapter._tool_definitions
        if policy is None or permits(policy, registry, definition["function"]["name"])
    ]
    bound_llm = llm.bind_tools(definitions) if definitions else llm
    bound_kwargs = dict(getattr(bound_llm, "kwargs", {}) or {})

    def invoke_model(messages: list[Any]) -> Any:
        gate = adapter._budget_gate_for_run(run)
        if gate is None:
            return bound_llm.invoke(messages)
        from .adapter import BudgetError, BudgetExhausted, BudgetRetry

        while True:
            payload = llm._get_request_payload(messages, **bound_kwargs)
            raw_messages = payload.get("messages") or []
            raw_tools = payload.get("tools") or []
            items = tuple(_canonical_json(item) for item in [*raw_messages, *raw_tools])
            framing = 4 * len(raw_messages) + (2 if raw_tools else 0)
            unenforceable = config.test_run_budget_unenforceable
            call = PreparedModelCall(
                call_id=uuid4().hex,
                provider=model.provider,
                model=model.id,
                input_items=items,
                framing_tokens=None if unenforceable else framing,
                provider_output_limit=config.test_run_budget_max_output_tokens,
                output_parameter=None if unenforceable else "max_tokens",
            )
            try:
                return gate.invoke(call, lambda **cap: bound_llm.invoke(messages, **cap))
            except ModelCallBlocked as blocked:
                if blocked.status == "budget_pending":
                    pending = gate.projection()["pendingInputs"][0]
                    adapter._budget_register_pending(run, pending)
                    interrupt({"budget": pending["id"]})
                    continue
                if blocked.status == "pricing_unavailable":
                    raise BudgetExhausted("pricing_unavailable") from None
                raise BudgetExhausted("budget_exhausted") from None
            except Exception as error:
                if _is_connection_loss(error) and adapter._budget_retry_allowed(run):
                    raise BudgetRetry() from None
                raise BudgetError() from None

    def agent_node(state: AgentState) -> dict[str, Any]:
        adapter._ensure_running(run)
        messages = [*system_messages, *(state.get("messages") or [])]
        resume_message = adapter._budget_resume_message(run)
        if resume_message is not None:
            messages.append(HumanMessage(content=resume_message))
        response = invoke_model(messages)
        response.id = f"{_MESSAGE_ID_PREFIX}{uuid4().hex}"
        adapter._ensure_running(run)
        usage = _merge_usage(
            list(state.get("usage") or []),
            response,
            model.id,
        )
        text = _extract_text(response.content)
        if text:
            adapter._set_run_text(run, text)
        update: dict[str, Any] = {"messages": [response], "usage": usage}
        if not getattr(response, "tool_calls", None):
            update["answer"] = text
        return update

    def wait_for_decisions(plan: list[dict[str, Any]]) -> None:
        descriptors = [
            {
                "callId": item["callId"],
                "kind": item["pending_kind"],
                "name": item["name"],
                "arguments": item["arguments"],
                "summary": item.get("summary"),
                "fingerprint": item["fingerprint"],
                "legacy": item["legacy"],
                "afterHook": item.get("afterHook") if item["pending_kind"] == "approval" else None,
                "recoveryId": (
                    f'tr_{item["execution"]["callIdentity"]}'
                    if item["pending_kind"] == "tool_recovery" else None
                ),
                "budgetReservation": item.get("budgetReservation"),
            }
            for item in plan
            if item["action"] == "pending"
        ]
        if descriptors:
            adapter._register_pending_calls(run, descriptors)
        # LangGraph may return a cached resume value from an earlier approval.
        # Only the decisions stored for this batch and kind unlock the body.
        while any(
            adapter._decision_for_call(run.submission_id, entry["fingerprint"], entry["kind"]) is None
            for entry in descriptors
        ):
            interrupt({"callIds": [entry["callId"] for entry in descriptors]})
        adapter._ensure_running(run)

    def tools_node(state: AgentState) -> dict[str, Any]:
        adapter._ensure_running(run)
        plan = saved_tool_plan(config, state, registry, policy, hook_policy)
        executions = adapter._tool_executions(run.submission_id)
        for item in plan:
            execution = executions.get(item["fingerprint"])
            if item["action"] == "reject":
                execution = adapter._start_tool(
                    run, item["callId"], item["name"], {}, adapter._now_ms(),
                    item["fingerprint"], tool_identity, rejection=item["rejection"],
                )
            if execution is not None:
                _plan_recovery(config, item, execution)
        gate = adapter._budget_gate_for_run(run)
        if gate is not None:
            for item in plan:
                if item["action"] != "pending" or item["pending_kind"] != "subagent_call":
                    continue
                pending_id = f"pi_{item['callId']}"
                existing = adapter._budget_pending_entry(run, pending_id)
                if existing is not None:
                    if isinstance(existing.get("budgetReservation"), dict):
                        item["budgetReservation"] = existing["budgetReservation"]
                    continue
                reservation = adapter._budget_reserve_child(run, pending_id)
                if reservation == "budget_exceeded":
                    item.update(
                        action="error",
                        error=json_dumps_compact({"error": {
                            "code": "budget_exceeded", "message": "budget_exceeded",
                        }}),
                    )
                    item.pop("pending_kind", None)
                elif isinstance(reservation, dict):
                    item["budgetReservation"] = reservation
        wait_for_decisions(plan)

        after_hook = []
        for item in plan:
            if item["action"] != "pending" or item["pending_kind"] != "approval":
                continue
            decision = adapter._decision_for_call(run.submission_id, item["fingerprint"], "approval")
            assert decision is not None
            next_kind = item["afterHook"]
            if decision["kind"] != "approve":
                execution = adapter._start_tool(
                    run, item["callId"], item["name"], {}, adapter._now_ms(),
                    item["fingerprint"], tool_identity, rejection=_TOOL_DENIED,
                )
                _plan_recovery(config, item, execution)
            elif next_kind is not None:
                item["pending_kind"] = next_kind
                after_hook.append(item)
            else:
                item["action"] = "direct"
        if after_hook:
            wait_for_decisions(after_hook)

        # An approved protocol tool may now register its own separate intent.
        protocol_intents = []
        for item in plan:
            if item["action"] != "pending" or item["name"] not in _PENDING_TOOLS:
                continue
            if item["pending_kind"] != "tool_approval":
                continue
            decision = adapter._decision_for_call(run.submission_id, item["fingerprint"], "tool_approval")
            assert decision is not None
            if decision["kind"] == "approve":
                item.update(_protocol_pending(item["name"], _approved_arguments(item, decision)))
                protocol_intents.append(item)
        if protocol_intents:
            wait_for_decisions(protocol_intents)

        def execute_and_record(
            item: dict[str, Any],
            arguments: dict[str, Any],
            started_at: int,
        ) -> ToolMessage:
            call_id, name = item["callId"], item["name"]
            rejection = None
            if policy is not None:
                if not permits(policy, registry, name):
                    rejection = _TOOL_DENIED
                elif name in policy["approvals"]:
                    approval = adapter._decision_for_call(run.submission_id, item["fingerprint"], "tool_approval")
                    if not config.durable_pending or not approval or approval["kind"] != "approve":
                        rejection = _APPROVAL_REQUIRED
            execution = adapter._start_tool(
                run, call_id, name, {} if rejection else arguments, started_at,
                item["fingerprint"], tool_identity, attempt=item.get("attempt"), rejection=rejection,
            )
            if execution["result"] is not None:
                return ToolMessage(content=execution["modelContent"], tool_call_id=call_id, name=name)
            call_identity = execution["callIdentity"]
            key = execution["idempotencyKey"]
            result = None
            try:
                with bind_tool_context(ToolContext(call_identity, key) if key is not None else None):
                    adapter._ensure_running(run)
                    if name == "publish_artifact":
                        result = adapter._publish_artifact(run, call_identity, arguments, legacy=item["legacy"])
                    elif name in adapter._mcp_tools:
                        result = adapter._mcp_tools[name].execute(arguments)
                    else:
                        result = execute_local_tool_result(
                            name,
                            arguments,
                            config.workspace_root,
                            cancel_event=run.cancel_event,
                        )
                adapter._ensure_running(run)
            except (RunCancelled, RunShutdown) as stop:
                if isinstance(stop, RunShutdown):
                    stop_error = "tool interrupted by shutdown"
                elif result is not None and result.is_error and result.error:
                    stop_error = result.error
                else:
                    stop_error = "tool cancelled"
                stop_output = result.output if result is not None and result.output else stop_error
                if (
                    result is not None
                    and result.is_error
                    and result.output
                    and result.error
                    and result.error not in result.output
                ):
                    stop_output = f"{result.output}\n{result.error}"
                adapter._record_tool_result(
                    run,
                    call_id=call_id,
                    name=name,
                    arguments=arguments,
                    status="aborted",
                    is_error=True,
                    error=stop_error,
                    output_text=stop_output,
                    started_at=started_at,
                    call_identity=call_identity,
                    truncated=bool(result is not None and result.truncated),
                    original_bytes=result.original_bytes if result is not None else None,
                )
                raise
            record_output = result.output if result.output else (result.error or "")
            if result.is_error and result.output and result.error and result.error not in result.output:
                record_output = f"{result.output}\n{result.error}"
            content = result.output if not result.is_error else (result.error or result.output or "tool error")
            model_content = cap_tool_output(content).text
            adapter._record_tool_result(
                run,
                call_id=call_id,
                name=name,
                arguments=arguments,
                status="error" if result.is_error else "done",
                is_error=result.is_error,
                error=result.error if result.is_error else None,
                output_text=record_output,
                started_at=started_at,
                truncated=result.truncated,
                original_bytes=result.original_bytes,
                call_identity=call_identity,
                model_content=model_content,
            )
            return ToolMessage(content=model_content, tool_call_id=call_id, name=name)

        tool_messages: list[ToolMessage] = []
        for item in plan:
            call_id, name = item["callId"], item["name"]
            arguments = item["arguments"]
            execution = item.get("execution")
            started_at = execution["startedAt"] if execution else adapter._now_ms()
            if item["action"] == "direct":
                tool_messages.append(execute_and_record(item, arguments, started_at))
                continue

            is_error = True
            if item["action"] == "error":
                content = str(item["error"])
            else:
                kind = item["pending_kind"]
                decision = adapter._decision_for_call(run.submission_id, item["fingerprint"], kind)
                assert decision is not None
                if decision["kind"] == "approve":
                    if kind == "tool_approval":
                        arguments = _approved_arguments(item, decision)
                    tool_messages.append(execute_and_record(item, arguments, started_at))
                    continue
                content = _decision_text(decision)
                is_error = decision["kind"] != "result"
            model_content = cap_tool_output(content).text
            adapter._record_tool_result(
                run,
                call_id=call_id,
                name=name,
                arguments=arguments,
                status="error" if is_error else "done",
                is_error=is_error,
                error=content if is_error else None,
                output_text=content,
                started_at=started_at,
                call_identity=execution["callIdentity"] if execution else None,
                model_content=model_content if execution else None,
            )
            tool_messages.append(ToolMessage(content=model_content, tool_call_id=call_id, name=name))
        return {"messages": tool_messages}

    def route_after_agent(state: AgentState) -> str:
        messages = list(state.get("messages") or [])
        for message in reversed(messages):
            if isinstance(message, AIMessage):
                return "tools" if getattr(message, "tool_calls", None) else END
        return END

    builder = StateGraph(AgentState)
    builder.add_node("agent", agent_node)
    builder.add_node("tools", tools_node)
    builder.add_edge(START, "agent")
    builder.add_conditional_edges("agent", route_after_agent, {"tools": "tools", END: END})
    builder.add_edge("tools", "agent")
    return builder.compile(checkpointer=saver)
