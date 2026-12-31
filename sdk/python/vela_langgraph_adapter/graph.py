"""LangGraph agent graph for the Vela runtime adapter.

One submission maps to one LangGraph thread (``thread_id == str(submissionId)``).
The graph is a two-node loop (``agent`` -> ``tools`` -> ``agent``) using an
OpenAI-compatible Chat Completions model. Tools that need approval or park on
external input call LangGraph's ``interrupt()``; the adapter resolves all
pending inputs and resumes with ``Command(resume=...)``.
"""

from __future__ import annotations

from hashlib import sha256
from typing import Annotated, Any, TypedDict
from uuid import uuid4

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import Command, interrupt

from vela_runtime_sdk.protocol import json_dumps_compact, stable_stringify

from .config import LangGraphConfig
from .submission_config import config_system_texts
from .tool_context import ToolContext, bind_tool_context
from .tools import (
    build_tool_definitions,
    cap_tool_output,
    execute_local_tool_result,
    pending_size_error,
    validate_call_agent,
    validate_wait_for_event,
)


class RunCancelled(Exception):
    """Raised inside a graph node after cooperative cancel."""


class RunShutdown(Exception):
    """Raised inside a graph node after adapter shutdown."""


_MESSAGE_ID_PREFIX = "vela-ai:"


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


def _tool_message(call_id: str, name: str, content: str) -> ToolMessage:
    bounded = cap_tool_output(content)
    return ToolMessage(content=bounded.text, tool_call_id=call_id, name=name)


def _classify_tool_call(
    config: LangGraphConfig,
    call: dict[str, Any],
    message_id: str,
    position: int,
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
    if name == "call_agent":
        if not config.durable_pending:
            return {
                **base,
                "action": "error",
                "error": "Validation failed: call_agent is not supported (subagentCalls disabled)",
            }
        validation = validate_call_agent(arguments)
        if validation.error is not None:
            return {**base, "action": "error", "error": validation.error, "arguments": arguments}
        normalized = validation.arguments
        assert normalized is not None
        size_error = pending_size_error("subagent_call", normalized)
        if size_error is not None:
            return {**base, "action": "error", "error": size_error, "arguments": normalized}
        return {
            **base,
            "action": "pending",
            "pending_kind": "subagent_call",
            "arguments": normalized,
            "summary": f"call_agent {normalized.get('agent', '')}",
        }
    if name == "wait_for_event":
        if not config.durable_pending:
            return {
                **base,
                "action": "error",
                "error": "Validation failed: wait_for_event is not supported (eventWaits disabled)",
            }
        validation = validate_wait_for_event(arguments)
        if validation.error is not None:
            return {**base, "action": "error", "error": validation.error, "arguments": arguments}
        normalized = validation.arguments
        assert normalized is not None
        size_error = pending_size_error("event", normalized)
        if size_error is not None:
            return {**base, "action": "error", "error": size_error, "arguments": normalized}
        return {
            **base,
            "action": "pending",
            "pending_kind": "event",
            "arguments": normalized,
            "summary": f"wait_for_event {normalized.get('source', '')}",
        }
    if name in config.approval_tools:
        if not config.durable_pending:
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
    if name in ("bash", "read", "write", "edit", "publish_artifact"):
        return {**base, "action": "direct"}
    return {**base, "action": "error", "error": f"Validation failed: unknown tool {name}"}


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


def build_agent_graph(
    config: LangGraphConfig,
    saver: Any,
    adapter: Any,
    run: Any,
    *,
    tool_identity: tuple[str | None, str | None],
    config_bytes: bytes | None,
):
    system_texts = config_system_texts(config_bytes) if config_bytes is not None else []
    system_messages = [SystemMessage(content=text) for text in system_texts]
    llm = ChatOpenAI(
        model=config.llm_model,
        api_key=config.llm_api_key,
        base_url=config.llm_base_url,
        temperature=0,
        streaming=False,
        disable_streaming=True,
        max_retries=0,
        request_timeout=config.request_timeout_seconds,
    )
    bound_llm = llm.bind_tools(build_tool_definitions(config.durable_pending))

    def agent_node(state: AgentState) -> dict[str, Any]:
        adapter._ensure_running(run)
        messages = [*system_messages, *(state.get("messages") or [])]
        response = bound_llm.invoke(messages)
        response.id = f"{_MESSAGE_ID_PREFIX}{uuid4().hex}"
        adapter._ensure_running(run)
        usage = _merge_usage(
            list(state.get("usage") or []),
            response,
            config.llm_model,
        )
        text = _extract_text(response.content)
        if text:
            adapter._set_run_text(run, text)
        update: dict[str, Any] = {"messages": [response], "usage": usage}
        if not getattr(response, "tool_calls", None):
            update["answer"] = text
        return update

    def tools_node(state: AgentState) -> dict[str, Any]:
        adapter._ensure_running(run)
        messages = list(state.get("messages") or [])
        last_ai = None
        for message in reversed(messages):
            if isinstance(message, AIMessage) and getattr(message, "tool_calls", None):
                last_ai = message
                break
        if last_ai is None or not last_ai.id:
            raise ValueError("Tool node is missing its saved AI message")
        legacy = not last_ai.id.startswith(_MESSAGE_ID_PREFIX)
        plan = [_classify_tool_call(config, call, last_ai.id, index)
                for index, call in enumerate(last_ai.tool_calls)]
        descriptors = [
            {
                "callId": item["callId"],
                "kind": item["pending_kind"],
                "name": item["name"],
                "arguments": item["arguments"],
                "summary": item.get("summary"),
                "fingerprint": item["fingerprint"],
                "legacy": legacy,
            }
            for item in plan
            if item["action"] == "pending"
        ]
        if descriptors:
            adapter._register_pending_calls(run, descriptors)
            decisions = interrupt({"callIds": [entry["callId"] for entry in descriptors]})
        else:
            decisions = None
        adapter._ensure_running(run)

        def execute_and_record(
            item: dict[str, Any],
            arguments: dict[str, Any],
            started_at: int,
        ) -> ToolMessage:
            call_id, name = item["callId"], item["name"]
            execution = adapter._start_tool(
                run, call_id, name, arguments, started_at, item["fingerprint"], tool_identity,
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
                        result = adapter._publish_artifact(run, call_identity, arguments, legacy=legacy)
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
            call_id = item["callId"]
            name = item["name"]
            arguments = item["arguments"]
            if item["action"] == "error":
                error_text = str(item["error"])
                started_at = adapter._now_ms()
                adapter._record_tool_result(
                    run,
                    call_id=call_id,
                    name=name,
                    arguments=arguments,
                    status="error",
                    is_error=True,
                    error=error_text,
                    output_text=error_text,
                    started_at=started_at,
                )
                tool_messages.append(_tool_message(call_id, name, error_text))
                continue
            if item["action"] == "direct":
                started_at = adapter._now_ms()
                tool_messages.append(
                    execute_and_record(item, arguments, started_at)
                )
                continue

            # Pending tool call resumed with a decision.
            decision = None
            if isinstance(decisions, dict):
                candidate = decisions.get(item["fingerprint"])
                if isinstance(candidate, dict):
                    decision = candidate
            if decision is None:
                decision = adapter._decision_for_call(run.submission_id, item["fingerprint"])
            started_at = adapter._now_ms()
            pending_kind = item["pending_kind"]
            if pending_kind == "tool_approval":
                if decision is None:
                    text = "approval_required: pending decision missing"
                    adapter._record_tool_result(
                        run,
                        call_id=call_id,
                        name=name,
                        arguments=arguments,
                        status="error",
                        is_error=True,
                        error=text,
                        output_text=text,
                        started_at=started_at,
                    )
                    tool_messages.append(_tool_message(call_id, name, text))
                    continue
                decision_kind = decision.get("kind")
                payload = decision.get("payload")
                payload = payload if isinstance(payload, dict) else {}
                if decision_kind == "approve":
                    override = payload.get("arguments")
                    final_arguments = override if isinstance(override, dict) else arguments
                    tool_messages.append(
                        execute_and_record(item, final_arguments, started_at)
                    )
                else:
                    text = _decision_text(decision)
                    adapter._record_tool_result(
                        run,
                        call_id=call_id,
                        name=name,
                        arguments=arguments,
                        status="error",
                        is_error=True,
                        error=text,
                        output_text=text,
                        started_at=started_at,
                    )
                    tool_messages.append(_tool_message(call_id, name, text))
                continue

            # call_agent / wait_for_event
            if decision is None:
                text = "error: pending decision missing"
                adapter._record_tool_result(
                    run,
                    call_id=call_id,
                    name=name,
                    arguments=arguments,
                    status="error",
                    is_error=True,
                    error=text,
                    output_text=text,
                    started_at=started_at,
                )
                tool_messages.append(_tool_message(call_id, name, text))
                continue
            decision_kind = decision.get("kind")
            if decision_kind == "result":
                payload = decision.get("payload")
                payload = payload if isinstance(payload, dict) else {}
                text = render_output(payload.get("output"), payload.get("artifacts"))
                adapter._record_tool_result(
                    run,
                    call_id=call_id,
                    name=name,
                    arguments=arguments,
                    status="done",
                    is_error=False,
                    error=None,
                    output_text=text,
                    started_at=started_at,
                )
                tool_messages.append(_tool_message(call_id, name, text))
            else:
                text = _decision_text(decision)
                adapter._record_tool_result(
                    run,
                    call_id=call_id,
                    name=name,
                    arguments=arguments,
                    status="error",
                    is_error=True,
                    error=text,
                    output_text=text,
                    started_at=started_at,
                )
                tool_messages.append(_tool_message(call_id, name, text))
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
