"""Pre-dispatch policy gate for synchronous tools in a checkpointed LangGraph node."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from time import time_ns
from typing import Any

from langchain_core.messages import ToolMessage
from langgraph.types import interrupt

from vela_runtime_sdk.errors import HttpError
from vela_runtime_sdk.protocol import InputRequest, InputResult, input_digest, json_dumps_compact
from vela_runtime_sdk.store import StateStore
from vela_runtime_sdk.tool_call_policy import ToolCallGate, ToolCallPolicy

from .tool_policy import ToolPolicy, permits
from .tools import cap_tool_output

_NAMESPACE = "langgraph-tool-call-gate"
_TOOL_DENIED = {"code": "tool_denied", "message": "Tool call denied by policy."}
_APPROVAL_REQUIRED = {"code": "approval_required", "message": "Tool call requires approval."}


def _error_message(call_id: str, name: str, error: dict[str, str]) -> ToolMessage:
    content = cap_tool_output(json_dumps_compact({"error": error})).text
    return ToolMessage(content=content, tool_call_id=call_id, name=name, status="error")


class LangGraphToolCallGate:
    """Bind a tool node to a submission's persisted policy snapshot.

    Rebuild the graph with the same store, submission ID, registry and policy
    pins. Use a single writer process and serialize graph invocations per
    submission. Expose ``pending_inputs`` and deliver validated inputs to
    ``apply_input`` before resuming the graph with ``Command(resume=True)``.
    """

    def __init__(
        self,
        store: StateStore,
        submission_id: int,
        registry: Mapping[str, str],
        *,
        call_policy: ToolCallPolicy | None = None,
        tool_policy: ToolPolicy | None = None,
        approval_tools: Collection[str] = (),
        durable_pending: bool = True,
    ) -> None:
        self._store = store
        self._key = str(submission_id)
        self._registry = dict(registry)
        self._call_policy = call_policy
        self._tool_policy: ToolPolicy | None = None
        if tool_policy is not None:
            self._tool_policy = {
                "allowed": dict(tool_policy["allowed"]), "approvals": list(tool_policy["approvals"]),
            }
            approval_tools = self._tool_policy["approvals"]
        self._approvals = self._registry.keys() & approval_tools
        self._durable_pending = durable_pending

    def _load(self) -> dict[str, Any]:
        return self._store.get(_NAMESPACE, self._key) or {"calls": {}, "receipts": {}}

    def _save(self, state: dict[str, Any]) -> None:
        self._store.put(_NAMESPACE, self._key, state)

    def pending_inputs(self) -> list[dict[str, Any]]:
        pending_inputs = []
        for call in self._load()["calls"].values():
            if "gate" in call:
                pending = ToolCallGate.from_dict(call["gate"]).pending_input
                if pending is not None:
                    pending_inputs.append(pending)
        return pending_inputs

    def apply_input(self, request: InputRequest) -> InputResult:
        """Commit the gate transition and its submission-wide receipt together."""
        with self._store._lock:
            state = self._load()
            receipts = state["receipts"]
            digest = request.digest()
            if request.idempotencyKey in receipts:
                receipt = receipts[request.idempotencyKey]
                if receipt["digest"] != digest:
                    raise HttpError(409, "idempotency key conflict")
                return InputResult(inputId=receipt["inputId"])
            if request.target is None:
                raise HttpError(400, "target is required")
            if any(receipt["target"] == request.target for receipt in receipts.values()):
                if request.kind not in ("approve", "reject", "error"):
                    raise HttpError(400, "input kind does not match pending kind")
                raise HttpError(409, "input already resolved")
            for call in state["calls"].values():
                if "gate" not in call:
                    continue
                gate = ToolCallGate.from_dict(call["gate"])
                pending = gate.pending_input
                if pending is None or pending["id"] != request.target:
                    continue
                result = gate.apply_input(request, now=time_ns() // 1_000_000)
                call["gate"] = gate.to_dict()
                receipts[request.idempotencyKey] = {
                    "digest": digest, "inputId": result.inputId, "target": request.target,
                }
                self._save(state)
                return result
            raise HttpError(404, "pending input not found")

    def run_tool(
        self,
        call_id: str,
        call_identity: str,
        name: str,
        arguments: dict[str, Any],
        execute: Callable[[dict[str, Any]], str],
    ) -> ToolMessage:
        """Check, park, and dispatch a tool using the identity of its saved graph slot."""
        canonical = self._registry.get(name)
        if self._tool_policy is not None and not permits(self._tool_policy, self._registry, name):
            if (
                canonical is not None or name in self._registry.values() or name in self._tool_policy["allowed"]
            ):
                return _error_message(call_id, name, _TOOL_DENIED)
        if canonical is None:
            return _error_message(call_id, name, {"code": "tool_unavailable", "message": "Unknown tool."})

        fingerprint = input_digest(call_id, name, arguments)
        hook_required = self._call_policy is not None and self._call_policy.matches(name, canonical)
        if hook_required or name in self._approvals:
            # Protocol tools need a separate result slot for their own interrupt.
            if not self._durable_pending or name in ("call_agent", "wait_for_event"):
                return _error_message(call_id, name, _APPROVAL_REQUIRED)
            with self._store._lock:
                state = self._load()
                call = state["calls"].get(call_identity)
                if call is None:
                    gate = ToolCallGate.start(
                        call_id=call_id, call_identity=call_identity, tool_name=name,
                        canonical_name=canonical, arguments=arguments, policy=self._call_policy,
                        approval_tools=self._approvals, created_at=time_ns() // 1_000_000,
                    )
                    call = {"fingerprint": fingerprint, "gate": gate.to_dict()}
                    state["calls"][call_identity] = call
                    self._save(state)
                if call["fingerprint"] != fingerprint:
                    raise ValueError("Tool call identity is already bound to a different invocation")
            gate = ToolCallGate.from_dict(call["gate"])
            while (pending := gate.pending_input) is not None:
                interrupt(pending)
                # LangGraph can replay a prior resume value when the node restarts.
                gate = ToolCallGate.from_dict(self._load()["calls"][call_identity]["gate"])
            error = gate.error_result
            if error is not None:
                return _error_message(call_id, name, error["error"])
            arguments = gate.arguments

        with self._store._lock:
            state = self._load()
            call = state["calls"].setdefault(call_identity, {"fingerprint": fingerprint})
            if call["fingerprint"] != fingerprint:
                raise ValueError("Tool call identity is already bound to a different invocation")
            if "content" in call:
                return ToolMessage(content=call["content"], tool_call_id=call_id, name=name)
            if call.get("started"):
                # Full recovery policy belongs to the adapter's execution ledger.
                return _error_message(call_id, name, {
                    "code": "interrupted", "message": "Tool execution started without a committed result.",
                })
            call["started"] = True
            self._save(state)

        content = cap_tool_output(execute(arguments)).text
        with self._store._lock:
            state = self._load()
            state["calls"][call_identity]["content"] = content
            self._save(state)
        return ToolMessage(content=content, tool_call_id=call_id, name=name)
