"""Admission pins and the v2 pre-dispatch gates for one logical tool call.

Adapters parse new admissions after request deduplication and keep the pin with
the submission. They serialize decisions with their submission store, saving the
gate snapshot and the submission-wide receipt before acknowledging /input.
Tool dispatch and execution recovery remain adapter responsibilities.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Literal

from .errors import HttpError
from .protocol import (
    PENDING_ARGUMENTS_MAX_BYTES,
    InputRequest,
    InputResult,
    PendingInput,
    ProtocolObject,
    input_digest,
    json_dumps_compact,
    utf8_len,
)

_HOOK_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
_TOOL_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9_-]*"
_SERVER_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_SELECTOR = re.compile(rf"(?:{_TOOL_SEGMENT}|mcp:{_SERVER_LABEL}/(?:{_TOOL_SEGMENT}|\*))")


@dataclass(frozen=True)
class ToolCallPolicy:
    """The D7/D12 instruction. ``selectors=None`` represents explicit matchAll."""

    hook_id: str | None
    generation: int | None
    selectors: tuple[str, ...] | None

    @classmethod
    def from_dict(cls, value: Any, *, allow_legacy: bool = True) -> ToolCallPolicy:
        """Restore a stored instruction, including the legacy D13 metadata."""
        if not isinstance(value, dict):
            raise HttpError(400, "toolCallPolicy must be an object")
        hook_id = generation = None
        keys = set(value)
        legacy_keys = {"hookId", "generation"}
        if allow_legacy and legacy_keys <= keys:
            hook_id, generation = value["hookId"], value["generation"]
            if not isinstance(hook_id, str) or not _HOOK_ID.fullmatch(hook_id):
                raise HttpError(400, "toolCallPolicy.hookId must be a UUID")
            if type(generation) is not int or generation < 1:
                raise HttpError(400, "toolCallPolicy.generation must be a positive integer")
            keys -= legacy_keys
        if keys not in ({"selectors"}, {"matchAll"}):
            raise HttpError(400, "toolCallPolicy requires either selectors or matchAll")
        if "matchAll" in value:
            if value["matchAll"] is not True:
                raise HttpError(400, "toolCallPolicy.matchAll must be true")
            return cls(hook_id, generation, None)

        selectors = value["selectors"]
        if not isinstance(selectors, list) or not 1 <= len(selectors) <= 64:
            raise HttpError(400, "toolCallPolicy.selectors must contain 1 to 64 entries")
        seen: set[str] = set()
        for index, selector in enumerate(selectors):
            if not isinstance(selector, str) or len(selector) > 128 or not _SELECTOR.fullmatch(selector):
                raise HttpError(400, f"toolCallPolicy.selectors[{index}] is invalid")
            if selector in seen:
                raise HttpError(400, f"toolCallPolicy.selectors[{index}] is a duplicate")
            seen.add(selector)
        return cls(hook_id, generation, tuple(selectors))

    def to_dict(self) -> ProtocolObject:
        value: ProtocolObject = {}
        if self.hook_id is not None:
            value.update(hookId=self.hook_id, generation=self.generation)
        if self.selectors is None:
            value["matchAll"] = True
        else:
            value["selectors"] = list(self.selectors)
        return value

    def matches(self, tool_name: str, canonical_name: str) -> bool:
        """Match registered names. MCP wildcards use the canonical server identity."""
        if self.selectors is None:
            return True
        server, _, segment = canonical_name.partition("/")
        return (
            tool_name in self.selectors
            or canonical_name in self.selectors
            or (server.startswith("mcp:") and bool(segment) and f"{server}/*" in self.selectors)
        )


def parse_tool_call_policy(submission: Mapping[str, Any]) -> ToolCallPolicy | None:
    """Parse the optional selector instruction from fresh admission JSON."""
    if "toolCallPolicy" not in submission:
        return None
    return ToolCallPolicy.from_dict(submission["toolCallPolicy"], allow_legacy=False)


def inherit_tool_call_policy(parent: Mapping[str, Any], child: ProtocolObject) -> None:
    """Copy the addressed submission's persisted pin to a newly created child."""
    if "toolCallPolicy" in parent:
        child["toolCallPolicy"] = deepcopy(parent["toolCallPolicy"])
    else:
        child.pop("toolCallPolicy", None)


class ToolCallGate:
    """A durable gate for one call. Use ``arguments`` for dispatch when ready.

    ``ready`` is approval to proceed through the adapter's execution ledger.
    ``apply_input`` consumes an already validated §4.2 InputRequest. The caller
    checks submission-wide receipt keys first, including keys used by other waits.
    Gate-local receipts also replay the original InputResult after a restart.
    """

    def __init__(self, snapshot: ProtocolObject) -> None:
        self._state = deepcopy(snapshot)

    @classmethod
    def start(
        cls,
        *,
        call_id: str,
        call_identity: str,
        tool_name: str,
        canonical_name: str,
        arguments: ProtocolObject,
        policy: ToolCallPolicy | None,
        approval_tools: Collection[str],
        created_at: int,
    ) -> ToolCallGate:
        """Start at the first required gate for a tool eligible for dispatch."""
        hook_required = policy is not None and policy.matches(tool_name, canonical_name)
        manual_required = tool_name in approval_tools or canonical_name in approval_tools
        kind = None
        if hook_required:
            kind = "approval"
        elif manual_required:
            kind = "tool_approval"
        error = None
        if kind and utf8_len(json_dumps_compact(arguments)) > PENDING_ARGUMENTS_MAX_BYTES:
            error = {"code": "arguments_too_large", "message": "Tool arguments exceed 8 KiB."}
            kind = None
        return cls({
            "callId": call_id,
            "callIdentity": call_identity,
            "name": tool_name,
            "arguments": arguments,
            "hookRequired": hook_required,
            "manualRequired": manual_required,
            "pendingKind": kind,
            "createdAt": created_at,
            "error": error,
            "receipts": {},
        })

    def to_dict(self) -> ProtocolObject:
        return deepcopy(self._state)

    @classmethod
    def from_dict(cls, snapshot: ProtocolObject) -> ToolCallGate:
        """Restore a trusted JSON snapshot produced by to_dict."""
        return cls(snapshot)

    @property
    def status(self) -> Literal["waiting", "ready", "denied"]:
        if self._state["pendingKind"] is not None:
            return "waiting"
        return "denied" if self._state["error"] is not None else "ready"

    @property
    def arguments(self) -> ProtocolObject:
        return deepcopy(self._state["arguments"])

    @property
    def error_result(self) -> ProtocolObject | None:
        error = self._state["error"]
        return {"error": dict(error)} if error is not None else None

    def _pending_id(self, kind: str) -> str:
        digest = input_digest(self._state["callIdentity"], kind, self._state["callId"])
        return f"pi_{kind}_{digest.removeprefix('sha256:')}"

    @property
    def pending_input(self) -> ProtocolObject | None:
        kind = self._state["pendingKind"]
        if kind is None:
            return None
        pending = PendingInput(
            id=self._pending_id(kind),
            kind=kind,
            callId=self._state["callId"],
            name=self._state["name"],
            arguments=self.arguments,
            createdAt=self._state["createdAt"],
        ).to_dict()
        pending["callIdentity"] = self._state["callIdentity"]
        return pending

    def apply_input(self, request: InputRequest, *, now: int) -> InputResult:
        """Resolve the active wait, or return the original receipt on replay."""
        state = self._state
        receipts = state["receipts"]
        digest = request.digest()
        receipt = receipts.get(request.idempotencyKey)
        if receipt is not None:
            if receipt["digest"] != digest:
                raise HttpError(409, "idempotency key conflict")
            return InputResult(inputId=receipt["inputId"])
        if any(receipt["target"] == request.target for receipt in receipts.values()):
            raise HttpError(409, "input already resolved")

        kind = state["pendingKind"]
        if kind is None or request.target != self._pending_id(kind):
            raise HttpError(404, "pending input not found")
        if request.kind not in ("approve", "reject", "error"):
            raise HttpError(400, "input kind does not match pending kind")
        if request.kind == "approve" and state["hookRequired"] and request.payload != {}:
            raise HttpError(400, "approval for a policy-evaluated call requires an empty payload")

        next_kind = None
        if request.kind == "approve":
            if kind == "approval" and state["manualRequired"]:
                next_kind = "tool_approval"
            if "arguments" in request.payload:
                state["arguments"] = deepcopy(request.payload["arguments"])
        elif kind == "approval":
            state["error"] = {"code": "tool_denied", "message": "Tool call denied by policy."}
        elif request.kind == "reject":
            state["error"] = {"code": "rejected", "message": request.payload.get("reason") or "rejected"}
        else:
            state["error"] = dict(request.payload)
        state["pendingKind"] = next_kind
        state["createdAt"] = now
        input_id = f"in_{request.target}"
        receipts[request.idempotencyKey] = {"digest": digest, "target": request.target, "inputId": input_id}
        return InputResult(inputId=input_id)
