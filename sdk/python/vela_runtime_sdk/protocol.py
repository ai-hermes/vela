"""Neutral Runtime Protocol v1/v2 wire shapes, bounds and validation helpers.

The prose contract lives in ``docs/runtime-protocol.md`` (v1, frozen) and
``docs/runtime-protocol-v2.md`` (v2 RC). This module deliberately has no HTTP or
harness dependencies so adapters can be unit-tested without a server.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Optional

from .errors import HttpError

ProtocolJson = Any
ProtocolObject = dict[str, Any]

PROTOCOL_VERSION = "2"
DEFAULT_AGGREGATE_ID = "default"

CANCEL_REASON_MAX_CHARS = 200
IDEMPOTENCY_KEY_MAX_CHARS = 200
INPUT_PAYLOAD_MAX_BYTES = 256 * 1024
PENDING_ARGUMENTS_MAX_BYTES = 8 * 1024
PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES = 64 * 1024
PENDING_SUMMARY_MAX_CHARS = 512
AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS = 512
ARTIFACT_REF_MAX_BYTES = 2 * 1024
ARTIFACTS_MAX_ITEMS = 64
CONFIG_REF_FIELD_MAX_CHARS = 256
MODEL_REF_FIELD_MAX_BYTES = 128
MODEL_SELECTION_ERROR_INVALID = "invalid model"
MODEL_SELECTION_ERROR_UNAVAILABLE = "model not available"
_MAX_SAFE_INTEGER = (1 << 53) - 1

DEFAULT_TOOL_PAGE_LIMIT = 50
MIN_TOOL_PAGE_LIMIT = 1
MAX_TOOL_PAGE_LIMIT = 200

# v1 ToolCallRecord budgets (mirrors runtime/src/tool-audit.ts).
MAX_TOOL_RECORD_BYTES = 64 * 1024
MAX_TOOL_ARGUMENTS_BYTES = 8 * 1024
MAX_TOOL_OUTPUT_BYTES = 24 * 1024
MAX_TOOL_DETAILS_BYTES = 24 * 1024
MAX_TOOL_STRUCTURED_BYTES = 8 * 1024
MAX_TOOL_USAGE_BYTES = 4 * 1024
MAX_TOOL_ERROR_CHARS = 512
MAX_TOOL_DIAGNOSTICS = 64
MAX_TOOL_DIAGNOSTIC_CHARS = 2048

SUBMIT_BODY_MAX_BYTES = 64 * 1024
INPUT_BODY_MAX_BYTES = 320 * 1024

CANCEL_STATES = ("aborted", "settled", "already_placed")
INPUT_KINDS = ("approve", "reject", "message", "result", "error", "custom")
INPUT_MESSAGE_MODES = ("steer", "followUp", "reject")
PENDING_KINDS = ("tool_approval", "clarification", "subagent_call", "event", "custom")
TOOL_KINDS = ("model", "nested", "handoff")
TOOL_STATUSES = (
    "pending",
    "running",
    "sleeping",
    "waiting",
    "done",
    "error",
    "blocked",
    "interrupted",
    "aborted",
    "unavailable",
)
TERMINAL_STATUSES = ("done", "unanswered")
SUBMISSION_STATUSES = ("queued", "placed", "done", "unanswered")
RUN_STATES = ("running", "waiting", "interrupted")

_AGGREGATE_ID_PATTERN = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
_SUBMISSION_AGENT_ID_PATTERN = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
# Unicode White_Space, matching Pi's \p{White_Space} rather than str.isspace().
_NON_WHITE_SPACE = re.compile(r"[^\t-\r \x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]")
_ARTIFACT_FIELDS = {"uri", "mediaType", "name", "size", "digest"}
_RUN_USAGE_FIELDS = {
    "model",
    "inputTokens",
    "outputTokens",
    "cachedInputTokens",
    "reasoningTokens",
    "requests",
}


def is_plain_object(value: Any) -> bool:
    return isinstance(value, dict)


def has_own(record: dict[str, Any], key: str) -> bool:
    return key in record


def is_non_empty_string(value: Any) -> bool:
    return isinstance(value, str) and len(value) > 0


def is_non_negative_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def code_point_len(value: str) -> int:
    """Count Unicode code points (matching the control plane's rune count)."""

    return len(value)


def utf16_len(value: str) -> int:
    """Count UTF-16 code units (matching JavaScript ``String.length``)."""

    return len(value.encode("utf-16-le")) // 2


def utf8_len(value: str) -> int:
    return len(value.encode("utf-8"))


def json_dumps_compact(value: Any) -> str:
    """Serialize strict JSON compactly (the same shape used for byte bounds/digests)."""

    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


def _reject_constant(token: str) -> Any:
    raise ValueError(f"invalid JSON constant: {token}")


def json_loads_strict(text: str) -> Any:
    """Parse strict JSON, rejecting NaN/Infinity like ``JSON.parse``."""

    return json.loads(text, parse_constant=_reject_constant)


def is_valid_aggregate_id(value: Any) -> bool:
    return isinstance(value, str) and _AGGREGATE_ID_PATTERN.fullmatch(value) is not None


def pending_arguments_max_bytes(kind: str) -> int:
    return PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES if kind == "subagent_call" else PENDING_ARGUMENTS_MAX_BYTES


def stable_stringify(value: Any) -> str:
    """Deterministic JSON with sorted object keys (used for idempotency digests)."""

    if value is None or not isinstance(value, (dict, list)):
        return json_dumps_compact(value)
    if isinstance(value, list):
        return "[" + ",".join(stable_stringify(item) for item in value) + "]"
    keys = sorted(value.keys())
    return "{" + ",".join(
        f"{json_dumps_compact(key)}:{stable_stringify(value[key])}" for key in keys
    ) + "}"


def input_digest(target: Optional[str], kind: str, payload: Any) -> str:
    """Digest of ``(target, kind, payload)`` used for ``/input`` idempotency receipts."""

    canonical = stable_stringify({"target": target, "kind": kind, "payload": payload})
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def bound_pending_summary(summary: Any) -> str | None:
    """Bound a pending ``summary`` to its 512-code-point wire limit."""

    if not isinstance(summary, str):
        return None
    if len(summary) > PENDING_SUMMARY_MAX_CHARS:
        return summary[:PENDING_SUMMARY_MAX_CHARS]
    return summary


# ---------------------------------------------------------------------------------------------
# Wire dataclasses
# ---------------------------------------------------------------------------------------------


@dataclass
class ConfigRef:
    revisionId: str
    digest: str

    def to_dict(self) -> dict[str, str]:
        return {"revisionId": self.revisionId, "digest": self.digest}

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ConfigRef":
        return cls(revisionId=value["revisionId"], digest=value["digest"])


@dataclass(frozen=True)
class ModelRef:
    provider: str
    id: str

    def to_dict(self) -> dict[str, str]:
        return {"provider": self.provider, "id": self.id}

    @classmethod
    def from_dict(cls, value: Any) -> "ModelRef":
        return parse_model_ref(value)


@dataclass
class RunUsage:
    model: str
    inputTokens: int | float
    outputTokens: int | float
    cachedInputTokens: int | float | None = None
    reasoningTokens: int | float | None = None
    requests: int | float | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "model": self.model,
            "inputTokens": self.inputTokens,
            "outputTokens": self.outputTokens,
        }
        if self.cachedInputTokens is not None:
            out["cachedInputTokens"] = self.cachedInputTokens
        if self.reasoningTokens is not None:
            out["reasoningTokens"] = self.reasoningTokens
        if self.requests is not None:
            out["requests"] = self.requests
        return out

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "RunUsage":
        return cls(
            model=value["model"],
            inputTokens=value["inputTokens"],
            outputTokens=value["outputTokens"],
            cachedInputTokens=value.get("cachedInputTokens"),
            reasoningTokens=value.get("reasoningTokens"),
            requests=value.get("requests"),
        )


@dataclass
class ArtifactRef:
    uri: str
    mediaType: str | None = None
    name: str | None = None
    size: int | float | None = None
    digest: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"uri": self.uri}
        if self.mediaType is not None:
            out["mediaType"] = self.mediaType
        if self.name is not None:
            out["name"] = self.name
        if self.size is not None:
            out["size"] = self.size
        if self.digest is not None:
            out["digest"] = self.digest
        return out


@dataclass
class AgentIdentity:
    id: str
    name: str
    handoffFrom: str | None = None
    instructionsSummary: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"id": self.id, "name": self.name}
        if self.handoffFrom is not None:
            out["handoffFrom"] = self.handoffFrom
        if self.instructionsSummary is not None:
            out["instructionsSummary"] = self.instructionsSummary
        return out


@dataclass
class PendingInput:
    id: str
    kind: str
    callId: str | None
    name: str
    arguments: ProtocolObject
    createdAt: int
    expiresAt: int | None = None
    summary: str | None = None
    budgetReservation: ProtocolObject | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "kind": self.kind,
            "callId": self.callId,
            "name": self.name,
            "arguments": self.arguments,
            "createdAt": self.createdAt,
            "expiresAt": self.expiresAt,
        }
        summary = bound_pending_summary(self.summary)
        if summary is not None:
            out["summary"] = summary
        if self.budgetReservation is not None:
            out["budgetReservation"] = self.budgetReservation
        return out

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "PendingInput":
        return cls(
            id=value["id"],
            kind=value["kind"],
            callId=value.get("callId"),
            name=value["name"],
            arguments=value.get("arguments", {}),
            createdAt=value["createdAt"],
            expiresAt=value.get("expiresAt"),
            summary=value.get("summary"),
            budgetReservation=value.get("budgetReservation"),
        )


@dataclass
class ToolCallDiagnostic:
    severity: str
    message: str
    code: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"severity": self.severity, "message": self.message}
        if self.code is not None:
            out["code"] = self.code
        return out


@dataclass
class ToolCallRecord:
    callId: str
    name: str
    kind: str = "model"
    parentCallId: str | None = None
    status: str = "done"
    isError: bool = False
    error: str | None = None
    arguments: ProtocolObject = field(default_factory=dict)
    output: list[ProtocolObject] = field(default_factory=list)
    diagnostics: list[dict[str, Any]] = field(default_factory=list)
    startedAt: int = 0
    endedAt: int | None = None
    durationMs: int | None = None
    truncated: bool = False
    details: Any = None
    structuredOutput: Any = None
    usage: ProtocolObject | None = None
    originalBytes: int | None = None
    adapter: dict[str, Any] | None = None
    agent: AgentIdentity | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "callId": self.callId,
            "name": self.name,
            "kind": self.kind,
            "parentCallId": self.parentCallId,
            "status": self.status,
            "isError": self.isError,
            "error": self.error,
            "arguments": self.arguments,
            "output": self.output,
            "diagnostics": [
                item.to_dict() if isinstance(item, ToolCallDiagnostic) else item
                for item in self.diagnostics
            ],
            "startedAt": self.startedAt,
            "endedAt": self.endedAt,
            "durationMs": self.durationMs,
            "truncated": self.truncated,
        }
        if self.details is not None:
            out["details"] = self.details
        if self.structuredOutput is not None:
            out["structuredOutput"] = self.structuredOutput
        if self.usage is not None:
            out["usage"] = self.usage
        if self.originalBytes is not None:
            out["originalBytes"] = self.originalBytes
        if self.adapter is not None:
            out["adapter"] = self.adapter
        if self.agent is not None:
            out["agent"] = self.agent.to_dict()
        return out

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ToolCallRecord":
        agent = value.get("agent")
        return cls(
            callId=value["callId"],
            name=value["name"],
            kind=value.get("kind", "model"),
            parentCallId=value.get("parentCallId"),
            status=value.get("status", "done"),
            isError=bool(value.get("isError", False)),
            error=value.get("error"),
            arguments=value.get("arguments") or {},
            output=value.get("output") or [],
            diagnostics=value.get("diagnostics") or [],
            startedAt=value.get("startedAt", 0),
            endedAt=value.get("endedAt"),
            durationMs=value.get("durationMs"),
            truncated=bool(value.get("truncated", False)),
            details=value.get("details"),
            structuredOutput=value.get("structuredOutput"),
            usage=value.get("usage"),
            originalBytes=value.get("originalBytes"),
            adapter=value.get("adapter"),
            agent=AgentIdentity(
                id=agent["id"],
                name=agent["name"],
                handoffFrom=agent.get("handoffFrom"),
                instructionsSummary=agent.get("instructionsSummary"),
            ) if isinstance(agent, dict) else None,
        )


@dataclass
class ToolCallPage:
    tools: list[dict[str, Any]]
    nextCursor: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"tools": self.tools, "nextCursor": self.nextCursor}


@dataclass
class ProgressSnapshot:
    seq: int
    submissionId: int
    state: str
    thinking: str
    text: str
    tools: list[dict[str, Any]]
    updatedAt: str
    pendingInputs: list[dict[str, Any]] | None = None
    usage: list[dict[str, Any]] | None = None
    reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "seq": self.seq,
            "submissionId": self.submissionId,
            "state": self.state,
            "thinking": self.thinking,
            "text": self.text,
            "tools": self.tools,
            "updatedAt": self.updatedAt,
        }
        if self.pendingInputs:
            out["pendingInputs"] = self.pendingInputs
        if self.usage:
            out["usage"] = self.usage
        if self.reason is not None:
            out["reason"] = self.reason
        return out


@dataclass
class SubmissionRecord:
    submissionId: int
    status: str
    answer: Any = None
    reason: str | None = None
    state: str | None = None
    pendingInputs: list[dict[str, Any]] | None = None
    usage: list[dict[str, Any]] | None = None
    config: dict[str, str] | None = None
    requestId: str | None = None
    aggregateId: str | None = None
    artifacts: list[dict[str, Any]] | None = None
    budgetCharge: dict[str, Any] | None = None
    model: dict[str, str] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "submissionId": self.submissionId,
            "status": self.status,
            "answer": self.answer,
        }
        if self.reason is not None:
            out["reason"] = self.reason
        # v2 §4.1: `state` and `pendingInputs` are only exposed for non-terminal submissions.
        if self.state is not None and self.status not in TERMINAL_STATUSES:
            out["state"] = self.state
        if self.pendingInputs and self.status not in TERMINAL_STATUSES:
            out["pendingInputs"] = self.pendingInputs
        if self.usage:
            out["usage"] = self.usage
        if self.config is not None:
            out["config"] = self.config
        if self.requestId is not None:
            out["requestId"] = self.requestId
        if self.aggregateId is not None:
            out["aggregateId"] = self.aggregateId
        if self.artifacts is not None:
            out["artifacts"] = self.artifacts
        if self.budgetCharge is not None:
            out["budgetCharge"] = self.budgetCharge
        if self.model is not None:
            out["model"] = self.model
        return out


class _SubmissionIdentityField(Enum):
    MISSING = 0


@dataclass
class SubmitRequest:
    requestId: str
    prompt: str
    aggregateId: str = DEFAULT_AGGREGATE_ID
    config: ConfigRef | None = None
    # Preserve raw JSON, including null, until an opted-in adapter checks admission.
    tenantId: Any = field(default=_SubmissionIdentityField.MISSING, repr=False)
    agentId: Any = field(default=_SubmissionIdentityField.MISSING, repr=False)
    # Ellipsis distinguishes an omitted budget from explicit JSON null.
    runBudget: Any = field(default=Ellipsis, repr=False)
    _raw_config: Any = field(default=Ellipsis, repr=False, kw_only=True)
    toolCallPolicy: Any = field(default=Ellipsis, repr=False, kw_only=True)
    # Preserve raw JSON until an adapter has deduplicated requestId.
    model: Any = field(default=Ellipsis, repr=False, kw_only=True)

    def reject_unsupported_tool_call_policy(self) -> None:
        if self.toolCallPolicy is not Ellipsis:
            raise HttpError(400, "toolCallPolicy is not supported")

    def validated_config(self) -> ConfigRef | None:
        """Resolve the config after requestId deduplication."""
        if self._raw_config is not Ellipsis:
            return parse_config_ref(self._raw_config)
        return self.config

    def validated_model(self) -> ModelRef | None:
        """Resolve the optional model after requestId deduplication."""
        if self.model is Ellipsis:
            return None
        if isinstance(self.model, ModelRef):
            return parse_model_ref(self.model.to_dict())
        return parse_model_ref(self.model)


@dataclass
class CancelRequest:
    reason: str | None = None


@dataclass
class CancelResult:
    state: str


@dataclass
class InputRequest:
    idempotencyKey: str
    kind: str
    payload: Any
    target: str | None = None

    def digest(self) -> str:
        return input_digest(self.target, self.kind, self.payload)


@dataclass
class InputResult:
    inputId: str
    createdSubmissionId: int | None = None


@dataclass
class Capabilities:
    harness: str
    features: dict[str, Any]
    protocolVersion: str = PROTOCOL_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "protocolVersion": self.protocolVersion,
            "harness": self.harness,
            "features": dict(self.features),
        }


# ---------------------------------------------------------------------------------------------
# Capabilities
# ---------------------------------------------------------------------------------------------

# Every key the v1 TCK requires in `features`. Unimplemented capabilities are honest
# `false`/`"none"` until an adapter overrides them.
V1_FEATURE_DEFAULTS: dict[str, Any] = {
    "toolCallArguments": "none",
    "toolCallDetails": "none",
    "toolCallOutput": "none",
    "nestedToolCalls": False,
    "toolCallHistory": False,
    "toolCallPagination": False,
    "toolCallFullOutput": "none",
    "thinking": False,
    "images": False,
    "usage": False,
    "cancel": False,
    "suspend": False,
    "durableResume": False,
}


def build_capabilities(
    harness: str,
    features: dict[str, Any] | None = None,
    *,
    protocol_version: str = PROTOCOL_VERSION,
) -> Capabilities:
    """Build a capabilities document with every required v1 key present.

    ``features`` is merged over :data:`V1_FEATURE_DEFAULTS`; optional v2 keys are
    included only when the adapter explicitly supplies them.
    """

    merged = dict(V1_FEATURE_DEFAULTS)
    if features:
        merged.update(features)
    return Capabilities(harness=harness, features=merged, protocolVersion=protocol_version)


# ---------------------------------------------------------------------------------------------
# Request validation (strict JSON bodies)
# ---------------------------------------------------------------------------------------------


def parse_submit_request(
    parsed: Any, *, defer_config_validation: bool = False,
    defer_tool_call_policy_validation: bool = False,
) -> SubmitRequest:
    if not is_plain_object(parsed):
        raise HttpError(400, "Invalid request body")
    request_id = parsed.get("requestId")
    prompt = parsed.get("prompt")
    if (
        not isinstance(request_id, str)
        or request_id.strip() == ""
        or utf16_len(request_id) > 200
        or not isinstance(prompt, str)
        or prompt.strip() == ""
    ):
        raise HttpError(400, "requestId (1–200 chars) and prompt are required")
    aggregate_id = parsed.get("aggregateId", DEFAULT_AGGREGATE_ID)
    if not is_valid_aggregate_id(aggregate_id):
        raise HttpError(400, "invalid aggregateId")
    raw_config = parsed.get("config", Ellipsis)
    config = (
        parse_config_ref(raw_config)
        if raw_config is not Ellipsis and not defer_config_validation
        else None
    )
    # Unknown top-level fields are ignored for v1 additive tolerance.
    request = SubmitRequest(
        requestId=request_id,
        prompt=prompt,
        aggregateId=aggregate_id,
        config=config,
        tenantId=parsed.get("tenantId", _SubmissionIdentityField.MISSING),
        agentId=parsed.get("agentId", _SubmissionIdentityField.MISSING),
        runBudget=parsed.get("runBudget", Ellipsis),
        _raw_config=raw_config if defer_config_validation else Ellipsis,
        toolCallPolicy=parsed.get("toolCallPolicy", Ellipsis),
        model=parsed.get("model", Ellipsis),
    )
    if not defer_tool_call_policy_validation:
        request.reject_unsupported_tool_call_policy()
    return request


def validate_submission_identity(request: SubmitRequest) -> tuple[str, str] | None:
    """Return the original (tenantId, agentId) after requestId deduplication."""

    tenant_id, agent_id = request.tenantId, request.agentId
    missing = _SubmissionIdentityField.MISSING
    if tenant_id is missing and agent_id is missing:
        return None
    if tenant_id is missing or agent_id is missing:
        raise HttpError(400, "tenantId and agentId must be provided together")
    tenant_error = "tenantId must be a non-blank string of at most 128 UTF-8 bytes"
    if not isinstance(tenant_id, str) or not _NON_WHITE_SPACE.search(tenant_id):
        raise HttpError(400, tenant_error)
    # Match Node's UTF-8 byte count for JSON strings containing escaped surrogates.
    utf16 = tenant_id.encode("utf-16-le", "surrogatepass")
    if utf8_len(utf16.decode("utf-16-le", "replace")) > 128:
        raise HttpError(400, tenant_error)
    if not isinstance(agent_id, str) or not _SUBMISSION_AGENT_ID_PATTERN.fullmatch(agent_id):
        raise HttpError(400, "agentId must be a UUID string")
    return tenant_id, agent_id


def parse_model_ref(value: Any) -> ModelRef:
    """Validate a v2 §7.6 ModelRef without normalizing its exact strings."""
    if not is_plain_object(value) or set(value) != {"provider", "id"}:
        raise HttpError(400, MODEL_SELECTION_ERROR_INVALID)
    fields: dict[str, str] = {}
    for name in ("provider", "id"):
        field_value = value.get(name)
        if not isinstance(field_value, str) or not field_value.strip():
            raise HttpError(400, MODEL_SELECTION_ERROR_INVALID)
        try:
            if utf8_len(field_value) > MODEL_REF_FIELD_MAX_BYTES:
                raise HttpError(400, MODEL_SELECTION_ERROR_INVALID)
        except UnicodeEncodeError:
            raise HttpError(400, MODEL_SELECTION_ERROR_INVALID) from None
        fields[name] = field_value
    return ModelRef(provider=fields["provider"], id=fields["id"])


def parse_config_ref(value: Any) -> ConfigRef:
    if not is_plain_object(value):
        raise HttpError(400, "config must be an object")
    for key in value:
        if key not in ("revisionId", "digest"):
            raise HttpError(400, f"Unknown config field: {key}")
    fields: dict[str, str] = {}
    for name in ("revisionId", "digest"):
        field_value = value.get(name)
        if not isinstance(field_value, str) or field_value.strip() == "":
            raise HttpError(400, f"config.{name} must be a non-empty string")
        try:
            length = utf16_len(field_value)
        except UnicodeEncodeError:
            raise HttpError(400, f"config.{name} must be valid Unicode") from None
        if length > CONFIG_REF_FIELD_MAX_CHARS:
            raise HttpError(
                400,
                f"config.{name} must be at most {CONFIG_REF_FIELD_MAX_CHARS} characters",
            )
        fields[name] = field_value
    return ConfigRef(revisionId=fields["revisionId"], digest=fields["digest"])


def parse_cancel_request(text: str) -> CancelRequest:
    if text == "":
        return CancelRequest()
    try:
        parsed = json_loads_strict(text)
    except (ValueError, TypeError):
        raise HttpError(400, "Invalid JSON") from None
    if not is_plain_object(parsed):
        raise HttpError(400, "Invalid cancel request")
    for key in parsed:
        if key != "reason":
            raise HttpError(400, f"Unknown field: {key}")
    if "reason" not in parsed:
        return CancelRequest()
    reason = parsed["reason"]
    if not isinstance(reason, str):
        raise HttpError(400, "reason must be a string")
    if code_point_len(reason) > CANCEL_REASON_MAX_CHARS:
        raise HttpError(
            400,
            f"reason must be at most {CANCEL_REASON_MAX_CHARS} characters",
        )
    return CancelRequest(reason=reason)


def validate_result_usage(usage: Any) -> list[dict[str, Any]]:
    if not isinstance(usage, list):
        raise HttpError(400, "payload.usage must be an array")
    normalized: list[dict[str, Any]] = []
    for index, item in enumerate(usage):
        context = f"payload.usage[{index}]"
        if not is_plain_object(item):
            raise HttpError(400, f"{context} must be an object")
        for key in item:
            if key not in _RUN_USAGE_FIELDS:
                raise HttpError(400, f"Unknown {context} field: {key}")
        if not isinstance(item.get("model"), str):
            raise HttpError(400, f"{context}.model must be a string")
        for field_name in ("inputTokens", "outputTokens"):
            if not is_non_negative_number(item.get(field_name)):
                raise HttpError(
                    400,
                    f"{context}.{field_name} must be a non-negative number",
                )
        for field_name in ("cachedInputTokens", "reasoningTokens", "requests"):
            if field_name in item and not is_non_negative_number(item[field_name]):
                raise HttpError(
                    400,
                    f"{context}.{field_name} must be a non-negative number",
                )
        entry: dict[str, Any] = {
            "model": item["model"],
            "inputTokens": item["inputTokens"],
            "outputTokens": item["outputTokens"],
        }
        for field_name in ("cachedInputTokens", "reasoningTokens", "requests"):
            if field_name in item:
                entry[field_name] = item[field_name]
        normalized.append(entry)
    return normalized


def validate_artifacts(
    value: Any,
    context: str = "artifacts",
    *,
    allow_unknown_fields: bool = False,
) -> tuple[Optional[list[dict[str, Any]]], Optional[str]]:
    """Validate §7.2 artifact references. Returns ``(refs, error)``."""

    if not isinstance(value, list):
        return None, f"{context} must be an array"
    if len(value) > ARTIFACTS_MAX_ITEMS:
        return None, f"{context} must contain at most {ARTIFACTS_MAX_ITEMS} items"
    artifacts: list[dict[str, Any]] = []
    for index, item in enumerate(value):
        path = f"{context}[{index}]"
        if not is_plain_object(item):
            return None, f"{path} must be an object"
        if not allow_unknown_fields:
            for key in item:
                if key not in _ARTIFACT_FIELDS:
                    return None, f"Unknown {path} field: {key}"
        uri = item.get("uri")
        if not isinstance(uri, str) or uri == "":
            return None, f"{path}.uri must be a non-empty string"
        for field_name in ("mediaType", "name", "digest"):
            if (
                field_name in item
                and not isinstance(item[field_name], str)
                and not allow_unknown_fields
            ):
                return None, f"{path}.{field_name} must be a string"
        if (
            "size" in item
            and not is_non_negative_number(item["size"])
            and not allow_unknown_fields
        ):
            return None, f"{path}.size must be a non-negative number"
        ref: dict[str, Any] = {"uri": uri}
        for field_name in ("mediaType", "name", "digest"):
            if isinstance(item.get(field_name), str):
                ref[field_name] = item[field_name]
        if is_non_negative_number(item.get("size")):
            ref["size"] = item["size"]
        try:
            serialized = json_dumps_compact(ref)
        except (ValueError, TypeError):
            return None, f"{path} must be JSON-serializable"
        if utf8_len(serialized) > ARTIFACT_REF_MAX_BYTES:
            return None, f"{path} exceeds {ARTIFACT_REF_MAX_BYTES} bytes when serialized"
        artifacts.append(ref)
    return artifacts, None


def normalize_call_agent_arguments(
    arguments: Any,
) -> tuple[Optional[dict[str, Any]], Optional[str]]:
    """Validate/normalize ``call_agent`` arguments per §4.5/§7.2.

    Extra item fields inside ``arguments.artifacts`` are dropped rather than failing
    the tool call; other fixed-schema bounds are checked by the adapter/tool layer.
    """

    if not is_plain_object(arguments) or "artifacts" not in arguments:
        return None, None
    checked, error = validate_artifacts(
        arguments["artifacts"],
        "artifacts",
        allow_unknown_fields=True,
    )
    if error is not None:
        return None, error
    normalized = dict(arguments)
    normalized["artifacts"] = checked or []
    return normalized, None


def validate_budget_settlement(value: Any) -> dict[str, int]:
    if not is_plain_object(value):
        raise HttpError(400, "payload.budgetSettlement must be an object")
    out: dict[str, int] = {}
    for key in value:
        if key not in ("chargedTokens", "chargedCostNanoUsd"):
            raise HttpError(400, f"Unknown budgetSettlement field: {key}")
        amount = value[key]
        if type(amount) is not int or amount < 0 or amount > _MAX_SAFE_INTEGER:
            raise HttpError(400, f"budgetSettlement.{key} must be a non-negative safe integer")
        out[key] = amount
    return out


def validate_input_payload(
    kind: str, payload: Any, *, allow_budget_settlement: bool = False,
) -> Any:
    """Validate one §4.2/§6 ``payload`` by kind and return the normalized payload."""

    if kind == "custom":
        return payload
    if not is_plain_object(payload):
        raise HttpError(400, f"payload for {kind} must be an object")

    def reject_unknown(allowed: tuple[str, ...]) -> None:
        for key in payload:
            if key not in allowed:
                raise HttpError(400, f"Unknown payload field: {key}")

    if kind == "approve":
        reject_unknown(("arguments",))
        if "arguments" in payload and not is_plain_object(payload["arguments"]):
            raise HttpError(400, "payload.arguments must be an object")
        return dict(payload)
    if kind == "reject":
        reject_unknown(("reason",))
        if "reason" in payload and not isinstance(payload["reason"], str):
            raise HttpError(400, "payload.reason must be a string")
        return dict(payload)
    if kind == "message":
        reject_unknown(("text", "mode"))
        if not is_non_empty_string(payload.get("text")):
            raise HttpError(400, "payload.text must be a non-empty string")
        normalized = dict(payload)
        if "mode" in payload:
            if payload["mode"] not in INPUT_MESSAGE_MODES:
                raise HttpError(400, "payload.mode must be one of steer, followUp, reject")
        else:
            # §4.2/§6: omitted mode normalizes to "followUp" before computing the digest.
            normalized["mode"] = "followUp"
        return normalized
    if kind == "result":
        reject_unknown(("output", "usage", "artifacts", *(
            ("budgetSettlement",) if allow_budget_settlement else ()
        )))
        if "output" not in payload:
            raise HttpError(400, "payload.output is required")
        normalized = dict(payload)
        if "usage" in payload:
            normalized["usage"] = validate_result_usage(payload["usage"])
        if "artifacts" in payload:
            checked, error = validate_artifacts(payload["artifacts"], "payload.artifacts")
            if error is not None:
                raise HttpError(400, error)
            normalized["artifacts"] = checked or []
        if "budgetSettlement" in payload:
            normalized["budgetSettlement"] = validate_budget_settlement(payload["budgetSettlement"])
        return normalized
    if kind == "error":
        reject_unknown(("code", "message", *(
            ("budgetSettlement",) if allow_budget_settlement else ()
        )))
        if not is_non_empty_string(payload.get("code")):
            raise HttpError(400, "payload.code must be a non-empty string")
        if not isinstance(payload.get("message"), str):
            raise HttpError(400, "payload.message must be a string")
        normalized = dict(payload)
        if "budgetSettlement" in payload:
            normalized["budgetSettlement"] = validate_budget_settlement(payload["budgetSettlement"])
        return normalized
    raise HttpError(400, "Invalid input kind")


def parse_input_request(parsed: Any, *, allow_budget_settlement: bool = False) -> InputRequest:
    """Validate a §4.2 ``/input`` body (already parsed JSON) and normalize it."""

    if not is_plain_object(parsed):
        raise HttpError(400, "Invalid input request")
    for key in parsed:
        if key not in ("idempotencyKey", "kind", "target", "payload"):
            raise HttpError(400, f"Unknown input request field: {key}")

    idempotency_key = parsed.get("idempotencyKey")
    if not is_non_empty_string(idempotency_key) or idempotency_key.strip() == "":
        raise HttpError(400, "idempotencyKey must be a non-empty string")
    if code_point_len(idempotency_key) > IDEMPOTENCY_KEY_MAX_CHARS:
        raise HttpError(
            400,
            f"idempotencyKey must be at most {IDEMPOTENCY_KEY_MAX_CHARS} characters",
        )
    kind = parsed.get("kind")
    if not isinstance(kind, str) or kind not in INPUT_KINDS:
        raise HttpError(400, "Invalid input kind")

    target_required = kind != "message"
    target: str | None = None
    if "target" in parsed:
        if not is_non_empty_string(parsed["target"]):
            raise HttpError(400, "target must be a non-empty string")
        target = parsed["target"]
    elif target_required:
        raise HttpError(400, f"target is required for kind {kind}")

    if "payload" not in parsed:
        raise HttpError(400, "payload is required")
    payload = validate_input_payload(kind, parsed["payload"], allow_budget_settlement=allow_budget_settlement)
    try:
        serialized = json_dumps_compact(payload)
    except (ValueError, TypeError):
        raise HttpError(400, "payload is required") from None
    if utf8_len(serialized) > INPUT_PAYLOAD_MAX_BYTES:
        raise HttpError(413, "payload exceeds 256 KiB")

    return InputRequest(
        idempotencyKey=idempotency_key,
        kind=kind,
        target=target,
        payload=payload,
    )


# ---------------------------------------------------------------------------------------------
# Retained ToolCallRecord bounding (v1)
# ---------------------------------------------------------------------------------------------


def _slice_utf8(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    low = 0
    high = len(text)
    while low < high:
        mid = (low + high + 1) // 2
        if len(text[:mid].encode("utf-8")) <= max_bytes:
            low = mid
        else:
            high = mid - 1
    return text[:low]


def _bound_protocol_json(value: Any, max_bytes: int) -> tuple[Any, int, bool]:
    serialized = json_dumps_compact(value)
    size = utf8_len(serialized)
    if size <= max_bytes:
        return value, size, False
    if isinstance(value, str):
        bounded = _slice_utf8(value, max(0, max_bytes - 2))
        return bounded, utf8_len(json_dumps_compact(bounded)), True
    if value is None:
        return value, 4, False
    if isinstance(value, bool):
        return value, size, False
    if isinstance(value, (int, float)):
        return value, size, False
    if isinstance(value, list):
        out: list[Any] = []
        total = 2
        for item in value:
            overhead = 1 if out else 0
            if total + overhead + 4 > max_bytes:
                return out, total, True
            bounded, bounded_bytes, truncated = _bound_protocol_json(
                item, max_bytes - total - overhead
            )
            out.append(bounded)
            total += overhead + bounded_bytes
            if truncated:
                return out, total, True
        return out, total, False
    if isinstance(value, dict):
        out_obj: dict[str, Any] = {}
        total = 2
        truncated = False
        for key, item in value.items():
            key_cost = utf8_len(json_dumps_compact(str(key))) + 1
            overhead = (1 if out_obj else 0) + key_cost
            if total + overhead + 4 > max_bytes:
                truncated = True
                break
            bounded, bounded_bytes, item_truncated = _bound_protocol_json(
                item, max_bytes - total - overhead
            )
            out_obj[key] = bounded
            total += overhead + bounded_bytes
            if item_truncated:
                truncated = True
                break
        return out_obj, total, truncated
    return value, size, False


def _normalize_diagnostic(
    value: Any,
) -> tuple[dict[str, Any] | None, bool]:
    if isinstance(value, ToolCallDiagnostic):
        severity = value.severity
        message: Any = value.message
        code: Any = value.code
    elif isinstance(value, dict):
        severity = value.get("severity")
        message = value.get("message")
        code = value.get("code")
    else:
        return None, False
    if severity not in ("info", "warn", "error"):
        return None, False
    raw_message = message if isinstance(message, str) else str(message if message is not None else "")
    truncated = utf8_len(raw_message) > MAX_TOOL_DIAGNOSTIC_CHARS
    normalized_message = _slice_utf8(raw_message, MAX_TOOL_DIAGNOSTIC_CHARS)
    diagnostic: dict[str, Any] = {
        "severity": severity,
        "message": normalized_message,
    }
    if isinstance(code, str) and code != "":
        truncated = truncated or utf8_len(code) > MAX_TOOL_DIAGNOSTIC_CHARS
        diagnostic["code"] = _slice_utf8(code, MAX_TOOL_DIAGNOSTIC_CHARS)
    return diagnostic, truncated


def bound_tool_record(
    record: ToolCallRecord | dict[str, Any],
) -> ToolCallRecord | dict[str, Any]:
    """Bound one retained tool record to the v1 per-field and 64 KiB total budgets.

    Mirrors ``boundToolCallRecord`` in ``runtime/src/tool-audit.ts``: sets
    ``truncated`` when anything was cut and ``originalBytes`` to the pre-bound
    serialized size. Accepts a :class:`ToolCallRecord` or wire dict and returns the
    same shape.
    """

    as_dict = isinstance(record, dict)
    source = ToolCallRecord.from_dict(record) if as_dict else record
    original = utf8_len(json_dumps_compact(source.to_dict()))
    truncated = False

    def bound_json(value: Any, max_bytes: int) -> Any:
        nonlocal truncated
        if value is None:
            return None
        bounded, _, was_truncated = _bound_protocol_json(value, max_bytes)
        if was_truncated:
            truncated = True
        return bounded

    agent = source.agent
    bounded_agent: AgentIdentity | None = None
    if agent is not None:
        if (
            not isinstance(agent.id, str)
            or agent.id.strip() == ""
            or not isinstance(agent.name, str)
            or agent.name.strip() == ""
        ):
            truncated = True
        else:
            handoff_from = agent.handoffFrom
            if handoff_from is not None and not isinstance(handoff_from, str):
                handoff_from = None
                truncated = True
            summary = agent.instructionsSummary
            if summary is not None:
                if not isinstance(summary, str):
                    summary = None
                    truncated = True
                else:
                    chars = list(summary)
                    if len(chars) > AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS:
                        summary = "".join(chars[: AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS - 1]) + "…"
                        truncated = True
            bounded_agent = AgentIdentity(
                id=agent.id,
                name=agent.name,
                handoffFrom=handoff_from,
                instructionsSummary=summary,
            )

    diagnostics: list[dict[str, Any]] = []
    for item in source.diagnostics or []:
        if len(diagnostics) >= MAX_TOOL_DIAGNOSTICS:
            truncated = True
            break
        normalized, was_truncated = _normalize_diagnostic(item)
        if normalized is None:
            continue
        if was_truncated:
            truncated = True
        diagnostics.append(normalized)

    error = source.error
    if error is None or error == "":
        normalized_error: str | None = None
    else:
        single = re.sub(r"\s+", " ", str(error)).strip()
        if len(single) > MAX_TOOL_ERROR_CHARS:
            single = single[:MAX_TOOL_ERROR_CHARS]
            truncated = True
        normalized_error = single if single != "" else None

    arguments = bound_json(source.arguments if source.arguments is not None else {}, MAX_TOOL_ARGUMENTS_BYTES)
    if not isinstance(arguments, dict):
        arguments = {}
    output = bound_json(source.output if source.output is not None else [], MAX_TOOL_OUTPUT_BYTES)
    if not isinstance(output, list):
        output = []
    details = bound_json(source.details, MAX_TOOL_DETAILS_BYTES)
    structured = bound_json(source.structuredOutput, MAX_TOOL_STRUCTURED_BYTES)
    usage = bound_json(source.usage, MAX_TOOL_USAGE_BYTES)
    if usage is not None and not isinstance(usage, dict):
        usage = None

    bounded = ToolCallRecord(
        callId=source.callId,
        name=source.name,
        kind=source.kind,
        parentCallId=source.parentCallId,
        status=source.status,
        isError=source.isError,
        error=normalized_error,
        arguments=arguments,
        output=output,
        diagnostics=diagnostics,
        startedAt=source.startedAt,
        endedAt=source.endedAt,
        durationMs=source.durationMs,
        truncated=False,
        details=details,
        structuredOutput=structured,
        usage=usage,
        originalBytes=source.originalBytes,
        adapter=source.adapter,
        agent=bounded_agent,
    )

    def size() -> int:
        return utf8_len(json_dumps_compact(bounded.to_dict()))

    steps: list[Callable[[], None]] = [
        lambda: setattr(bounded, "structuredOutput", None),
        lambda: setattr(bounded, "usage", None),
        lambda: setattr(bounded, "details", bound_json(bounded.details, 8 * 1024)),
        lambda: setattr(bounded, "output", bound_json(bounded.output, 8 * 1024)),
        lambda: setattr(bounded, "diagnostics", bounded.diagnostics[:8]),
        lambda: setattr(bounded, "details", None),
        lambda: setattr(bounded, "output", []),
        lambda: setattr(bounded, "diagnostics", []),
    ]
    for step in steps:
        if size() <= MAX_TOOL_RECORD_BYTES:
            break
        step()
        truncated = True

    final_truncated = bool(truncated or source.truncated)
    bounded.truncated = final_truncated
    if final_truncated:
        if source.originalBytes is not None:
            bounded.originalBytes = source.originalBytes
        else:
            bounded.originalBytes = original
    if as_dict:
        return bounded.to_dict()
    return bounded


# ---------------------------------------------------------------------------------------------
# Tool history pagination cursor
# ---------------------------------------------------------------------------------------------


def encode_tool_cursor(
    started_at: int | None,
    call_id: str,
    index: int | None = None,
) -> str:
    payload: dict[str, Any] = {"v": 1, "startedAt": started_at, "callId": call_id}
    if index is not None:
        payload["index"] = index
    encoded = base64.urlsafe_b64encode(
        json_dumps_compact(payload).encode("utf-8")
    ).decode("ascii")
    return encoded.rstrip("=")


def decode_tool_cursor(cursor: str) -> Optional[dict[str, Any]]:
    if not isinstance(cursor, str) or cursor == "":
        return None
    if re.fullmatch(r"[A-Za-z0-9_-]+", cursor) is None:
        return None
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        parsed = json_loads_strict(raw.decode("utf-8"))
    except (ValueError, TypeError, UnicodeDecodeError, binascii.Error):
        return None
    if not is_plain_object(parsed) or parsed.get("v") != 1:
        return None
    started_at = parsed.get("startedAt")
    call_id = parsed.get("callId")
    if started_at is not None and (
        not isinstance(started_at, int) or isinstance(started_at, bool)
    ):
        return None
    if not is_non_empty_string(call_id):
        return None
    decoded: dict[str, Any] = {"startedAt": started_at, "callId": call_id}
    if "index" in parsed:
        index = parsed["index"]
        if not isinstance(index, int) or isinstance(index, bool) or index < 0:
            return None
        decoded["index"] = index
    return decoded


def _has_started_at(record: dict[str, Any]) -> bool:
    started_at = record.get("startedAt")
    return isinstance(started_at, int) and not isinstance(started_at, bool)


def _tool_sort_key(index: int, record: dict[str, Any]) -> tuple[int, int, str, int]:
    if _has_started_at(record):
        return (0, int(record["startedAt"]), str(record.get("callId", "")), index)
    # v1: records without startedAt sort last by write order.
    return (1, 0, "", index)


def _tool_legacy_key(record: dict[str, Any]) -> tuple[int, int, str]:
    call_id = str(record.get("callId", ""))
    if _has_started_at(record):
        return (0, int(record["startedAt"]), call_id)
    return (1, 0, call_id)


def paginate_tool_records(
    records: list[dict[str, Any]],
    limit: int,
    cursor: str | None = None,
) -> ToolCallPage:
    """Stable keyset pagination ordered by ``startedAt``.

    Records with ``startedAt`` sort ascending; ties break by ``callId`` and then by
    write order. Records missing ``startedAt`` sort last in write order. The cursor
    includes the write-order index so duplicate ``(startedAt, callId)`` keys never
    repeat or skip rows. Cursors without an index remain accepted for compatibility.
    """

    if not isinstance(limit, int) or isinstance(limit, bool) or limit < MIN_TOOL_PAGE_LIMIT or limit > MAX_TOOL_PAGE_LIMIT:
        raise HttpError(
            400,
            f"limit must be an integer between {MIN_TOOL_PAGE_LIMIT} and {MAX_TOOL_PAGE_LIMIT}",
        )
    indexed = list(enumerate(records))
    indexed.sort(key=lambda pair: _tool_sort_key(pair[0], pair[1]))
    if cursor is not None:
        decoded = decode_tool_cursor(cursor)
        if decoded is None:
            raise HttpError(400, "invalid cursor")
        if "index" in decoded:
            cursor_key = _tool_sort_key(
                decoded["index"],
                {
                    "startedAt": decoded["startedAt"],
                    "callId": decoded["callId"],
                },
            )
            indexed = [
                pair for pair in indexed if _tool_sort_key(pair[0], pair[1]) > cursor_key
            ]
        else:
            cursor_key = (
                (0, decoded["startedAt"], decoded["callId"])
                if decoded["startedAt"] is not None
                else (1, 0, decoded["callId"])
            )
            indexed = [
                pair for pair in indexed if _tool_legacy_key(pair[1]) > cursor_key
            ]
    page_pairs = indexed[:limit]
    remaining = len(indexed) > limit
    page = [pair[1] for pair in page_pairs]
    next_cursor = None
    if remaining and page_pairs:
        last_index, last = page_pairs[-1]
        next_cursor = encode_tool_cursor(
            int(last["startedAt"]) if _has_started_at(last) else None,
            str(last.get("callId", "")),
            last_index,
        )
    return ToolCallPage(tools=page, nextCursor=next_cursor)


def run_state_for(pending_count: int, tools: list[dict[str, Any]]) -> str:
    """v2 §4.1: interrupted iff there is pending input and no executing tool."""

    if pending_count > 0:
        executing = any(
            tool.get("status") in ("pending", "running") for tool in tools
        )
        return "running" if executing else "interrupted"
    return "running"
