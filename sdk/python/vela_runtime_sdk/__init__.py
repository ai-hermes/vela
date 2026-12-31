"""Vela Runtime Protocol v1/v2 adapter SDK.

The package is standard-library only. It exposes:

- :mod:`vela_runtime_sdk.protocol` — neutral wire shapes, bounds and validation helpers.
- :mod:`vela_runtime_sdk.adapter` — the pluggable ``HarnessAdapter`` seam.
- :mod:`vela_runtime_sdk.envelope` — the HTTP/SSE protocol envelope.
- :mod:`vela_runtime_sdk.pricing` — run-budget pricing snapshot verification.
- :mod:`vela_runtime_sdk.store` — thread-safe in-memory and file-backed state stores.
- :mod:`vela_runtime_sdk.reference` — a small deterministic reference adapter.
"""

from .adapter import (
    ArtifactContent,
    AdapterHealth,
    CancelResult,
    HarnessAdapter,
    InputResult,
    SubmissionAdmission,
)
from .envelope import RuntimeServer
from .errors import (
    AdapterBusyError,
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
    map_adapter_error,
)
from .pricing import load_pricing_snapshot, lookup_price, validate_pricing_ref
from .protocol import (
    DEFAULT_AGGREGATE_ID,
    PROTOCOL_VERSION,
    AgentIdentity,
    ArtifactRef,
    CancelRequest,
    Capabilities,
    ConfigRef,
    InputRequest,
    PendingInput,
    ProgressSnapshot,
    RunUsage,
    SubmitRequest,
    SubmissionRecord,
    ToolCallDiagnostic,
    ToolCallPage,
    ToolCallRecord,
    build_capabilities,
)
from .reference import ReferenceAdapter, ReferenceToolCall, ReferenceTurn
from .store import FileStateStore, MemoryStateStore, StateStore

__all__ = [
    "AdapterBusyError",
    "AdapterHealth",
    "AdapterNotFoundError",
    "AdapterUnsupportedError",
    "ArtifactContent",
    "AgentIdentity",
    "ArtifactRef",
    "CancelRequest",
    "CancelResult",
    "Capabilities",
    "ConfigRef",
    "DEFAULT_AGGREGATE_ID",
    "FileStateStore",
    "HarnessAdapter",
    "HttpError",
    "InputRequest",
    "InputResult",
    "MemoryStateStore",
    "PROTOCOL_VERSION",
    "PendingInput",
    "ProgressSnapshot",
    "ReferenceAdapter",
    "ReferenceToolCall",
    "ReferenceTurn",
    "RunUsage",
    "RuntimeServer",
    "StateStore",
    "SubmissionAdmission",
    "SubmissionRecord",
    "SubmitRequest",
    "ToolCallDiagnostic",
    "ToolCallPage",
    "ToolCallRecord",
    "build_capabilities",
    "load_pricing_snapshot",
    "lookup_price",
    "map_adapter_error",
    "validate_pricing_ref",
]

__version__ = "0.1.0"
