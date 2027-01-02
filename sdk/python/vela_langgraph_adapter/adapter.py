"""LangGraph-backed Vela Runtime Protocol v1/v2 adapter.

The adapter owns admission, status, progress, retained tool history, cooperative
cancel, durable pending/input and sleep/wake. LangGraph supplies the agent loop
and ``interrupt()``/``Command(resume=...)``; its checkpointer is backed by the
SDK :class:`StateStore`, so pending/interrupted runs survive process restarts.
"""

from __future__ import annotations

import base64
import json
import logging
import re
import threading
import time
from copy import deepcopy
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Mapping

from langchain_core.messages import HumanMessage
from langgraph.errors import GraphInterrupt
from langgraph.types import Command

from vela_runtime_sdk.adapter import (
    ArtifactContent,
    AdapterHealth,
    HarnessAdapter,
    SubmissionAdmission,
)
from vela_runtime_sdk.errors import (
    AdapterBusyError,
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
)
from vela_runtime_sdk.pricing import PricingRef, load_pricing_snapshot, validate_pricing_ref
from vela_runtime_sdk.protocol import (
    TERMINAL_STATUSES,
    CancelRequest,
    CancelResult,
    Capabilities,
    InputRequest,
    InputResult,
    MODEL_SELECTION_ERROR_UNAVAILABLE,
    ModelRef,
    PendingInput,
    ProgressSnapshot,
    SubmitRequest,
    SubmissionRecord,
    ToolCallPage,
    ToolCallRecord,
    bound_pending_summary,
    bound_tool_record,
    build_capabilities,
    json_dumps_compact,
    paginate_tool_records,
    run_state_for,
    stable_stringify,
    validate_submission_identity,
)
from vela_runtime_sdk.store import FileStateStore, MemoryStateStore, StateStore
from vela_runtime_sdk.tool_call_policy import ToolCallPolicy

from .checkpoint import StateStoreCheckpointSaver
from .config import HARNESS_LABEL, LangGraphConfig
from .run_budget_gate import ModelCallBlocked, RunBudgetGate
from .graph import MAX_AUTOMATIC_RERUNS, RunCancelled, RunShutdown, build_agent_graph, saved_tool_plan
from .artifacts import ArtifactPublisher
from .submission_config import CONFIG_APPLICATION_VERSION, config_system_texts, load_config_snapshot
from .tool_context import has_tool_runtime_identity, make_tool_context
from .tool_policy import MCP_NAME, PROVIDER_NAME, InvalidToolPolicy, ToolPolicy, resolve_tool_policy
from .tools import (
    McpTool,
    PUBLISH_ARTIFACT_TOOL_NAME,
    ToolExecutionResult,
    build_tool_definitions,
    cap_tool_output,
    tool_recovery_policy,
)

logger = logging.getLogger("vela_langgraph_adapter")

_CLOSE_JOIN_TIMEOUT_SECONDS = 3.0
_ERROR_DETAIL_MAX_CHARS = 300
_SECRET_PATTERNS = (
    (re.compile(r"(?i)(authorization|api[-_]?key|token|secret|password|credential)\s*[:=]\s*[^\s,;]+"), r"\1=[REDACTED]"),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*"), "Bearer [REDACTED]"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{8,}\b"), "[REDACTED]"),
)


def _safe_error_detail(error: BaseException) -> str:
    """Bounded, redacted error summary that is safe for logs (no secrets/payloads)."""

    name = type(error).__name__
    text = str(error).replace("\r", " ").replace("\n", " ")
    for pattern, replacement in _SECRET_PATTERNS:
        text = pattern.sub(replacement, text)
    text = " ".join(text.split())
    if not text:
        return name
    prefix = f"{name}: "
    remaining = max(0, _ERROR_DETAIL_MAX_CHARS - len(prefix))
    if len(text) > remaining:
        text = text[: max(0, remaining - 3)] + "..."
    return prefix + text

_SUBMISSIONS_NS = "submissions"
_REQUESTS_NS = "requests"
_TOOLS_NS = "tools"
_TOOL_EXECUTIONS_NS = "tool_executions"
_META_NS = "meta"
_NEXT_ID_KEY = "nextSubmissionId"
_PRICING_UNAVAILABLE = "budget pricing snapshot unavailable"


class CheckpointPhase(str, Enum):
    RUNNING = "running"
    WAITING = "waiting"
    READY_TO_RESUME = "ready_to_resume"
    RESUMING = "resuming"
    CLOSED = "closed"
    DONE = "done"


class ToolExecutionInterrupted(Exception):
    code = "interrupted"


class StaleGraphRun(Exception):
    """A saved graph lacks work the adapter can safely resume."""


class BudgetExhausted(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class BudgetError(Exception):
    """A provider error was settled at full reservation; the run ends as an error."""


MAX_BUDGET_RETRY_ATTEMPTS = 2


class BudgetRetry(Exception):
    """A real connection loss; recover on the next open/retry (bounded)."""


def _now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _request_index(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "submissionId": record["submissionId"],
        "requestId": record["requestId"],
        "digest": stable_stringify(
            {"prompt": record["prompt"], "aggregateId": record["aggregateId"]}
        ),
    }


class _Run:
    def __init__(
        self,
        submission_id: int,
        prompt: str,
        request_id: str | None = None,
        aggregate_id: str | None = None,
    ) -> None:
        self.submission_id = submission_id
        self.prompt = prompt
        self.request_id = request_id
        self.aggregate_id = aggregate_id
        self.seq = 0
        self.text = ""
        self.thinking = ""
        self.tools: dict[str, dict[str, Any]] = {}
        self.executing = False
        self.ended = False
        self.cancel_requested = False
        self.shutdown_requested = False
        self.cancel_event = threading.Event()
        self.thread: threading.Thread | None = None


class LangGraphAdapter(HarnessAdapter):
    """Real LangGraph agent adapter implementing the SDK ``HarnessAdapter`` seam."""

    defer_config_validation = True
    defer_tool_call_policy_validation = True
    defer_model_validation = True

    def __init__(
        self,
        *,
        config: LangGraphConfig | None = None,
        store: StateStore | None = None,
        env: Mapping[str, str] | None = None,
        harness_id: str | None = None,
        harness_label: str | None = None,
        mcp_tools: tuple[McpTool, ...] = (),
    ) -> None:
        self._config = config or LangGraphConfig.from_env(env, harness_id=harness_id)
        if store is None:
            if self._config.state_dir is not None:
                store = FileStateStore(self._config.state_dir)
            else:
                store = MemoryStateStore()
        self._store = store
        self._durable_resume = not isinstance(store, MemoryStateStore)
        self._harness_label = harness_label or self._config.harness_label or HARNESS_LABEL
        self._harness_id = self._config.harness_id
        self._pending_enabled = self._config.durable_pending
        self._tool_definitions = build_tool_definitions(self._pending_enabled)
        names = [item["function"]["name"] for item in self._tool_definitions]
        self._tool_registry = {name: name for name in names}
        reserved = {item["function"]["name"] for item in build_tool_definitions(True)}
        self._mcp_tools: dict[str, McpTool] = {}
        for tool in mcp_tools:
            if (
                not PROVIDER_NAME.fullmatch(tool.name) or len(tool.name) > 64
                or not MCP_NAME.fullmatch(tool.canonical) or len(tool.canonical) > 128
                or tool.name in reserved or tool.canonical in self._tool_registry.values()
                or not callable(tool.execute)
            ):
                raise ValueError("invalid or ambiguous MCP tool registration")
            reserved.add(tool.name)
            self._tool_registry[tool.name] = tool.canonical
            self._tool_definitions.append(deepcopy(tool.definition()))
            self._mcp_tools[tool.name] = tool
        self._state = "closed"
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._runs: dict[int, _Run] = {}
        self._saver: StateStoreCheckpointSaver | None = None
        self._artifact_publisher: ArtifactPublisher | None = None
        self._last_ts = 0
        self._warned_identity_mismatch = False
        self._retention_stop = threading.Event()
        self._retention_thread: threading.Thread | None = None

    # ------------------------------------------------------------------
    # Lifecycle / capabilities
    # ------------------------------------------------------------------

    @property
    def harness_id(self) -> str:
        return self._harness_id

    def capabilities(self) -> Capabilities:
        features: dict[str, Any] = {
            "toolCallArguments": "live+history",
            "toolCallDetails": "live+history",
            "toolCallOutput": "live+history",
            "nestedToolCalls": False,
            "toolCallHistory": True,
            "toolCallPagination": True,
            "toolCallFullOutput": "none",
            "thinking": False,
            "images": False,
            "usage": True,
            "cancel": "cooperative",
            "suspend": True,
            "durableResume": self._durable_resume,
            "runUsage": "final",
            "configRevision": self._config.config_revision_mode,
            "submissionIdentity": self._durable_resume,
            "artifacts": True,
            # Recovery is part of §7.6; memory-only runs do not declare it.
            "modelSelection": self._durable_resume,
        }
        if self._pending_enabled:
            features["approvals"] = "live+decisions"
            features["subagentCalls"] = True
            features["eventWaits"] = True
        return build_capabilities(self._harness_label, features)

    def open(self) -> AdapterHealth:
        with self._lock:
            if self._state == "closed":
                self._config.workspace_root.mkdir(parents=True, exist_ok=True)
                self._artifact_publisher = ArtifactPublisher(self._config, self._store)
                self._saver = StateStoreCheckpointSaver(self._store)
                submissions = self._recover_admission_index_locked()
                self._state = "ready"
                self._restore_nonterminal_locked(submissions)
                self._start_artifact_retention_locked()
            return self._health_locked()

    def close(self) -> None:
        threads: list[threading.Thread] = []
        with self._lock:
            retention_thread = self._stop_artifact_retention_locked()
            self._state = "closed"
            if retention_thread is not None and retention_thread is not threading.current_thread():
                threads.append(retention_thread)
            for run in list(self._runs.values()):
                if run.ended:
                    continue
                if not run.cancel_requested:
                    run.shutdown_requested = True
                run.cancel_event.set()
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                unresolved = self._unresolved_entries(checkpoint)
                if run.executing and not unresolved and not run.cancel_requested:
                    record = self._load_submission_locked(run.submission_id)
                    if record is not None and record.get("status") not in TERMINAL_STATUSES:
                        record["status"] = "unanswered"
                        record["answer"] = None
                        record["reason"] = "shutdown"
                        self._save_submission_locked(run.submission_id, record)
                    if checkpoint is not None:
                        checkpoint["phase"] = CheckpointPhase.CLOSED
                        self._save_checkpoint_locked(run.submission_id, checkpoint)
                    run.ended = True
                    run.executing = False
                if run.thread is not None:
                    threads.append(run.thread)
                self._condition.notify_all()
        deadline = time.monotonic() + _CLOSE_JOIN_TIMEOUT_SECONDS
        for thread in threads:
            if not thread.is_alive() or thread is threading.current_thread():
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(timeout=remaining)

    def health(self) -> AdapterHealth:
        with self._lock:
            return self._health_locked()

    def _health_locked(self) -> AdapterHealth:
        return AdapterHealth(state=self._state, harnessId=self._harness_id)

    def ready(self) -> None:
        with self._lock:
            if self._state in ("closed", "sleeping"):
                self._state = "ready"
                self._start_artifact_retention_locked()
            self._condition.notify_all()

    def prepare_sleep(self) -> None:
        deadline = time.monotonic() + 2.0
        while True:
            wait_for_interrupt = False
            with self._lock:
                for run in list(self._runs.values()):
                    if run.ended or run.cancel_requested or run.shutdown_requested:
                        continue
                    checkpoint = self._load_checkpoint_locked(run.submission_id)
                    unresolved = self._unresolved_entries(checkpoint)
                    if run.executing and unresolved:
                        # The graph node registers pending entries just before calling
                        # interrupt(); wait briefly for the interrupt checkpoint to land so
                        # prepare-sleep never races the transition into interrupted.
                        if time.monotonic() < deadline:
                            wait_for_interrupt = True
                            break
                    if run.executing:
                        raise AdapterBusyError("Work remains")
                    if unresolved:
                        # Pure waiting/interrupted run: no tool executing, safe to sleep.
                        continue
                    if run.thread is not None and run.thread.is_alive():
                        raise AdapterBusyError("Work remains")
                    phase = checkpoint.get("phase") if isinstance(checkpoint, dict) else None
                    if phase in (
                        CheckpointPhase.RUNNING,
                        CheckpointPhase.READY_TO_RESUME,
                        CheckpointPhase.RESUMING,
                    ):
                        raise AdapterBusyError("Work remains")
                    if phase == CheckpointPhase.WAITING:
                        continue
                    raise AdapterBusyError("Work remains")
                if not wait_for_interrupt:
                    self._state = "sleeping"
                    self._stop_artifact_retention_locked()
                    return
            # Release the adapter lock while waiting for the interrupt checkpoint.
            time.sleep(0.01)

    def wake(self) -> None:
        with self._lock:
            if self._state == "closed":
                raise AdapterUnsupportedError("cannot wake a closed adapter")
            self._state = "ready"
            self._start_artifact_retention_locked()
            self._condition.notify_all()

    # ------------------------------------------------------------------
    # Store helpers (callers hold self._lock)
    # ------------------------------------------------------------------

    def _next_timestamp_locked(self) -> int:
        now = int(time.time() * 1000)
        if now <= self._last_ts:
            now = self._last_ts + 1
        self._last_ts = now
        return now

    def _now_ms(self) -> int:
        with self._lock:
            return self._next_timestamp_locked()

    def _load_submission_locked(self, submission_id: int) -> dict[str, Any] | None:
        value = self._store.get(_SUBMISSIONS_NS, str(submission_id))
        return value if isinstance(value, dict) else None

    def _save_submission_locked(self, submission_id: int, record: dict[str, Any]) -> None:
        record["updatedAt"] = self._next_timestamp_locked()
        self._store.put(_SUBMISSIONS_NS, str(submission_id), record)

    def _recover_admission_index_locked(self) -> dict[str, Any]:
        with self._store._lock:
            submissions = self._store.list(_SUBMISSIONS_NS)
            indexed = set()
            for request_id, index in self._store.list(_REQUESTS_NS).items():
                submission_id = index.get("submissionId") if isinstance(index, dict) else None
                if isinstance(submission_id, int) and isinstance(submissions.get(str(submission_id)), dict):
                    indexed.add(request_id)
                else:
                    self._store.delete(_REQUESTS_NS, request_id)

            # Older releases could leave the submission committed without an index.
            unindexed = {}
            for record in submissions.values():
                if not isinstance(record, dict):
                    continue
                request_id = record.get("requestId")
                submission_id = record.get("submissionId")
                if not isinstance(request_id, str) or not request_id or request_id in indexed:
                    continue
                if not isinstance(submission_id, int) or not (
                    isinstance(record.get("prompt"), str) and isinstance(record.get("aggregateId"), str)
                ):
                    continue
                previous = unindexed.get(request_id)
                if previous is None or submission_id < previous["submissionId"]:
                    unindexed[request_id] = record
            for request_id, record in unindexed.items():
                self._store.put(_REQUESTS_NS, request_id, _request_index(record))
            return submissions

    def _load_checkpoint_locked(self, submission_id: int) -> dict[str, Any] | None:
        value = self._store.load_checkpoint(submission_id)
        return value if isinstance(value, dict) else None

    def _new_checkpoint(self, submission_id: int, prompt: str) -> dict[str, Any]:
        return {
            "version": 1,
            "phase": CheckpointPhase.RUNNING,
            "submissionId": submission_id,
            "prompt": prompt,
            "pending": [],
            "receipts": {},
        }

    def _save_checkpoint_locked(self, submission_id: int, checkpoint: dict[str, Any]) -> None:
        self._store.save_checkpoint(submission_id, checkpoint)

    @staticmethod
    def _unresolved_entries(checkpoint: dict[str, Any] | None) -> list[dict[str, Any]]:
        if not checkpoint:
            return []
        pending = checkpoint.get("pending")
        if not isinstance(pending, list):
            return []
        return [
            entry
            for entry in pending
            if isinstance(entry, dict) and entry.get("decision") is None
        ]

    def _wire_pending(self, checkpoint: dict[str, Any] | None) -> list[dict[str, Any]]:
        return [
            PendingInput(
                id=entry["id"],
                kind=entry["kind"],
                callId=entry.get("callId"),
                name=entry["name"],
                arguments=entry.get("arguments") or {},
                summary=entry.get("summary"),
                createdAt=entry["createdAt"],
                expiresAt=entry.get("expiresAt"),
                budgetReservation=entry.get("budgetReservation"),
            ).to_dict()
            for entry in self._unresolved_entries(checkpoint)
        ]

    @staticmethod
    def _find_pending(
        checkpoint: dict[str, Any] | None,
        target: str,
    ) -> dict[str, Any] | None:
        if not checkpoint:
            return None
        pending = checkpoint.get("pending")
        if not isinstance(pending, list):
            return None
        for entry in pending:
            if isinstance(entry, dict) and entry.get("id") == target:
                return entry
        return None

    # ------------------------------------------------------------------
    # Admission / status
    # ------------------------------------------------------------------

    def submit(self, request: SubmitRequest) -> SubmissionAdmission:
        # Share the store lock with index recovery and other adapters in this process.
        with self._lock, self._store._lock:
            if self._state == "sleeping":
                raise HttpError(409, "adapter is sleeping; wake before submit")
            existing = self._store.get(_REQUESTS_NS, request.requestId)
            if isinstance(existing, dict):
                submission_id = existing.get("submissionId")
                if isinstance(submission_id, int) and self._load_submission_locked(submission_id):
                    return SubmissionAdmission(
                        submissionId=submission_id,
                        requestId=request.requestId,
                        created=False,
                    )

            requested_model = request.validated_model()
            if requested_model is not None and not self._durable_resume:
                raise HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE)
            available_models = {self._config.llm_model, *self._config.llm_available_models}
            if requested_model is not None and (
                requested_model.provider != self._config.llm_provider
                or requested_model.id not in available_models
            ):
                raise HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE)
            model = requested_model or ModelRef(
                provider=self._config.llm_provider,
                id=self._config.llm_model,
            )

            verify_config = self._config.config_revision_mode == "verify"
            hook_policy = None
            if request.toolCallPolicy is not Ellipsis:
                if not (self._config.test_tool_call_policy and verify_config
                        and self._pending_enabled and self._durable_resume):
                    request.reject_unsupported_tool_call_policy()
                hook_policy = ToolCallPolicy.from_dict(request.toolCallPolicy, allow_legacy=False)
            try:
                config = request.validated_config()
            except HttpError:
                if verify_config:
                    raise HttpError(400, "invalid config") from None
                raise
            if hook_policy is not None and config is None:
                raise HttpError(400, "toolCallPolicy requires a verified config revision")
            config_bytes = (
                load_config_snapshot(self._config.config_dir, config.digest)
                if verify_config and config is not None
                else None
            )
            budget_config = None
            if self._config.test_run_budget and request.runBudget is not Ellipsis:
                budget_config, snapshot = self._parse_test_run_budget(request.runBudget)
            else:
                snapshot = self._load_admission_pricing(request.runBudget)
            identity = validate_submission_identity(request)

            def allocate(previous: Any) -> int:
                return (int(previous) if isinstance(previous, int) else 0) + 1

            submission_id = self._store.update(_META_NS, _NEXT_ID_KEY, allocate)
            now = self._next_timestamp_locked()
            record: dict[str, Any] = {
                "submissionId": submission_id,
                "requestId": request.requestId,
                "aggregateId": request.aggregateId,
                "prompt": request.prompt,
                "status": "queued",
                "answer": None,
                "reason": None,
                "config": config.to_dict() if config is not None else None,
                "model": model.to_dict(),
                "usage": None,
                "createdAt": now,
                "updatedAt": now,
            }
            if config_bytes is not None:
                record["configBytesBase64"] = base64.b64encode(config_bytes).decode("ascii")
                record["configApplicationVersion"] = CONFIG_APPLICATION_VERSION
                try:
                    record["toolPolicy"] = resolve_tool_policy(
                        config_bytes, self._tool_registry, self._config.approval_tools,
                    )
                except InvalidToolPolicy as error:
                    logger.warning("Invalid tool policy for submission %s: %s", submission_id, error)
                    record["toolPolicy"] = {"allowed": {}, "approvals": []}
            if hook_policy is not None:
                record["toolCallPolicy"] = hook_policy.to_dict()
            if snapshot is not None:
                pricing, data = snapshot
                record["pricingSnapshot"] = {
                    **pricing,
                    "bytesBase64": base64.b64encode(data).decode("ascii"),
                }
            if budget_config is not None:
                pricing, data = snapshot
                captured: dict[str, Any] = {}
                RunBudgetGate.admit(
                    {"pricing": {"version": pricing["version"], "digest": pricing["digest"]},
                     **budget_config},
                    ({"version": pricing["version"], "digest": pricing["digest"]}, data),
                    lambda snap: captured.update(snapshot=snap),
                )
                record["budgetConfig"] = budget_config
                record["budgetSnapshot"] = captured["snapshot"]
            request_record = _request_index(record)
            if identity is not None:
                tenant_id, agent_id = identity
                # JSON-escape lone surrogates so the UTF-8 store preserves the exact value.
                request_record["tenantIdJson"] = json.dumps(tenant_id)
                request_record["agentId"] = agent_id
            # The index reserves the id. It is usable only once the submission exists,
            # so publishing the submission commits both sides of admission.
            self._store.put(_REQUESTS_NS, request.requestId, request_record)
            self._save_submission_locked(submission_id, record)
            if identity is not None:
                self._warn_identity_mismatch_locked(*identity)
            checkpoint = self._new_checkpoint(submission_id, request.prompt)
            self._save_checkpoint_locked(submission_id, checkpoint)
            run = _Run(submission_id, request.prompt, request.requestId, request.aggregateId)
            self._runs[submission_id] = run
            self._start_worker_locked(run, resume=False)
            return SubmissionAdmission(
                submissionId=submission_id,
                requestId=request.requestId,
                created=True,
            )

    def _parse_test_run_budget(
        self, run_budget: object,
    ) -> tuple[dict[str, Any], tuple[PricingRef, bytes]]:
        if not isinstance(run_budget, dict):
            raise HttpError(400, "invalid runBudget")
        allowed = {
            "maxTokens", "maxCostNanoUsd", "ceiling", "minOutputTokens",
            "onExhausted", "maxParallel", "pricing",
        }
        if any(key not in allowed for key in run_budget):
            raise HttpError(400, "invalid runBudget")
        max_safe = (1 << 53) - 1

        def positive_int(value: object) -> int:
            if type(value) is not int or value <= 0 or value > max_safe:
                raise HttpError(400, "invalid runBudget")
            return value

        limits: dict[str, int] = {}
        for key in ("maxTokens", "maxCostNanoUsd"):
            if key in run_budget:
                limits[key] = positive_int(run_budget[key])
        if not limits:
            raise HttpError(400, "invalid runBudget")
        raw_ceiling = run_budget.get("ceiling", limits)
        if not isinstance(raw_ceiling, dict):
            raise HttpError(400, "invalid runBudget")
        if any(key not in limits for key in raw_ceiling):
            raise HttpError(400, "invalid runBudget")
        ceiling = {key: positive_int(raw_ceiling.get(key, limits[key])) for key in limits}
        min_output = positive_int(run_budget.get("minOutputTokens", 1))
        on_exhausted = run_budget.get("onExhausted", "fail")
        if on_exhausted not in ("fail", "pending"):
            raise HttpError(400, "invalid runBudget")
        max_parallel = run_budget.get("maxParallel", 0)
        if type(max_parallel) is not int or max_parallel < 0 or max_parallel > max_safe:
            raise HttpError(400, "invalid runBudget")
        snapshot = self._load_admission_pricing(run_budget)
        if snapshot is None:
            raise HttpError(400, _PRICING_UNAVAILABLE)
        config = {
            **limits,
            "ceiling": ceiling,
            "minOutputTokens": min_output,
            "onExhausted": on_exhausted,
            "maxParallel": max_parallel,
        }
        return config, snapshot

    def _budget_store_snapshot_locked(self, submission_id: int, snapshot: dict[str, Any]) -> None:
        record = self._load_submission_locked(submission_id)
        if record is None:
            return
        record["budgetSnapshot"] = deepcopy(snapshot)
        self._save_submission_locked(submission_id, record)

    def _budget_gate(self, submission_id: int):
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if not isinstance(record, dict) or not isinstance(record.get("budgetSnapshot"), dict):
                return None
            snapshot = deepcopy(record["budgetSnapshot"])
        persist = lambda snap: self._with_lock_budget_persist(submission_id, snap)
        return RunBudgetGate.restore(snapshot, persist)

    def _with_lock_budget_persist(self, submission_id: int, snapshot: dict[str, Any]) -> None:
        with self._lock:
            self._budget_store_snapshot_locked(submission_id, snapshot)

    def _budget_gate_for_run(self, run: _Run):
        return self._budget_gate(run.submission_id)

    def _budget_resume_message(self, run: _Run) -> str | None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id)
            if not isinstance(checkpoint, dict):
                return None
            message = checkpoint.pop("budgetResumeMessage", None)
            if isinstance(message, str):
                self._save_checkpoint_locked(run.submission_id, checkpoint)
                return message
            return None

    def _budget_register_pending(self, run: _Run, pending: dict[str, Any]) -> None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id) or self._new_checkpoint(
                run.submission_id, run.prompt,
            )
            entries = checkpoint.setdefault("pending", [])
            if not isinstance(entries, list):
                entries = []
                checkpoint["pending"] = entries
            pending_id = pending["id"]
            if not any(isinstance(entry, dict) and entry.get("id") == pending_id for entry in entries):
                entries.append({
                    "id": pending_id,
                    "kind": "budget",
                    "callId": None,
                    "name": "budget",
                    "arguments": pending["arguments"],
                    "summary": "budget approval required",
                    "createdAt": self._next_timestamp_locked(),
                    "expiresAt": None,
                    "decision": None,
                })
                checkpoint["phase"] = CheckpointPhase.WAITING
                self._save_checkpoint_locked(run.submission_id, checkpoint)
            self._bump_run_locked(run)

    def _budget_pending_entry(self, run: _Run, pending_id: str) -> dict[str, Any] | None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id)
            if not isinstance(checkpoint, dict):
                return None
            entries = checkpoint.get("pending")
            if not isinstance(entries, list):
                return None
            for entry in entries:
                if isinstance(entry, dict) and entry.get("id") == pending_id:
                    return deepcopy(entry)
            return None

    def _budget_retry_allowed(self, run: _Run) -> bool:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id)
            attempts = 0
            if isinstance(checkpoint, dict):
                attempts = int(checkpoint.get("budgetRetryAttempts", 0) or 0)
            return attempts < MAX_BUDGET_RETRY_ATTEMPTS

    def _budget_reserve_child(self, run: _Run, pending_id: str) -> dict[str, Any] | str | None:
        gate = self._budget_gate_for_run(run)
        if gate is None:
            return None
        result = gate.reserve_child(pending_id)
        if result == "budget_exceeded":
            return "budget_exceeded"
        return dict(result)

    def _budget_settle_child(
        self, submission_id: int, pending_id: str, settlement: dict[str, Any] | None,
    ) -> None:
        gate = self._budget_gate(submission_id)
        if gate is None:
            return
        try:
            gate.settle_child(pending_id, settlement)
        except ValueError as error:
            raise HttpError(400, str(error)) from None

    def _budget_resolve(
        self, submission_id: int, pending_id: str, kind: str, payload: dict[str, Any],
    ) -> str | None:
        gate = self._budget_gate(submission_id)
        if gate is None:
            raise HttpError(400, "budget pending is not open")
        outcome: dict[str, Any] = {}

        def persist_and_resume(snapshot: dict[str, Any], message: str | None) -> None:
            outcome["snapshot"] = snapshot
            outcome["message"] = message

        try:
            gate.resolve(
                pending_id, kind, persist_and_resume=persist_and_resume,
                arguments=payload.get("arguments") if kind == "approve" else None,
                error_code=payload.get("code") if kind == "error" else None,
            )
        except (ValueError, HttpError) as error:
            raise HttpError(400, str(error)) from None
        with self._lock:
            self._budget_store_snapshot_locked(submission_id, outcome["snapshot"])
        return outcome.get("message")

    def _budget_charge_locked(self, record: dict[str, Any]) -> dict[str, Any] | None:
        snapshot = record.get("budgetSnapshot")
        if not isinstance(snapshot, dict):
            return None
        state = snapshot.get("budget")
        if not isinstance(state, dict):
            return None
        own = state.get("own") if isinstance(state.get("own"), dict) else {}
        out: dict[str, Any] = {}
        if isinstance(own.get("maxTokens"), int):
            out["chargedTokens"] = own["maxTokens"]
        if isinstance(own.get("maxCostNanoUsd"), int):
            out["chargedCostNanoUsd"] = own["maxCostNanoUsd"]
        if state.get("cost_coverage_incomplete") is True:
            out["costCoverageIncomplete"] = True
        return out

    @staticmethod
    def _budget_terminal_reason(record: dict[str, Any]) -> str | None:
        snapshot = record.get("budgetSnapshot")
        if not isinstance(snapshot, dict):
            return None
        reason = snapshot.get("terminalReason")
        if reason == "budget_exhausted":
            return "budget_exhausted"
        if reason == "pricing_unavailable":
            return "pricing_unavailable"
        return None

    def _load_admission_pricing(self, run_budget: object) -> tuple[PricingRef, bytes] | None:
        config_dir = self._config.run_budget_pricing_dir
        if config_dir is None or run_budget is Ellipsis:
            return None
        pricing = run_budget.get("pricing") if isinstance(run_budget, dict) else None
        if not validate_pricing_ref(pricing):
            raise HttpError(400, _PRICING_UNAVAILABLE)
        snapshot = load_pricing_snapshot(pricing, config_dir)
        if isinstance(snapshot, str):
            raise HttpError(400, _PRICING_UNAVAILABLE)
        _, data = snapshot
        return {"version": pricing["version"], "digest": pricing["digest"]}, data

    def pricing_snapshot(self, submission_id: int) -> tuple[PricingRef, bytes] | None:
        """Return the pinned reference and exact bytes if the submission has a snapshot."""
        with self._lock:
            record = self._load_submission_locked(submission_id)
            snapshot = record.get("pricingSnapshot") if record is not None else None
            if snapshot is None:
                return None
            return (
                {"version": snapshot["version"], "digest": snapshot["digest"]},
                base64.b64decode(snapshot["bytesBase64"], validate=True),
            )

    def _warn_identity_mismatch_locked(self, tenant_id: str, agent_id: str) -> None:
        env_tenant = self._config.tenant_id or ""
        env_agent = self._config.agent_id or ""
        if (
            not self._warned_identity_mismatch
            and has_tool_runtime_identity(env_tenant, env_agent)
            and (tenant_id != env_tenant or agent_id.lower() != env_agent.lower())
        ):
            self._warned_identity_mismatch = True
            logger.warning(
                "submission_identity_mismatch: Submission identity differs from the runtime "
                "environment. Tool keys use the persisted identity."
            )

    def _tool_identity_locked(self, run: _Run) -> tuple[str | None, str | None]:
        if run.request_id:
            request = self._store.get(_REQUESTS_NS, run.request_id)
            if isinstance(request, dict) and request.get("submissionId") == run.submission_id:
                tenant_json, agent_id = request.get("tenantIdJson"), request.get("agentId")
                if isinstance(tenant_json, str) and isinstance(agent_id, str):
                    return json.loads(tenant_json), agent_id
        return self._config.tenant_id, self._config.agent_id

    def _submission_model(self, record: dict[str, Any]) -> ModelRef:
        stored = record.get("model")
        if isinstance(stored, dict):
            return ModelRef.from_dict(stored)
        # Records admitted before §7.6 used the environment default.
        return ModelRef(provider=self._config.llm_provider, id=self._config.llm_model)

    def status(self, submission_id: int) -> SubmissionRecord | None:
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if record is None:
                return None
            status = str(record.get("status", "queued"))
            budget_reason = self._budget_terminal_reason(record)
            if budget_reason is not None and status not in TERMINAL_STATUSES:
                status = "unanswered"
            terminal = status in TERMINAL_STATUSES
            state: str | None = None
            pending_wire: list[dict[str, Any]] | None = None
            answer = record.get("answer")
            reason = record.get("reason")
            if budget_reason is not None:
                answer = None
                reason = budget_reason
            if not terminal:
                checkpoint = self._load_checkpoint_locked(submission_id)
                pending_wire = self._wire_pending(checkpoint)
                run = self._runs.get(submission_id)
                tools = list(run.tools.values()) if run is not None else []
                if pending_wire:
                    state = run_state_for(len(pending_wire), tools)
                elif run is not None and (run.executing or (run.thread is not None and run.thread.is_alive())):
                    state = "running"
                else:
                    state = "waiting"
            return SubmissionRecord(
                submissionId=submission_id,
                status=status,
                answer=answer,
                reason=reason,
                state=state,
                pendingInputs=pending_wire or None,
                usage=record.get("usage"),
                config=record.get("config"),
                requestId=record.get("requestId"),
                aggregateId=record.get("aggregateId"),
                artifacts=self._artifact_publisher.refs(submission_id)
                if self._artifact_publisher is not None
                else [],
                budgetCharge=self._budget_charge_locked(record),
                model=(
                    self._submission_model(record).to_dict()
                    if self._durable_resume else None
                ),
            )

    def artifact_content(
        self,
        submission_id: int,
        artifact_id: str,
    ) -> ArtifactContent | None:
        with self._lock:
            if self._load_submission_locked(submission_id) is None:
                return None
            if self._artifact_publisher is None:
                return None
            opened = self._artifact_publisher.content(submission_id, artifact_id)
            if opened is None:
                return None
            record, content = opened
            return ArtifactContent(
                media_type=record["mediaType"],
                size=record["size"],
                digest=record["digest"],
                stream=content.stream,
            )

    def cleanup_artifacts(self, submission_id: int) -> None:
        with self._lock:
            if self._artifact_publisher is not None:
                self._artifact_publisher.cleanup(submission_id)

    def cleanup_expired_artifacts(self, now: int | None = None) -> None:
        with self._lock:
            publisher = self._artifact_publisher
            stop = self._retention_stop
        if publisher is not None:
            self._sweep_artifacts(publisher, stop, now)

    def _sweep_artifacts(
        self, publisher: ArtifactPublisher, stop: threading.Event, now: int | None = None,
    ) -> None:
        days = self._config.artifact_retention_days
        if days == 0 or stop.is_set():
            return
        at = int(time.time() * 1000) if now is None else now
        try:
            candidates = publisher.candidate_submission_ids()
        except Exception as error:
            logger.error("Artifact retention scan failed: %s", error)
            return
        for submission_id in candidates:
            try:
                with self._lock:
                    if stop.is_set():
                        return
                    record = self._load_submission_locked(submission_id)
                    if not isinstance(record, dict) or record.get("status") not in TERMINAL_STATUSES:
                        continue
                    terminal_at = record.get("updatedAt")
                    if type(terminal_at) is int and terminal_at >= 0 and at - terminal_at >= days * 86400000:
                        publisher.cleanup(submission_id)
            except Exception as error:
                logger.error("Artifact retention failed for submission %s: %s", submission_id, error)

    def _start_artifact_retention_locked(self) -> None:
        if self._config.artifact_retention_days == 0 or self._retention_thread is not None:
            return
        publisher = self._artifact_publisher
        if publisher is None:
            return
        self._retention_stop = threading.Event()
        self._retention_thread = threading.Thread(
            target=self._artifact_retention_loop,
            args=(publisher, self._retention_stop),
            daemon=True,
        )
        self._retention_thread.start()

    def _stop_artifact_retention_locked(self) -> threading.Thread | None:
        self._retention_stop.set()
        thread = self._retention_thread
        self._retention_thread = None
        return thread

    def _artifact_retention_loop(self, publisher: ArtifactPublisher, stop: threading.Event) -> None:
        while not stop.is_set():
            self._sweep_artifacts(publisher, stop)
            if stop.wait(3600):
                return

    # ------------------------------------------------------------------
    # Progress
    # ------------------------------------------------------------------

    def _build_snapshot_locked(
        self,
        submission_id: int,
        record: dict[str, Any],
        run: _Run | None,
    ) -> ProgressSnapshot:
        checkpoint = self._load_checkpoint_locked(submission_id)
        pending_wire = self._wire_pending(checkpoint)
        tools = list(run.tools.values()) if run is not None else []
        if pending_wire:
            state = run_state_for(len(pending_wire), tools)
        elif run is not None and (run.executing or (run.thread is not None and run.thread.is_alive())):
            state = "running"
        else:
            state = "waiting"
        text = run.text if run is not None else ""
        if not text and record.get("status") in TERMINAL_STATUSES:
            answer = record.get("answer")
            text = answer if isinstance(answer, str) else ""
        reason = self._budget_terminal_reason(record)
        if reason is not None:
            text = ""
        return ProgressSnapshot(
            seq=run.seq if run is not None else 0,
            submissionId=submission_id,
            state=state,
            thinking=run.thinking if run is not None else "",
            text=text,
            tools=tools,
            updatedAt=_now_iso(),
            pendingInputs=pending_wire or None,
            reason=reason,
        )

    def progress(
        self,
        submission_id: int,
        emit: Callable[[ProgressSnapshot], None],
        stop: threading.Event,
    ) -> None:
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if record is None:
                raise AdapterNotFoundError("submission not found")
            if record.get("status") in TERMINAL_STATUSES:
                answer = record.get("answer")
                reason = self._budget_terminal_reason(record)
                emit(
                    ProgressSnapshot(
                        seq=1,
                        submissionId=submission_id,
                        state="running",
                        thinking="",
                        text="" if reason is not None else (answer if isinstance(answer, str) else ""),
                        tools=[],
                        updatedAt=_now_iso(),
                        reason=reason,
                    )
                )
                return

        last_seq = -1
        while True:
            with self._lock:
                record = self._load_submission_locked(submission_id)
                if record is None:
                    return
                run = self._runs.get(submission_id)
                snapshot = self._build_snapshot_locked(submission_id, record, run)
                terminal = record.get("status") in TERMINAL_STATUSES
                ended = terminal or (run is not None and run.ended)
            if snapshot.seq != last_seq:
                emit(snapshot)
                last_seq = snapshot.seq
            if ended or stop.is_set():
                return
            with self._lock:
                current_run = self._runs.get(submission_id)
                if (
                    current_run is not None
                    and current_run.seq == last_seq
                    and not current_run.ended
                    and not stop.is_set()
                ):
                    self._condition.wait(timeout=0.05)

    # ------------------------------------------------------------------
    # Tool history
    # ------------------------------------------------------------------

    def tool_calls(
        self,
        submission_id: int,
        limit: int,
        cursor: str | None = None,
    ) -> ToolCallPage:
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if record is None:
                raise AdapterNotFoundError("submission not found")
            records = self._store.get(_TOOLS_NS, str(submission_id))
            if not isinstance(records, list):
                records = []
            return paginate_tool_records(records, limit, cursor)

    # ------------------------------------------------------------------
    # Cancel
    # ------------------------------------------------------------------

    def cancel(
        self,
        submission_id: int,
        options: CancelRequest | None = None,
    ) -> CancelResult:
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if record is None:
                raise AdapterNotFoundError("submission not found")
            if record.get("status") in TERMINAL_STATUSES:
                return CancelResult(state="settled")
            record["status"] = "unanswered"
            record["answer"] = None
            record["reason"] = "aborted"
            self._save_submission_locked(submission_id, record)
            checkpoint = self._load_checkpoint_locked(submission_id)
            if checkpoint is not None:
                checkpoint["phase"] = CheckpointPhase.CLOSED
                self._save_checkpoint_locked(submission_id, checkpoint)
            run = self._runs.get(submission_id)
            if run is not None:
                run.cancel_requested = True
                run.cancel_event.set()
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
            self._condition.notify_all()
            return CancelResult(state="aborted")

    # ------------------------------------------------------------------
    # Input / pending
    # ------------------------------------------------------------------

    def supports_input(self) -> bool:
        return self._pending_enabled

    def input(self, submission_id: int, request: InputRequest) -> InputResult:
        if not self._pending_enabled:
            raise AdapterUnsupportedError("not supported")
        with self._lock:
            if self._state == "sleeping":
                raise HttpError(409, "adapter is sleeping; wake before input")
            record = self._load_submission_locked(submission_id)
            if record is None:
                raise AdapterNotFoundError("submission not found")
            checkpoint = self._load_checkpoint_locked(submission_id) or self._new_checkpoint(
                submission_id,
                str(record.get("prompt", "")),
            )
            receipts = checkpoint.setdefault("receipts", {})
            if not isinstance(receipts, dict):
                receipts = {}
                checkpoint["receipts"] = receipts
            digest = request.digest()
            receipt = receipts.get(request.idempotencyKey)
            if isinstance(receipt, dict):
                if receipt.get("digest") != digest:
                    raise HttpError(409, "idempotency key conflict")
                created = receipt.get("createdSubmissionId")
                return InputResult(
                    inputId=receipt["inputId"],
                    createdSubmissionId=created if isinstance(created, int) else None,
                )

            if request.kind == "message":
                if record.get("status") in TERMINAL_STATUSES:
                    raise HttpError(409, "message input cannot target a terminal submission")
                if request.target is not None:
                    entry = self._find_pending(checkpoint, request.target)
                    if entry is None:
                        raise AdapterNotFoundError("pending input not found")
                    if entry.get("kind") != "clarification":
                        raise HttpError(400, "input kind does not match pending kind")
                    if entry.get("decision") is not None:
                        raise HttpError(409, "input already resolved")
                raise HttpError(400, "message input is not supported")

            if request.target is None:
                raise HttpError(400, "target is required")
            entry = self._find_pending(checkpoint, request.target)
            if entry is None:
                raise AdapterNotFoundError("pending input not found")
            self._validate_decision_kind(str(entry.get("kind", "")), request.kind)
            if entry.get("kind") == "budget":
                if entry.get("decision") is not None:
                    raise HttpError(409, "input already resolved")
                if record.get("status") in TERMINAL_STATUSES:
                    raise HttpError(409, "submission is closed")
                message = self._budget_resolve(
                    submission_id, str(entry["id"]), request.kind, dict(request.payload),
                )
                decision = {
                    "kind": request.kind,
                    "payload": request.payload,
                    "idempotencyKey": request.idempotencyKey,
                    "digest": digest,
                    "at": self._next_timestamp_locked(),
                }
                entry["decision"] = decision
                if isinstance(message, str):
                    checkpoint["budgetResumeMessage"] = message
                checkpoint["budgetResume"] = True
                unresolved = self._unresolved_entries(checkpoint)
                checkpoint["phase"] = (
                    CheckpointPhase.WAITING if unresolved else CheckpointPhase.READY_TO_RESUME
                )
                input_id = f"in_{entry['id']}"
                receipts[request.idempotencyKey] = {
                    "pendingId": entry["id"],
                    "kind": request.kind,
                    "idempotencyKey": request.idempotencyKey,
                    "digest": digest,
                    "inputId": input_id,
                    "outcome": "accepted",
                    "at": decision["at"],
                }
                self._save_checkpoint_locked(submission_id, checkpoint)
                run = self._runs.get(submission_id)
                if run is None:
                    run = _Run(
                        submission_id, str(record.get("prompt", "")),
                        record.get("requestId"), record.get("aggregateId"),
                    )
                    self._runs[submission_id] = run
                if unresolved or run.executing:
                    self._bump_run_locked(run)
                    self._condition.notify_all()
                else:
                    self._schedule_resume_locked(run)
                return InputResult(inputId=input_id)
            hook = entry["kind"] == "approval"
            if hook and request.kind == "error" and request.payload["code"] != "expired":
                raise HttpError(400, "input kind does not match pending kind")
            if (hook or entry["id"].startswith("tc_human:")) and request.kind == "approve" and request.payload != {}:
                raise HttpError(400, "arguments cannot be changed for a tool.call policy approval")
            if entry.get("decision") is not None:
                raise HttpError(409, "input already resolved")
            if record.get("status") in TERMINAL_STATUSES:
                raise HttpError(409, "submission is closed")
            if entry.get("kind") == "tool_recovery" and request.kind == "approve" and request.payload != {}:
                raise HttpError(400, "tool recovery approval requires an empty payload")
            if entry.get("kind") == "subagent_call" and entry.get("budgetReservation") is not None:
                settlement = request.payload.get("budgetSettlement")
                self._budget_settle_child(submission_id, str(entry["id"]), settlement)

            decision = {
                "kind": request.kind,
                "payload": request.payload,
                "idempotencyKey": request.idempotencyKey,
                "digest": digest,
                "at": self._next_timestamp_locked(),
            }
            entry["decision"] = decision
            if hook and request.kind == "approve" and (next_kind := entry.get("afterHook")):
                identity = entry["fingerprint"]
                target = f"tc_human:{identity}" if next_kind == "tool_approval" else f"pi_{identity}"
                checkpoint["pending"].append({
                    **entry, "id": target, "kind": next_kind, "afterHook": None,
                    "createdAt": decision["at"], "decision": None,
                })
            unresolved = self._unresolved_entries(checkpoint)
            checkpoint["phase"] = CheckpointPhase.WAITING if unresolved else CheckpointPhase.READY_TO_RESUME
            input_id = f"in_{entry['id']}"
            receipts[request.idempotencyKey] = {
                "pendingId": entry["id"],
                "kind": request.kind,
                "idempotencyKey": request.idempotencyKey,
                "digest": digest,
                "inputId": input_id,
                "outcome": "accepted",
                "at": decision["at"],
            }
            self._save_checkpoint_locked(submission_id, checkpoint)
            run = self._runs.get(submission_id)
            if run is None:
                run = _Run(
                    submission_id, str(record.get("prompt", "")),
                    record.get("requestId"), record.get("aggregateId"),
                )
                self._runs[submission_id] = run
            if unresolved or run.executing:
                # Partial resolution stays interrupted; if all decisions landed while the
                # initial worker was still finishing its interrupt transition, that worker
                # observes ready_to_resume and schedules the resume.
                self._bump_run_locked(run)
                self._condition.notify_all()
            else:
                self._schedule_resume_locked(run)
            return InputResult(inputId=input_id)

    @staticmethod
    def _validate_decision_kind(pending_kind: str, input_kind: str) -> None:
        if input_kind in ("approve", "reject"):
            allowed = pending_kind in ("approval", "tool_approval", "tool_recovery", "budget")
        elif input_kind == "result":
            allowed = pending_kind in ("subagent_call", "event")
        elif input_kind == "error":
            allowed = pending_kind in (
                "approval", "tool_approval", "tool_recovery", "subagent_call", "event", "budget",
            )
        elif input_kind == "message":
            allowed = pending_kind == "clarification"
        elif input_kind == "custom":
            allowed = pending_kind == "custom"
        else:
            allowed = False
        if not allowed:
            raise HttpError(400, "input kind does not match pending kind")

    # ------------------------------------------------------------------
    # Graph callbacks (called from graph nodes / workers)
    # ------------------------------------------------------------------

    def _ensure_running(self, run: _Run) -> None:
        with self._lock:
            if run.shutdown_requested:
                raise RunShutdown()
            if run.cancel_requested:
                raise RunCancelled()
            record = self._load_submission_locked(run.submission_id)
            if record is None or record.get("status") in TERMINAL_STATUSES:
                raise RunCancelled()
            checkpoint = self._load_checkpoint_locked(run.submission_id)
            if checkpoint is not None and checkpoint.get("phase") == CheckpointPhase.CLOSED:
                raise RunCancelled()

    def _set_run_text(self, run: _Run, text: str) -> None:
        with self._lock:
            run.text = text
            self._bump_run_locked(run)

    def _tool_executions(self, submission_id: int) -> dict[str, Any]:
        executions = self._store.get(_TOOL_EXECUTIONS_NS, str(submission_id)) or {}
        return {entry["fingerprint"]: entry for entry in executions.values()}

    def _start_tool(
        self,
        run: _Run,
        call_id: str,
        name: str,
        arguments: dict[str, Any],
        started_at: int,
        fingerprint: str,
        tool_identity: tuple[str | None, str | None],
        *,
        attempt: str | None = None,
        rejection: tuple[str, str] | None = None,
    ) -> dict[str, Any]:
        """Read a settled invocation, commit a rejection, or commit a new start."""
        with self._lock, self._store._lock:
            key = str(run.submission_id)
            executions = self._store.get(_TOOL_EXECUTIONS_NS, key) or {}
            previous = next((entry for entry in executions.values() if entry.get("fingerprint") == fingerprint), None)
            if previous is not None:
                if previous["result"] is not None:
                    if previous["result"] not in (self._store.get(_TOOLS_NS, key) or []):
                        self._retain_tool_result_locked(run, previous["result"], deduplicate=False)
                    return previous
                if rejection is not None:
                    return self._record_tool_rejection(run, previous, rejection)
                if (
                    attempt is None or previous["recoveryAttempts"]
                    or (attempt == "automaticReruns" and previous[attempt] >= MAX_AUTOMATIC_RERUNS)
                ):
                    raise ToolExecutionInterrupted("interrupted: replay was not authorized")
                previous[attempt] += 1
                self._commit_tool_start_locked(run, executions, previous)
                return previous
            if attempt is not None:
                raise ToolExecutionInterrupted("interrupted: saved execution is missing")

            call_identity, suffix = call_id, 2
            while call_identity in executions:
                call_identity = f"{call_id}#{suffix}"
                suffix += 1
            tenant_id, agent_id = tool_identity
            invocation = make_tool_context(
                tenant_id=tenant_id, agent_id=agent_id, aggregate_id=run.aggregate_id,
                request_id=run.request_id, call_id=call_identity,
            )
            execution = {
                "requestId": run.request_id,
                "callId": call_id,
                "callIdentity": call_identity,
                "fingerprint": fingerprint,
                "name": name,
                "idempotencyKey": invocation.idempotency_key if invocation is not None else None,
                "arguments": arguments,
                "recoveryPolicy": tool_recovery_policy(name),
                "recoveryAttempts": 0,
                "automaticReruns": 0,
                "status": "started",
                "startedAt": started_at,
                "result": None,
            }
            if rejection is not None:
                return self._record_tool_rejection(run, execution, rejection)
            self._commit_tool_start_locked(run, executions, execution)
            return execution

    def _record_tool_rejection(
        self, run: _Run, execution: dict[str, Any], rejection: tuple[str, str],
    ) -> dict[str, Any]:
        code, message = rejection
        content = json_dumps_compact({"error": {"code": code, "message": message}})
        self._record_tool_result(
            run, call_id=execution["callId"], name=execution["name"], arguments={},
            status="error", is_error=True, error=message, output_text=content,
            started_at=execution["startedAt"], call_identity=execution["callIdentity"],
            model_content=content, execution=execution,
            diagnostic={"severity": "error", "code": code, "message": message},
        )
        return execution

    def _commit_tool_start_locked(self, run: _Run, executions: dict[str, Any], execution: dict[str, Any]) -> None:
        executions[execution["callIdentity"]] = execution
        self._store.put(_TOOL_EXECUTIONS_NS, str(run.submission_id), executions)
        call_id = execution["callId"]
        run.tools[call_id] = {
            "callId": call_id,
            "name": execution["name"],
            "kind": "model",
            "parentCallId": None,
            "status": "running",
            "arguments": execution["arguments"],
            "startedAt": execution["startedAt"],
        }
        self._bump_run_locked(run)

    def _publish_artifact(
        self,
        run: _Run,
        call_id: str,
        arguments: dict[str, Any],
        *,
        legacy: bool = True,
    ):
        with self._lock:
            records = self._store.get(_TOOLS_NS, str(run.submission_id)) if legacy else None
            if isinstance(records, list):
                prior = next(
                    (
                        record
                        for record in records
                        if isinstance(record, dict)
                        and record.get("callId") == call_id
                        and record.get("name") == PUBLISH_ARTIFACT_TOOL_NAME
                        and record.get("status") in ("done", "error")
                    ),
                    None,
                )
                if prior is not None:
                    output = "".join(
                        part.get("text", "")
                        for part in prior.get("output", [])
                        if isinstance(part, dict) and isinstance(part.get("text"), str)
                    )
                    return ToolExecutionResult(
                        output,
                        bool(prior.get("isError")),
                        prior.get("error"),
                    )
            if self._artifact_publisher is None:
                raise RuntimeError("artifact publisher is not open")
            publisher = self._artifact_publisher
        return publisher.publish(run.submission_id, call_id, arguments)

    def _register_pending_calls(
        self,
        run: _Run,
        descriptors: list[dict[str, Any]],
    ) -> None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id) or self._new_checkpoint(
                run.submission_id,
                run.prompt,
            )
            pending = checkpoint.setdefault("pending", [])
            if not isinstance(pending, list):
                pending = []
                checkpoint["pending"] = pending
            changed = False
            for descriptor in descriptors:
                call_id = descriptor["callId"]
                kind = descriptor["kind"]
                fingerprint = descriptor["fingerprint"]
                existing = None
                for candidate in pending:
                    if (
                        isinstance(candidate, dict)
                        and candidate.get("kind") == kind
                        and (
                            candidate.get("fingerprint") == fingerprint
                            or (descriptor["legacy"] and "fingerprint" not in candidate
                                and candidate.get("callId") == call_id)
                        )
                    ):
                        existing = candidate
                        if "fingerprint" not in existing:
                            existing["fingerprint"] = fingerprint
                            changed = True
                        break
                if existing is None:
                    recovery_id = descriptor.get("recoveryId")
                    pending_id = f"tc_hook:{fingerprint}" if kind == "approval" else recovery_id or f"pi_{call_id}"
                    existing_ids = {
                        entry.get("id") for entry in pending if isinstance(entry, dict)
                    }
                    if pending_id in existing_ids:
                        if recovery_id:
                            raise ValueError("Recovery pending ID is already in use")
                        suffix = 2
                        while f"{pending_id}_{suffix}" in existing_ids:
                            suffix += 1
                        pending_id = f"{pending_id}_{suffix}"
                    existing = {
                        "id": pending_id,
                        "kind": kind,
                        "callId": call_id,
                        "fingerprint": fingerprint,
                        "name": descriptor["name"],
                        "arguments": descriptor["arguments"],
                        "summary": bound_pending_summary(descriptor.get("summary")),
                        "createdAt": self._next_timestamp_locked(),
                        "expiresAt": None,
                        "decision": None,
                    }
                    if descriptor.get("afterHook"):
                        existing["afterHook"] = descriptor["afterHook"]
                    if descriptor.get("budgetReservation") is not None:
                        existing["budgetReservation"] = descriptor["budgetReservation"]
                    pending.append(existing)
                    changed = True
                if existing.get("decision") is None:
                    run.tools[call_id] = {
                        "callId": call_id,
                        "name": descriptor["name"],
                        "kind": "model",
                        "parentCallId": None,
                        "status": "interrupted",
                        "arguments": existing.get("arguments") or descriptor["arguments"],
                    }
            if changed:
                self._save_checkpoint_locked(run.submission_id, checkpoint)
            self._bump_run_locked(run)

    def _decision_for_call(self, submission_id: int, fingerprint: str, kind: str) -> dict[str, Any] | None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(submission_id)
            if not checkpoint:
                return None
            pending = checkpoint.get("pending")
            if not isinstance(pending, list):
                return None
            for entry in pending:
                if (
                    isinstance(entry, dict)
                    and entry.get("fingerprint") == fingerprint
                    and entry.get("kind") == kind
                    and isinstance(entry.get("decision"), dict)
                ):
                    return dict(entry["decision"])
            return None

    def _record_tool_result(
        self,
        run: _Run,
        *,
        call_id: str,
        name: str,
        arguments: dict[str, Any],
        status: str,
        is_error: bool,
        error: str | None,
        output_text: str,
        started_at: int,
        kind: str = "model",
        parent_call_id: str | None = None,
        truncated: bool = False,
        original_bytes: int | None = None,
        deduplicate: bool = False,
        model_content: str | None = None,
        call_identity: str | None = None,
        execution: dict[str, Any] | None = None,
        diagnostic: dict[str, str] | None = None,
    ) -> None:
        submission = self._load_submission_locked(run.submission_id) if diagnostic else None
        ended_at = self._now_ms()
        duration = max(0, ended_at - started_at)
        capped = cap_tool_output(output_text)
        bounded_output = capped.text
        final_truncated = bool(truncated or capped.truncated)
        final_original = (
            original_bytes if original_bytes is not None else capped.original_bytes
        ) if final_truncated else None
        record = ToolCallRecord(
            callId=call_id,
            name=name,
            kind=kind,
            parentCallId=parent_call_id,
            status=status,
            isError=is_error,
            error=error[:512] if isinstance(error, str) else None,
            arguments=arguments,
            output=[{"type": "text", "text": bounded_output}],
            diagnostics=[diagnostic] if diagnostic else [],
            details={"config": submission["config"]} if submission and submission.get("config") else None,
            startedAt=started_at,
            endedAt=ended_at,
            durationMs=duration,
            truncated=final_truncated,
            originalBytes=final_original,
            adapter={
                "harness": self._harness_label,
                "ref": f"submission:{run.submission_id}/call:{call_identity or call_id}",
            },
        )
        bounded = bound_tool_record(record).to_dict()
        with self._lock, self._store._lock:
            if model_content is not None:
                key = str(run.submission_id)
                executions = self._store.get(_TOOL_EXECUTIONS_NS, key) or {}
                if execution is not None:
                    executions[call_identity] = execution
                executions[call_identity].update(
                    status=status,
                    result=bounded,
                    modelContent=model_content,
                )
                self._store.put(_TOOL_EXECUTIONS_NS, key, executions)
            if not self._retain_tool_result_locked(run, bounded, deduplicate=deduplicate):
                return
            run.tools[call_id] = {
                "callId": call_id,
                "name": name,
                "kind": kind,
                "parentCallId": parent_call_id,
                "status": status,
                "arguments": arguments,
                "output": bounded_output,
                "elapsedMs": duration,
            }
            if diagnostic:
                run.tools[call_id].update(isError=is_error, diagnostics=bounded["diagnostics"])
            self._bump_run_locked(run)

    def _retain_tool_result_locked(
        self, run: _Run, result: dict[str, Any], *, deduplicate: bool
    ) -> bool:
        key = str(run.submission_id)
        records = self._store.get(_TOOLS_NS, key)
        if not isinstance(records, list):
            records = []
        if deduplicate and any(
            isinstance(record, dict)
            and record.get("callId") == result["callId"]
            and record.get("name") == result["name"]
            for record in records
        ):
            return False
        records.append(result)
        self._store.put(_TOOLS_NS, key, records)
        return True

    # ------------------------------------------------------------------
    # Worker lifecycle
    # ------------------------------------------------------------------

    def _bump_run_locked(self, run: _Run) -> None:
        run.seq += 1
        self._condition.notify_all()

    def _start_worker_locked(self, run: _Run, *, resume: bool) -> None:
        thread = threading.Thread(
            target=self._run_graph_worker,
            args=(run,),
            kwargs={"resume": resume},
            name=f"vela-langgraph-{run.submission_id}",
            daemon=True,
        )
        run.thread = thread
        thread.start()

    def _schedule_resume_locked(self, run: _Run) -> None:
        checkpoint = self._load_checkpoint_locked(run.submission_id)
        if checkpoint is not None:
            checkpoint["phase"] = CheckpointPhase.READY_TO_RESUME
            self._save_checkpoint_locked(run.submission_id, checkpoint)
            checkpoint["phase"] = CheckpointPhase.RESUMING
            self._save_checkpoint_locked(run.submission_id, checkpoint)
        run.executing = True
        run.ended = False
        self._bump_run_locked(run)
        self._start_worker_locked(run, resume=True)

    def _resume_graph(
        self, graph, config: dict[str, Any], submission_id: int, policy: ToolPolicy | None,
        hook_policy: ToolCallPolicy | None,
    ) -> dict[str, Any]:
        snapshot = graph.get_state(config)
        plan = (
            saved_tool_plan(self._config, snapshot.values, self._tool_registry, policy, hook_policy)
            if snapshot.next == ("tools",) else []
        )
        executions = self._tool_executions(submission_id)
        slots = {item["fingerprint"] for item in plan}
        orphan = any(row["result"] is None and fingerprint not in slots
                     for fingerprint, row in executions.items())
        with self._lock:
            checkpoint = self._load_checkpoint_locked(submission_id) or {}
        if checkpoint.get("budgetRetry"):
            with self._lock:
                current = self._load_checkpoint_locked(submission_id)
                if isinstance(current, dict):
                    current["budgetRetry"] = False
                    self._save_checkpoint_locked(submission_id, current)
                record = self._load_submission_locked(submission_id)
            snapshot = graph.get_state(config)
            values = snapshot.values if snapshot is not None and isinstance(snapshot.values, dict) else {}
            messages = values.get("messages") if isinstance(values.get("messages"), list) else None
            if messages:
                return graph.invoke(
                    {"messages": messages, "answer": "", "usage": values.get("usage") or []},
                    config, durability="sync",
                )
            prompt = str(record.get("prompt", "")) if isinstance(record, dict) else ""
            return graph.invoke(
                {"messages": [HumanMessage(content=prompt)], "answer": "", "usage": []},
                config, durability="sync",
            )
        budget_resume = checkpoint.get("budgetResume") is True
        if budget_resume:
            with self._lock:
                current = self._load_checkpoint_locked(submission_id)
                if isinstance(current, dict):
                    current["budgetResume"] = False
                    self._save_checkpoint_locked(submission_id, current)
                    checkpoint = current
        pending = [entry for entry in checkpoint.get("pending", []) if isinstance(entry, dict)]
        pending_for_step = False
        for item in plan:
            fingerprint = item["fingerprint"]
            execution = executions.get(fingerprint)
            if execution is None:
                kind = item.get("pending_kind")
            elif execution["result"] is None and not execution["recoveryAttempts"]:
                kind = "tool_recovery"
            else:
                continue
            pending_for_step |= any(
                entry.get("kind") == kind and (
                    entry.get("fingerprint") == fingerprint or (
                        item["legacy"] and "fingerprint" not in entry and entry.get("callId") == item["callId"]
                    )
                )
                for entry in pending
            )
        if orphan and not pending_for_step:
            raise ToolExecutionInterrupted("interrupted: saved execution has no original result slot")
        if not pending_for_step and not slots.intersection(executions) and not budget_resume:
            if not snapshot.next and snapshot.values and "answer" in snapshot.values:
                return snapshot.values
            raise StaleGraphRun()
        resume = Command(resume=True) if snapshot.interrupts else None
        return graph.invoke(resume, config, durability="sync")

    def _settle_interrupt_locked(
        self,
        run: _Run,
        checkpoint: dict[str, Any] | None,
    ) -> None:
        unresolved = self._unresolved_entries(checkpoint)
        pending = checkpoint.get("pending") if isinstance(checkpoint, dict) else None
        has_pending = isinstance(pending, list) and bool(pending)
        if unresolved:
            if checkpoint is not None:
                checkpoint["phase"] = CheckpointPhase.WAITING
                self._save_checkpoint_locked(run.submission_id, checkpoint)
            run.executing = False
            self._bump_run_locked(run)
            self._condition.notify_all()
            return
        if checkpoint is not None:
            checkpoint["phase"] = (
                CheckpointPhase.READY_TO_RESUME if has_pending else CheckpointPhase.WAITING
            )
            self._save_checkpoint_locked(run.submission_id, checkpoint)
        run.executing = False
        self._bump_run_locked(run)
        if has_pending:
            # All decisions landed before interrupt handling; resume immediately.
            self._schedule_resume_locked(run)
        else:
            self._condition.notify_all()

    def _run_graph_worker(self, run: _Run, *, resume: bool) -> None:
        try:
            with self._lock:
                if run.cancel_requested:
                    raise RunCancelled()
                if run.shutdown_requested:
                    raise RunShutdown()
                record = self._load_submission_locked(run.submission_id)
                if record is None or record.get("status") in TERMINAL_STATUSES:
                    run.executing = False
                    run.ended = True
                    return
                if record.get("status") != "placed":
                    record["status"] = "placed"
                    self._save_submission_locked(run.submission_id, record)
                run.executing = True
                self._bump_run_locked(run)
                saver = self._saver
                if saver is None:
                    raise RuntimeError("adapter is not open")
                identity = self._tool_identity_locked(run)
                config_snapshot = record.get("configBytesBase64")
                config_version = record.get("configApplicationVersion")
                policy = record.get("toolPolicy")
                hook_pin = record.get("toolCallPolicy")
                hook_policy = ToolCallPolicy.from_dict(hook_pin) if hook_pin is not None else None
                model = self._submission_model(record)
            system_texts = (
                config_system_texts(base64.b64decode(config_snapshot, validate=True), config_version)
                if config_snapshot is not None
                else []
            )
            graph = build_agent_graph(
                self._config, saver, self, run, tool_identity=identity, system_texts=system_texts,
                policy=policy, hook_policy=hook_policy, model=model,
            )
            config = {"configurable": {"thread_id": str(run.submission_id)}}
            if resume:
                result = self._resume_graph(graph, config, run.submission_id, policy, hook_policy)
            else:
                result = graph.invoke(
                    {
                        "messages": [HumanMessage(content=run.prompt)],
                        "answer": "",
                        "usage": [],
                    },
                    config,
                    durability="sync",
                )
            with self._lock:
                record = self._load_submission_locked(run.submission_id)
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                if run.cancel_requested or (
                    record is not None and record.get("status") in TERMINAL_STATUSES
                ):
                    run.executing = False
                    run.ended = True
                    self._bump_run_locked(run)
                    return
                if run.shutdown_requested:
                    run.executing = False
                    self._bump_run_locked(run)
                    return
                if isinstance(result, dict) and "__interrupt__" in result:
                    self._settle_interrupt_locked(run, checkpoint)
                    return
                answer = result.get("answer") if isinstance(result, dict) else ""
                if not isinstance(answer, str):
                    answer = "" if answer is None else str(answer)
                usage = result.get("usage") if isinstance(result, dict) else None
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    record["status"] = "done"
                    record["answer"] = answer
                    record["reason"] = None
                    if isinstance(usage, list) and usage:
                        record["usage"] = usage
                    self._save_submission_locked(run.submission_id, record)
                if checkpoint is not None:
                    checkpoint["phase"] = CheckpointPhase.DONE
                    self._save_checkpoint_locked(run.submission_id, checkpoint)
                run.text = answer
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()
        except BudgetExhausted as exhausted:
            with self._lock:
                record = self._load_submission_locked(run.submission_id)
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    record["status"] = "unanswered"
                    record["answer"] = None
                    record["reason"] = exhausted.reason
                    self._save_submission_locked(run.submission_id, record)
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                if checkpoint is not None:
                    checkpoint["phase"] = CheckpointPhase.CLOSED
                    self._save_checkpoint_locked(run.submission_id, checkpoint)
                run.text = ""
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()
        except BudgetRetry:
            with self._lock:
                checkpoint = self._load_checkpoint_locked(run.submission_id) or self._new_checkpoint(
                    run.submission_id, run.prompt,
                )
                attempts = int(checkpoint.get("budgetRetryAttempts", 0) or 0) + 1
                checkpoint["budgetRetryAttempts"] = attempts
                if attempts > MAX_BUDGET_RETRY_ATTEMPTS:
                    checkpoint["budgetRetry"] = False
                    record = self._load_submission_locked(run.submission_id)
                    if record is not None and record.get("status") not in TERMINAL_STATUSES:
                        record["status"] = "unanswered"
                        record["answer"] = None
                        record["reason"] = "error"
                        self._save_submission_locked(run.submission_id, record)
                    checkpoint["phase"] = CheckpointPhase.CLOSED
                    self._save_checkpoint_locked(run.submission_id, checkpoint)
                    run.executing = False
                    run.ended = True
                    self._bump_run_locked(run)
                    self._condition.notify_all()
                    return
                checkpoint["budgetRetry"] = True
                checkpoint["phase"] = CheckpointPhase.RUNNING
                self._save_checkpoint_locked(run.submission_id, checkpoint)
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()
        except BudgetError:
            with self._lock:
                record = self._load_submission_locked(run.submission_id)
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    record["status"] = "unanswered"
                    record["answer"] = None
                    record["reason"] = "error"
                    self._save_submission_locked(run.submission_id, record)
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                if checkpoint is not None:
                    checkpoint["phase"] = CheckpointPhase.CLOSED
                    self._save_checkpoint_locked(run.submission_id, checkpoint)
                run.text = ""
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()
        except GraphInterrupt:
            with self._lock:
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                self._settle_interrupt_locked(run, checkpoint)
        except RunCancelled:
            with self._lock:
                run.executing = False
                if run.cancel_requested:
                    run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()
        except RunShutdown:
            with self._lock:
                run.executing = False
                self._bump_run_locked(run)
                self._condition.notify_all()
        except BaseException as error:  # noqa: BLE001 - keep worker failures isolated
            stale = isinstance(error, StaleGraphRun)
            if not stale:
                logger.error("langgraph run failed: %s", _safe_error_detail(error))
            with self._lock:
                record = self._load_submission_locked(run.submission_id)
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    record["status"] = "unanswered"
                    record["answer"] = None
                    record["reason"] = "shutdown" if stale else "error"
                    self._save_submission_locked(run.submission_id, record)
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                if checkpoint is not None:
                    checkpoint["phase"] = CheckpointPhase.CLOSED
                    self._save_checkpoint_locked(run.submission_id, checkpoint)
                run.executing = False
                run.ended = True
                self._bump_run_locked(run)
                self._condition.notify_all()

    def _restore_nonterminal_locked(self, submissions: dict[str, Any]) -> None:
        for key, record in submissions.items():
            if not isinstance(record, dict):
                continue
            if record.get("status") in TERMINAL_STATUSES:
                continue
            raw_id = record.get("submissionId", key)
            try:
                submission_id = int(raw_id)
            except (TypeError, ValueError):
                continue
            if submission_id in self._runs:
                continue
            run = _Run(
                submission_id, str(record.get("prompt", "")),
                record.get("requestId"), record.get("aggregateId"),
            )
            checkpoint = self._load_checkpoint_locked(submission_id)
            if checkpoint is None:
                if self._durable_resume and self._tool_executions(submission_id):
                    self._runs[submission_id] = run
                    self._schedule_resume_locked(run)
                    continue
                record["status"] = "unanswered"
                record["answer"] = None
                record["reason"] = "shutdown"
                self._save_submission_locked(submission_id, record)
                run.ended = True
                self._runs[submission_id] = run
                continue
            if checkpoint.get("budgetRetry"):
                self._runs[submission_id] = run
                self._schedule_resume_locked(run)
                continue
            unresolved = self._unresolved_entries(checkpoint)
            for entry in unresolved:
                call_id = entry.get("callId") or entry.get("id")
                run.tools[call_id] = {
                    "callId": call_id,
                    "name": entry.get("name", ""),
                    "kind": "model",
                    "parentCallId": None,
                    "status": "interrupted",
                    "arguments": entry.get("arguments") or {},
                }
            self._runs[submission_id] = run
            if unresolved:
                if checkpoint.get("phase") != CheckpointPhase.WAITING:
                    checkpoint["phase"] = CheckpointPhase.WAITING
                    self._save_checkpoint_locked(submission_id, checkpoint)
                continue
            phase = checkpoint.get("phase")
            if (
                phase in (CheckpointPhase.READY_TO_RESUME, CheckpointPhase.RESUMING) and checkpoint.get("pending")
                or self._durable_resume and self._tool_executions(submission_id)
            ):
                self._schedule_resume_locked(run)
                continue
            # A non-pending in-flight run cannot be resumed mid-model; settle honestly.
            record["status"] = "unanswered"
            record["answer"] = None
            record["reason"] = "shutdown"
            self._save_submission_locked(submission_id, record)
            checkpoint["phase"] = CheckpointPhase.CLOSED
            self._save_checkpoint_locked(submission_id, checkpoint)
            run.ended = True
