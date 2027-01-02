"""Small deterministic in-memory/file-backed reference adapter.

It is intentionally not a model client: a submission executes a scripted list of
:class:`ReferenceTurn` values (default: one text turn answering ``"ok"``). It exists
for SDK tests, local smoke runs and as a worked example of the adapter seam:

- durable submission idempotency/status/checkpoints through ``StateStore``;
- retained bounded tool records with stable pagination;
- cooperative cancellation (terminal ``unanswered`` + ``reason:"aborted"``);
- optional v2 pending/input (``enable_pending=True``): tool calls can park on
  ``tool_approval``/``subagent_call``/``event``/``clarification``/``custom`` and be
  resolved via ``POST /submissions/:id/input`` with idempotency receipts;
- restart recovery on ``FileStateStore``: ``close()`` leaves non-terminal work in the
  store, and ``open()`` restores pending entries, receipts, tool history, submission
  ids and scripted run checkpoints so ``wake``/``/input`` can resume after restart;
- honest capabilities: only implemented features are advertised (``durableResume`` and
  §7.6 ``modelSelection`` are true only for a durable store; ``inputInjection:"followUp"``
  only with pending).
"""

from __future__ import annotations

import hashlib
import logging
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Sequence

from .adapter import AdapterHealth, HarnessAdapter, SubmissionAdmission
from .errors import (
    AdapterBusyError,
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
)
from .protocol import (
    TERMINAL_STATUSES,
    AgentIdentity,
    CancelRequest,
    CancelResult,
    Capabilities,
    ConfigRef,
    InputRequest,
    InputResult,
    MODEL_SELECTION_ERROR_UNAVAILABLE,
    ModelRef,
    PendingInput,
    ProgressSnapshot,
    RunUsage,
    SubmitRequest,
    SubmissionRecord,
    ToolCallPage,
    ToolCallRecord,
    bound_pending_summary,
    bound_tool_record,
    build_capabilities,
    json_dumps_compact,
    paginate_tool_records,
    pending_arguments_max_bytes,
    run_state_for,
    stable_stringify,
    utf8_len,
)
from .store import FileStateStore, MemoryStateStore, StateStore

logger = logging.getLogger("vela_runtime_sdk.reference")

_SUBMISSIONS_NS = "submissions"
_REQUESTS_NS = "requests"
_TOOLS_NS = "tools"
_META_NS = "meta"
_NEXT_ID_KEY = "nextSubmissionId"


def _now_ms() -> int:
    return int(time.time() * 1000)


def _now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _request_digest(prompt: str, aggregate_id: str) -> str:
    canonical = stable_stringify({"prompt": prompt, "aggregateId": aggregate_id})
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _render_output(value: Any, artifacts: Any = None) -> str:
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


@dataclass
class ReferenceToolCall:
    name: str
    call_id: str | None = None
    arguments: dict[str, Any] = field(default_factory=dict)
    output: str | None = None
    is_error: bool = False
    error: str | None = None
    kind: str = "model"
    parent_call_id: str | None = None
    agent: dict[str, Any] | None = None
    details: Any = None
    structured_output: Any = None
    usage: dict[str, Any] | None = None
    pending_kind: str | None = None
    summary: str | None = None
    expires_at: int | None = None
    delay: float = 0.0


@dataclass
class ReferenceTurn:
    text: str = ""
    tool_calls: list[ReferenceToolCall] = field(default_factory=list)
    delay: float = 0.0


def _coerce_tool_call(value: ReferenceToolCall | dict[str, Any]) -> ReferenceToolCall:
    if isinstance(value, ReferenceToolCall):
        return value
    if not isinstance(value, dict):
        raise TypeError("tool call must be a ReferenceToolCall or dict")
    call_id = value.get("callId", value.get("call_id"))
    name = value.get("name")
    if not isinstance(name, str) or name == "":
        raise ValueError("tool call name is required")
    arguments = value.get("arguments", {})
    if not isinstance(arguments, dict):
        raise ValueError("tool call arguments must be a dict")
    return ReferenceToolCall(
        name=name,
        call_id=call_id,
        arguments=arguments,
        output=value.get("output"),
        is_error=bool(value.get("isError", value.get("is_error", False))),
        error=value.get("error"),
        kind=value.get("kind", "model"),
        parent_call_id=value.get("parentCallId", value.get("parent_call_id")),
        agent=value.get("agent"),
        details=value.get("details"),
        structured_output=value.get("structuredOutput", value.get("structured_output")),
        usage=value.get("usage"),
        pending_kind=value.get("pendingKind", value.get("pending_kind")),
        summary=value.get("summary"),
        expires_at=value.get("expiresAt", value.get("expires_at")),
        delay=float(value.get("delay", 0.0)),
    )


def _coerce_turn(value: ReferenceTurn | dict[str, Any]) -> ReferenceTurn:
    if isinstance(value, ReferenceTurn):
        return ReferenceTurn(
            text=value.text,
            tool_calls=[_coerce_tool_call(item) for item in value.tool_calls],
            delay=value.delay,
        )
    if not isinstance(value, dict):
        raise TypeError("turn must be a ReferenceTurn or dict")
    tool_calls = value.get("toolCalls", value.get("tool_calls", []))
    return ReferenceTurn(
        text=value.get("text", ""),
        tool_calls=[_coerce_tool_call(item) for item in tool_calls],
        delay=float(value.get("delay", 0.0)),
    )


def _tool_call_to_dict(tool_call: ReferenceToolCall) -> dict[str, Any]:
    return {
        "name": tool_call.name,
        "callId": tool_call.call_id,
        "arguments": tool_call.arguments,
        "output": tool_call.output,
        "isError": tool_call.is_error,
        "error": tool_call.error,
        "kind": tool_call.kind,
        "parentCallId": tool_call.parent_call_id,
        "agent": tool_call.agent,
        "details": tool_call.details,
        "structuredOutput": tool_call.structured_output,
        "usage": tool_call.usage,
        "pendingKind": tool_call.pending_kind,
        "summary": tool_call.summary,
        "expiresAt": tool_call.expires_at,
        "delay": tool_call.delay,
    }


def _turn_to_dict(turn: ReferenceTurn) -> dict[str, Any]:
    return {
        "text": turn.text,
        "delay": turn.delay,
        "toolCalls": [_tool_call_to_dict(tc) for tc in turn.tool_calls],
    }


class _Run:
    def __init__(
        self,
        submission_id: int,
        prompt: str,
        script: list[ReferenceTurn],
        run_state: dict[str, Any] | None = None,
    ) -> None:
        run_state = run_state or {}
        self.submission_id = submission_id
        self.prompt = prompt
        self.script = script
        self.cancel = threading.Event()
        self.cancel_requested = False
        self.shutdown_requested = False
        self.ended = False
        self.seq = 0
        self.text = str(run_state.get("text", ""))
        self.thinking = ""
        self.turn_index = int(run_state.get("turnIndex", 0) or 0)
        self.tool_index = int(run_state.get("toolIndex", 0) or 0)
        self.call_counter = int(run_state.get("callCounter", 0) or 0)
        self.tools: dict[str, dict[str, Any]] = {}
        self.thread: threading.Thread | None = None


class _Cancelled(Exception):
    pass


class _Shutdown(Exception):
    pass


class ReferenceAdapter(HarnessAdapter):
    """Deterministic adapter for tests, local smoke and adapter examples."""

    defer_config_validation = True
    defer_tool_call_policy_validation = True
    defer_model_validation = True

    def __init__(
        self,
        *,
        harness: str = "reference",
        store: StateStore | None = None,
        script: Sequence[ReferenceTurn | dict[str, Any]] | None = None,
        default_answer: str = "ok",
        model: str = "reference-model",
        enable_pending: bool = False,
        durable_resume: bool | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        if not isinstance(harness, str) or harness == "":
            raise ValueError("harness must be a non-empty string")
        self._harness_id = harness
        self._store = store if store is not None else MemoryStateStore()
        self._script: list[ReferenceTurn] | None = (
            [_coerce_turn(turn) for turn in script] if script is not None else None
        )
        self._default_answer = default_answer
        self._model = model
        self._enable_pending = enable_pending
        if isinstance(self._store, MemoryStateStore):
            self._durable_resume = False
        else:
            self._durable_resume = (
                durable_resume
                if durable_resume is not None
                else isinstance(self._store, FileStateStore)
            )
        self._clock = clock or _now_ms
        self._state = "closed"
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._runs: dict[int, _Run] = {}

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
            "configRevision": "echo",
            # §7.6 recovery needs durable persistence; memory-only runs do not declare it.
            "modelSelection": self._durable_resume,
        }
        if self._enable_pending:
            features["approvals"] = "live+decisions"
            features["subagentCalls"] = True
            features["eventWaits"] = True
            features["inputInjection"] = "followUp"
        return build_capabilities(self._harness_id, features)

    def open(self) -> AdapterHealth:
        with self._lock:
            if self._state == "closed":
                self._state = "ready"
                self._restore_nonterminal_locked()
            return self._health_locked()

    def close(self) -> None:
        with self._lock:
            self._state = "closed"
            runs = list(self._runs.values())
            for run in runs:
                if not run.cancel_requested:
                    run.shutdown_requested = True
                run.cancel.set()
            self._condition.notify_all()
        for run in runs:
            if run.thread is not None and run.thread.is_alive():
                run.thread.join(timeout=1.0)

    def health(self) -> AdapterHealth:
        with self._lock:
            return self._health_locked()

    def _health_locked(self) -> AdapterHealth:
        return AdapterHealth(state=self._state, harnessId=self._harness_id)

    def ready(self) -> None:
        with self._lock:
            if self._state in ("closed", "sleeping"):
                self._state = "ready"

    def prepare_sleep(self) -> None:
        with self._lock:
            for run in self._runs.values():
                if run.ended or run.cancel_requested or run.shutdown_requested:
                    continue
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                unresolved = self._unresolved_entries(checkpoint)
                if unresolved:
                    # Pending run is interrupted (no executing tool) and may sleep.
                    continue
                raise AdapterBusyError("Work remains")
            self._state = "sleeping"

    def wake(self) -> None:
        with self._lock:
            if self._state == "closed":
                raise AdapterUnsupportedError("cannot wake a closed adapter")
            self._state = "ready"
            self._condition.notify_all()

    # ------------------------------------------------------------------
    # Scripting helper
    # ------------------------------------------------------------------

    def set_script(self, script: Sequence[ReferenceTurn | dict[str, Any]] | None) -> None:
        """Replace the script used for submissions admitted from now on."""

        self._script = (
            [_coerce_turn(turn) for turn in script] if script is not None else None
        )

    def _script_for_prompt(self, prompt: str) -> list[ReferenceTurn]:
        if self._script is not None:
            return [
                ReferenceTurn(
                    text=turn.text,
                    tool_calls=[_coerce_tool_call(tc) for tc in turn.tool_calls],
                    delay=turn.delay,
                )
                for turn in self._script
            ]
        if prompt.startswith("echo:"):
            return [ReferenceTurn(text=prompt[len("echo:"):])]
        return [ReferenceTurn(text=self._default_answer)]

    # ------------------------------------------------------------------
    # Store helpers (callers hold self._lock)
    # ------------------------------------------------------------------

    def _load_submission_locked(self, submission_id: int) -> dict[str, Any] | None:
        value = self._store.get(_SUBMISSIONS_NS, str(submission_id))
        return value if isinstance(value, dict) else None

    def _save_submission_locked(self, submission_id: int, record: dict[str, Any]) -> None:
        record["updatedAt"] = self._clock()
        self._store.put(_SUBMISSIONS_NS, str(submission_id), record)

    def _load_checkpoint_locked(self, submission_id: int) -> dict[str, Any] | None:
        value = self._store.load_checkpoint(submission_id)
        return value if isinstance(value, dict) else None

    def _new_checkpoint(self, submission_id: int) -> dict[str, Any]:
        return {
            "version": 1,
            "phase": "active",
            "submissionId": submission_id,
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
            ).to_dict()
            for entry in self._unresolved_entries(checkpoint)
        ]

    def _append_tool_record_locked(self, submission_id: int, record: ToolCallRecord) -> None:
        records = self._store.get(_TOOLS_NS, str(submission_id))
        if not isinstance(records, list):
            records = []
        records.append(record.to_dict())
        self._store.put(_TOOLS_NS, str(submission_id), records)

    def _persist_run_cursor_locked(
        self,
        run: _Run,
        *,
        script: list[ReferenceTurn] | None = None,
    ) -> None:
        checkpoint = self._load_checkpoint_locked(run.submission_id) or self._new_checkpoint(
            run.submission_id
        )
        run_state = checkpoint.setdefault("run", {})
        if not isinstance(run_state, dict):
            run_state = {}
            checkpoint["run"] = run_state
        run_state.setdefault("prompt", run.prompt)
        if script is not None or not isinstance(run_state.get("script"), list):
            run_state["script"] = [_turn_to_dict(turn) for turn in (script or run.script)]
        run_state["turnIndex"] = run.turn_index
        run_state["toolIndex"] = run.tool_index
        run_state["callCounter"] = run.call_counter
        run_state["text"] = run.text
        self._save_checkpoint_locked(run.submission_id, checkpoint)

    def _start_run_locked(
        self,
        submission_id: int,
        record: dict[str, Any],
        checkpoint: dict[str, Any] | None,
    ) -> _Run | None:
        existing = self._runs.get(submission_id)
        if existing is not None and not existing.ended:
            return existing
        run_state = checkpoint.get("run") if isinstance(checkpoint, dict) else None
        if not isinstance(run_state, dict):
            return None
        script_values = run_state.get("script")
        if not isinstance(script_values, list):
            script_values = []
        try:
            script = [_coerce_turn(item) for item in script_values]
        except (TypeError, ValueError):
            return None
        prompt = str(run_state.get("prompt", record.get("prompt", "")))
        run = _Run(submission_id, prompt, script, run_state)
        self._runs[submission_id] = run
        thread = threading.Thread(
            target=self._execute_run,
            args=(run,),
            name=f"vela-reference-{submission_id}",
            daemon=True,
        )
        run.thread = thread
        thread.start()
        return run

    def _restore_nonterminal_locked(self) -> None:
        submissions = self._store.list(_SUBMISSIONS_NS)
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
            checkpoint = self._load_checkpoint_locked(submission_id)
            if checkpoint is None:
                checkpoint = self._new_checkpoint(submission_id)
                self._save_checkpoint_locked(submission_id, checkpoint)
            if not isinstance(checkpoint.get("run"), dict):
                # Legacy/non-checkpointed work cannot be restored; degrade honestly.
                record["status"] = "unanswered"
                record["answer"] = None
                record["reason"] = "shutdown"
                self._save_submission_locked(submission_id, record)
                continue
            if self._unresolved_entries(checkpoint):
                if checkpoint.get("phase") != "waiting":
                    checkpoint["phase"] = "waiting"
                    self._save_checkpoint_locked(submission_id, checkpoint)
                continue
            self._start_run_locked(submission_id, record, checkpoint)

    def _ensure_run_resumed_locked(
        self,
        submission_id: int,
        record: dict[str, Any],
    ) -> None:
        existing = self._runs.get(submission_id)
        if existing is not None and not existing.ended:
            self._condition.notify_all()
            return
        checkpoint = self._load_checkpoint_locked(submission_id)
        if checkpoint is None:
            return
        self._start_run_locked(submission_id, record, checkpoint)

    def _require_awake_locked(self, action: str) -> None:
        if self._state == "sleeping":
            raise HttpError(409, f"adapter is sleeping; wake before {action}")

    # ------------------------------------------------------------------
    # Admission / status
    # ------------------------------------------------------------------

    def submit(self, request: SubmitRequest) -> SubmissionAdmission:
        with self._lock:
            self._require_awake_locked("submit")
            return self._submit_locked(request)

    def _submit_locked(self, request: SubmitRequest) -> SubmissionAdmission:
        digest = _request_digest(request.prompt, request.aggregateId)
        existing = self._store.get(_REQUESTS_NS, request.requestId)
        if isinstance(existing, dict):
            submission_id = existing.get("submissionId")
            if isinstance(submission_id, int) and self._load_submission_locked(submission_id):
                return SubmissionAdmission(
                    submissionId=submission_id,
                    requestId=request.requestId,
                    created=False,
                )
        model = request.validated_model()
        if model is not None and not self._durable_resume:
            raise HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE)
        request.reject_unsupported_tool_call_policy()
        config = request.validated_config()
        if isinstance(existing, dict):
            # Stale index entry (submission record missing): drop it and re-admit.
            self._store.delete(_REQUESTS_NS, request.requestId)

        def allocate(previous: Any) -> int:
            return (int(previous) if isinstance(previous, int) else 0) + 1

        submission_id = self._store.update(_META_NS, _NEXT_ID_KEY, allocate)
        now = self._clock()
        record: dict[str, Any] = {
            "submissionId": submission_id,
            "requestId": request.requestId,
            "aggregateId": request.aggregateId,
            "promptDigest": digest,
            "prompt": request.prompt,
            "status": "queued",
            "answer": None,
            "reason": None,
            "config": config.to_dict() if config is not None else None,
            "model": model.to_dict() if model is not None else None,
            "usage": None,
            "createdAt": now,
            "updatedAt": now,
        }
        self._save_submission_locked(submission_id, record)
        self._store.put(
            _REQUESTS_NS,
            request.requestId,
            {
                "submissionId": submission_id,
                "digest": digest,
                "requestId": request.requestId,
            },
        )
        script = self._script_for_prompt(request.prompt)
        checkpoint = self._new_checkpoint(submission_id)
        checkpoint["run"] = {
            "prompt": request.prompt,
            "script": [_turn_to_dict(turn) for turn in script],
            "turnIndex": 0,
            "toolIndex": 0,
            "callCounter": 0,
            "text": "",
        }
        self._save_checkpoint_locked(submission_id, checkpoint)

        run = _Run(submission_id, request.prompt, script, checkpoint["run"])
        self._runs[submission_id] = run
        thread = threading.Thread(
            target=self._execute_run,
            args=(run,),
            name=f"vela-reference-{submission_id}",
            daemon=True,
        )
        run.thread = thread
        thread.start()
        return SubmissionAdmission(
            submissionId=submission_id,
            requestId=request.requestId,
            created=True,
        )

    def status(self, submission_id: int) -> SubmissionRecord | None:
        with self._lock:
            record = self._load_submission_locked(submission_id)
            if record is None:
                return None
            status = record.get("status", "queued")
            terminal = status in TERMINAL_STATUSES
            pending_wire: list[dict[str, Any]] | None = None
            state: str | None = None
            if not terminal:
                checkpoint = self._load_checkpoint_locked(submission_id)
                pending_wire = self._wire_pending(checkpoint)
                run = self._runs.get(submission_id)
                if run is not None and not run.ended:
                    state = run_state_for(
                        len(pending_wire),
                        list(run.tools.values()),
                    )
                elif pending_wire:
                    state = "interrupted"
                else:
                    state = "running"
            return SubmissionRecord(
                submissionId=submission_id,
                status=status,
                answer=record.get("answer"),
                reason=record.get("reason"),
                state=state,
                pendingInputs=pending_wire or None,
                usage=record.get("usage"),
                config=record.get("config"),
                requestId=record.get("requestId"),
                aggregateId=record.get("aggregateId"),
                model=record.get("model") if isinstance(record.get("model"), dict) else None,
            )

    # ------------------------------------------------------------------
    # Progress
    # ------------------------------------------------------------------

    def _build_snapshot_locked(self, run: _Run) -> ProgressSnapshot:
        checkpoint = self._load_checkpoint_locked(run.submission_id)
        pending_wire = self._wire_pending(checkpoint)
        tools = list(run.tools.values())
        return ProgressSnapshot(
            seq=run.seq,
            submissionId=run.submission_id,
            state=run_state_for(len(pending_wire), tools),
            thinking=run.thinking,
            text=run.text,
            tools=tools,
            updatedAt=_now_iso(),
            pendingInputs=pending_wire or None,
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
            run = self._runs.get(submission_id)
            if run is None or run.ended:
                status = record.get("status", "queued")
                if status in TERMINAL_STATUSES:
                    answer = record.get("answer")
                    emit(
                        ProgressSnapshot(
                            seq=1,
                            submissionId=submission_id,
                            state="waiting",
                            thinking="",
                            text=answer if isinstance(answer, str) else "",
                            tools=[],
                            updatedAt=_now_iso(),
                        )
                    )
                    return
                checkpoint = self._load_checkpoint_locked(submission_id)
                pending_wire = self._wire_pending(checkpoint)
                if pending_wire:
                    pending_tools = [
                        {
                            "callId": entry.get("callId") or entry["id"],
                            "name": entry["name"],
                            "status": "interrupted",
                            "arguments": entry.get("arguments") or {},
                        }
                        for entry in self._unresolved_entries(checkpoint)
                    ]
                    emit(
                        ProgressSnapshot(
                            seq=1,
                            submissionId=submission_id,
                            state="interrupted",
                            thinking="",
                            text="",
                            tools=pending_tools,
                            updatedAt=_now_iso(),
                            pendingInputs=pending_wire,
                        )
                    )
                    return
                emit(
                    ProgressSnapshot(
                        seq=1,
                        submissionId=submission_id,
                        state="running",
                        thinking="",
                        text="",
                        tools=[],
                        updatedAt=_now_iso(),
                    )
                )
                return

        last_seq = -1
        while True:
            with self._lock:
                snapshot = self._build_snapshot_locked(run)
                ended = run.ended
            if snapshot.seq != last_seq:
                emit(snapshot)
                last_seq = snapshot.seq
            if ended or stop.is_set():
                return
            with self._lock:
                if run.seq == last_seq and not run.ended and not stop.is_set():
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
            run = self._runs.get(submission_id)
            record["status"] = "unanswered"
            record["answer"] = None
            record["reason"] = "aborted"
            self._save_submission_locked(submission_id, record)
            checkpoint = self._load_checkpoint_locked(submission_id)
            if checkpoint is not None:
                checkpoint["phase"] = "closed"
                self._save_checkpoint_locked(submission_id, checkpoint)
            if run is not None:
                run.cancel_requested = True
                run.cancel.set()
            self._condition.notify_all()
            return CancelResult(state="aborted")

    # ------------------------------------------------------------------
    # Input / pending
    # ------------------------------------------------------------------

    def supports_input(self) -> bool:
        return self._enable_pending

    def input(self, submission_id: int, request: InputRequest) -> InputResult:
        with self._lock:
            if not self._enable_pending:
                raise AdapterUnsupportedError("not supported")
            input_injection = self.capabilities().features.get("inputInjection")
            if request.kind == "message" and not input_injection:
                raise AdapterUnsupportedError("not supported")
            if (
                request.kind == "message"
                and isinstance(request.payload, dict)
                and request.payload.get("mode") == "steer"
                and input_injection != "steer+followUp"
                and input_injection != "steer"
            ):
                raise HttpError(400, "inputInjection does not support steer")
            self._require_awake_locked("input")
            record = self._load_submission_locked(submission_id)
            if record is None:
                raise AdapterNotFoundError("submission not found")
            checkpoint = self._load_checkpoint_locked(submission_id)
            receipts = (
                checkpoint.get("receipts", {})
                if isinstance(checkpoint, dict) and isinstance(checkpoint.get("receipts"), dict)
                else {}
            )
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
                    input_id = f"in_{entry['id']}"
                    self._apply_decision_locked(
                        submission_id,
                        record,
                        checkpoint,
                        entry,
                        request,
                        digest,
                        input_id,
                    )
                    self._ensure_run_resumed_locked(submission_id, record)
                    return InputResult(inputId=input_id)
                mode = request.payload.get("mode", "followUp")
                active = self._runs.get(submission_id)
                if active is not None and not active.ended and mode == "reject":
                    raise HttpError(409, "conversation is busy")
                text = request.payload["text"]
                message_key = hashlib.sha256(
                    stable_stringify(
                        {
                            "submissionId": submission_id,
                            "idempotencyKey": request.idempotencyKey,
                        }
                    ).encode("utf-8")
                ).hexdigest()[:24]
                new_request_id = f"msg-{submission_id}-{message_key}"
                config = record.get("config")
                admission = self._submit_locked(
                    SubmitRequest(
                        requestId=new_request_id,
                        prompt=text,
                        aggregateId=str(record.get("aggregateId") or "default"),
                        config=ConfigRef.from_dict(config) if config is not None else None,
                        model=(
                            ModelRef.from_dict(record["model"])
                            if isinstance(record.get("model"), dict) else Ellipsis
                        ),
                    )
                )
                checkpoint = checkpoint or self._new_checkpoint(submission_id)
                receipts = checkpoint.setdefault("receipts", {})
                input_id = f"in_msg_{submission_id}_{len(receipts) + 1}"
                receipts[request.idempotencyKey] = {
                    "pendingId": None,
                    "kind": request.kind,
                    "idempotencyKey": request.idempotencyKey,
                    "digest": digest,
                    "inputId": input_id,
                    "outcome": "accepted",
                    "at": self._clock(),
                    "createdSubmissionId": admission.submissionId,
                }
                self._save_checkpoint_locked(submission_id, checkpoint)
                return InputResult(
                    inputId=input_id,
                    createdSubmissionId=admission.submissionId,
                )

            if request.target is None:
                raise HttpError(400, "target is required")
            entry = self._find_pending(checkpoint, request.target)
            if entry is None:
                raise AdapterNotFoundError("pending input not found")
            self._validate_decision_kind(entry.get("kind", ""), request.kind)
            if entry.get("decision") is not None:
                raise HttpError(409, "input already resolved")
            if record.get("status") in TERMINAL_STATUSES:
                raise HttpError(409, "submission is closed")
            input_id = f"in_{entry['id']}"
            self._apply_decision_locked(
                submission_id,
                record,
                checkpoint,
                entry,
                request,
                digest,
                input_id,
            )
            self._ensure_run_resumed_locked(submission_id, record)
            return InputResult(inputId=input_id)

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

    @staticmethod
    def _validate_decision_kind(pending_kind: str, input_kind: str) -> None:
        if input_kind in ("approve", "reject"):
            allowed = pending_kind == "tool_approval"
        elif input_kind == "result":
            allowed = pending_kind in ("subagent_call", "event")
        elif input_kind == "error":
            allowed = pending_kind in ("tool_approval", "subagent_call", "event")
        elif input_kind == "message":
            allowed = pending_kind == "clarification"
        elif input_kind == "custom":
            allowed = pending_kind == "custom"
        else:
            allowed = False
        if not allowed:
            raise HttpError(400, "input kind does not match pending kind")

    def _apply_decision_locked(
        self,
        submission_id: int,
        record: dict[str, Any],
        checkpoint: dict[str, Any] | None,
        entry: dict[str, Any],
        request: InputRequest,
        digest: str,
        input_id: str,
    ) -> None:
        if checkpoint is None:
            checkpoint = self._new_checkpoint(submission_id)
        decision = {
            "kind": request.kind,
            "payload": request.payload,
            "idempotencyKey": request.idempotencyKey,
            "digest": digest,
            "at": self._clock(),
        }
        entry["decision"] = decision
        unresolved = self._unresolved_entries(checkpoint)
        checkpoint["phase"] = "waiting" if unresolved else "ready_to_resume"
        receipts = checkpoint.setdefault("receipts", {})
        receipts[request.idempotencyKey] = {
            "pendingId": entry["id"],
            "kind": request.kind,
            "idempotencyKey": request.idempotencyKey,
            "digest": digest,
            "inputId": input_id,
            "outcome": "accepted",
            "at": self._clock(),
        }
        self._save_checkpoint_locked(submission_id, checkpoint)
        self._condition.notify_all()

    # ------------------------------------------------------------------
    # Run execution
    # ------------------------------------------------------------------

    def _bump_run_locked(self, run: _Run) -> None:
        run.seq += 1
        self._condition.notify_all()

    def _execute_run(self, run: _Run) -> None:
        try:
            with self._lock:
                if run.cancel_requested:
                    self._finalize_cancelled_locked(run)
                    return
                if run.shutdown_requested:
                    raise _Shutdown()
                record = self._load_submission_locked(run.submission_id)
                if record is not None:
                    record["status"] = "placed"
                    self._save_submission_locked(run.submission_id, record)
                self._persist_run_cursor_locked(run, script=run.script)
                self._bump_run_locked(run)

            while run.turn_index < len(run.script):
                turn = run.script[run.turn_index]
                if turn.delay > 0 and run.cancel.wait(turn.delay):
                    if run.cancel_requested:
                        raise _Cancelled()
                    raise _Shutdown()
                while run.tool_index < len(turn.tool_calls):
                    if run.cancel_requested:
                        raise _Cancelled()
                    if run.shutdown_requested:
                        raise _Shutdown()
                    tool_index = run.tool_index
                    call_index = run.call_counter
                    with self._lock:
                        self._persist_run_cursor_locked(run)
                    self._execute_tool_call(run, turn.tool_calls[tool_index], call_index)
                    with self._lock:
                        run.tool_index += 1
                        run.call_counter += 1
                        self._persist_run_cursor_locked(run)
                        self._bump_run_locked(run)
                    if run.cancel_requested:
                        raise _Cancelled()
                    if run.shutdown_requested:
                        raise _Shutdown()
                with self._lock:
                    if turn.text:
                        run.text += turn.text
                    run.turn_index += 1
                    run.tool_index = 0
                    self._persist_run_cursor_locked(run)
                    self._bump_run_locked(run)

            with self._lock:
                if run.cancel_requested:
                    self._finalize_cancelled_locked(run)
                    return
                if run.shutdown_requested:
                    raise _Shutdown()
                record = self._load_submission_locked(run.submission_id)
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    answer = run.text
                    record["status"] = "done"
                    record["answer"] = answer
                    record["reason"] = None
                    record["usage"] = [
                        RunUsage(
                            model=(
                                record["model"]["id"]
                                if isinstance(record.get("model"), dict) else self._model
                            ),
                            inputTokens=max(1, len(run.prompt)),
                            outputTokens=max(1, len(answer)),
                            requests=1,
                        ).to_dict()
                    ]
                    self._save_submission_locked(run.submission_id, record)
                run.ended = True
                self._bump_run_locked(run)
                if self._runs.get(run.submission_id) is run:
                    self._runs.pop(run.submission_id, None)
        except _Shutdown:
            with self._lock:
                self._abandon_for_shutdown_locked(run)
        except _Cancelled:
            with self._lock:
                self._finalize_cancelled_locked(run)
        except BaseException as error:  # noqa: BLE001 - keep the worker thread alive
            logger.error("reference run failed: %s: %s", type(error).__name__, error)
            with self._lock:
                record = self._load_submission_locked(run.submission_id)
                if record is not None and record.get("status") not in TERMINAL_STATUSES:
                    record["status"] = "unanswered"
                    record["answer"] = None
                    record["reason"] = "error"
                    self._save_submission_locked(run.submission_id, record)
                run.ended = True
                self._bump_run_locked(run)
                if self._runs.get(run.submission_id) is run:
                    self._runs.pop(run.submission_id, None)

    def _abandon_for_shutdown_locked(self, run: _Run) -> None:
        # close() stops worker threads without finalizing pending/interrupted work; the
        # record and checkpoint stay non-terminal so open()/input() can resume them.
        run.ended = True
        self._bump_run_locked(run)
        if self._runs.get(run.submission_id) is run:
            self._runs.pop(run.submission_id, None)

    def _finalize_cancelled_locked(self, run: _Run) -> None:
        record = self._load_submission_locked(run.submission_id)
        if record is not None and record.get("status") not in TERMINAL_STATUSES:
            record["status"] = "unanswered"
            record["answer"] = None
            record["reason"] = "aborted"
            self._save_submission_locked(run.submission_id, record)
        checkpoint = self._load_checkpoint_locked(run.submission_id)
        if checkpoint is not None and checkpoint.get("phase") != "closed":
            checkpoint["phase"] = "closed"
            self._save_checkpoint_locked(run.submission_id, checkpoint)
        run.ended = True
        self._bump_run_locked(run)
        if self._runs.get(run.submission_id) is run:
            self._runs.pop(run.submission_id, None)

    def _execute_tool_call(self, run: _Run, tool_call: ReferenceToolCall, index: int) -> None:
        call_id = tool_call.call_id or f"call_{run.submission_id}_{index}"
        started_at = self._clock()
        arguments = dict(tool_call.arguments)
        with self._lock:
            run.tools[call_id] = {
                "callId": call_id,
                "name": tool_call.name,
                "kind": tool_call.kind,
                "parentCallId": tool_call.parent_call_id,
                "status": "running",
                "arguments": arguments,
            }
            if tool_call.agent is not None:
                run.tools[call_id]["agent"] = tool_call.agent
            self._bump_run_locked(run)

        if tool_call.delay > 0 and run.cancel.wait(tool_call.delay):
            if run.shutdown_requested and not run.cancel_requested:
                raise _Shutdown()
            self._settle_tool_locked(
                run,
                call_id=call_id,
                name=tool_call.name,
                arguments=arguments,
                status="aborted",
                is_error=True,
                error="aborted",
                output_text="",
                started_at=started_at,
                tool_call=tool_call,
            )
            raise _Cancelled()

        if tool_call.pending_kind is not None:
            kind = tool_call.pending_kind
            if kind not in ("tool_approval", "clarification", "subagent_call", "event", "custom"):
                raise ValueError(f"unknown pending kind {kind!r}")
            try:
                serialized = json_dumps_compact(arguments)
            except (TypeError, ValueError):
                serialized = str(arguments)
            if utf8_len(serialized) > pending_arguments_max_bytes(kind):
                self._settle_tool_locked(
                    run,
                    call_id=call_id,
                    name=tool_call.name,
                    arguments=arguments,
                    status="error",
                    is_error=True,
                    error="arguments_too_large",
                    output_text="arguments_too_large: pending arguments exceed the protocol bound",
                    started_at=started_at,
                    tool_call=tool_call,
                )
                return
            decision = self._park_pending(run, tool_call, call_id, kind, arguments)
            if decision is None:
                if run.shutdown_requested and not run.cancel_requested:
                    raise _Shutdown()
                self._settle_tool_locked(
                    run,
                    call_id=call_id,
                    name=tool_call.name,
                    arguments=arguments,
                    status="aborted",
                    is_error=True,
                    error="aborted",
                    output_text="",
                    started_at=started_at,
                    tool_call=tool_call,
                )
                raise _Cancelled()
            status, is_error, error_text, output_text, final_arguments = self._apply_decision(
                tool_call, decision, arguments
            )
            self._settle_tool_locked(
                run,
                call_id=call_id,
                name=tool_call.name,
                arguments=final_arguments,
                status=status,
                is_error=is_error,
                error=error_text,
                output_text=output_text,
                started_at=started_at,
                tool_call=tool_call,
            )
            return

        output_text = (
            tool_call.output
            if tool_call.output is not None
            else f"{tool_call.name} ok"
        )
        is_error = tool_call.is_error
        error_text = (
            tool_call.error
            if tool_call.error is not None
            else (output_text if is_error else None)
        )
        self._settle_tool_locked(
            run,
            call_id=call_id,
            name=tool_call.name,
            arguments=arguments,
            status="error" if is_error else "done",
            is_error=is_error,
            error=error_text,
            output_text=output_text,
            started_at=started_at,
            tool_call=tool_call,
        )

    def _park_pending(
        self,
        run: _Run,
        tool_call: ReferenceToolCall,
        call_id: str,
        kind: str,
        arguments: dict[str, Any],
    ) -> dict[str, Any] | None:
        with self._lock:
            checkpoint = self._load_checkpoint_locked(run.submission_id) or self._new_checkpoint(
                run.submission_id
            )
            pending = checkpoint.setdefault("pending", [])
            entry = None
            for candidate in pending:
                if (
                    isinstance(candidate, dict)
                    and candidate.get("callId") == call_id
                    and candidate.get("kind") == kind
                    and candidate.get("name") == tool_call.name
                ):
                    entry = candidate
                    break
            if entry is None:
                pending_id = f"pi_{call_id}"
                existing_ids = {e.get("id") for e in pending if isinstance(e, dict)}
                if pending_id in existing_ids:
                    suffix = 2
                    while f"{pending_id}_{suffix}" in existing_ids:
                        suffix += 1
                    pending_id = f"{pending_id}_{suffix}"
                entry = {
                    "id": pending_id,
                    "kind": kind,
                    "callId": call_id,
                    "name": tool_call.name,
                    "arguments": arguments,
                    "summary": bound_pending_summary(tool_call.summary),
                    "createdAt": self._clock(),
                    "expiresAt": tool_call.expires_at,
                    "decision": None,
                }
                pending.append(entry)
                checkpoint["phase"] = "waiting"
                self._save_checkpoint_locked(run.submission_id, checkpoint)
            else:
                pending_id = entry["id"]
            if entry.get("decision") is not None:
                return entry["decision"]
            run.tools[call_id] = {
                "callId": call_id,
                "name": tool_call.name,
                "kind": tool_call.kind,
                "parentCallId": tool_call.parent_call_id,
                "status": "interrupted",
                "arguments": arguments,
            }
            self._bump_run_locked(run)

            while True:
                if run.cancel_requested or run.shutdown_requested:
                    return None
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                entry = self._find_pending(checkpoint, pending_id)
                if entry is not None and entry.get("decision") is not None:
                    return entry["decision"]
                self._condition.wait(timeout=0.1)

    @staticmethod
    def _apply_decision(
        tool_call: ReferenceToolCall,
        decision: dict[str, Any],
        arguments: dict[str, Any],
    ) -> tuple[str, bool, str | None, str, dict[str, Any]]:
        kind = decision.get("kind")
        payload = decision.get("payload")
        payload = payload if isinstance(payload, dict) else {}
        final_arguments = dict(arguments)
        if kind == "approve":
            override = payload.get("arguments")
            if isinstance(override, dict):
                final_arguments = dict(override)
            output = tool_call.output if tool_call.output is not None else f"{tool_call.name} ok"
            is_error = tool_call.is_error
            error = tool_call.error if tool_call.error is not None else (output if is_error else None)
            return ("error" if is_error else "done"), is_error, error, output, final_arguments
        if kind == "reject":
            reason = payload.get("reason")
            text = reason if isinstance(reason, str) and reason else "rejected"
            return "error", True, text, text, final_arguments
        if kind == "result":
            output_value = payload.get("output")
            artifacts = payload.get("artifacts")
            text = _render_output(output_value, artifacts)
            return "done", False, None, text, final_arguments
        if kind == "error":
            code = str(payload.get("code", "error"))
            message = str(payload.get("message", ""))
            text = f"{code}: {message}" if message else code
            return "error", True, text[:512], text, final_arguments
        if kind == "custom":
            text = _render_output(payload)
            return "done", False, None, text, final_arguments
        if kind == "message":
            text = str(payload.get("text", ""))
            return "done", False, None, text, final_arguments
        raise HttpError(400, "unsupported decision kind")

    def _settle_tool_locked(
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
        tool_call: ReferenceToolCall,
    ) -> None:
        ended_at = self._clock()
        duration = max(0, ended_at - started_at)
        record = ToolCallRecord(
            callId=call_id,
            name=name,
            kind=tool_call.kind,
            parentCallId=tool_call.parent_call_id,
            status=status,
            isError=is_error,
            error=error[:512] if isinstance(error, str) else None,
            arguments=arguments,
            output=[{"type": "text", "text": output_text}],
            diagnostics=[],
            startedAt=started_at,
            endedAt=ended_at,
            durationMs=duration,
            truncated=False,
            details=tool_call.details,
            structuredOutput=tool_call.structured_output,
            usage=tool_call.usage,
            agent=(
                AgentIdentity(
                    id=str(tool_call.agent.get("id", tool_call.agent.get("name", ""))),
                    name=str(tool_call.agent.get("name", tool_call.agent.get("id", ""))),
                    handoffFrom=tool_call.agent.get("handoffFrom"),
                    instructionsSummary=tool_call.agent.get("instructionsSummary"),
                )
                if isinstance(tool_call.agent, dict)
                else None
            ),
        )
        bounded = bound_tool_record(record)
        with self._lock:
            self._append_tool_record_locked(run.submission_id, bounded)
            run.tools[call_id] = {
                "callId": call_id,
                "name": name,
                "kind": tool_call.kind,
                "parentCallId": tool_call.parent_call_id,
                "status": status,
                "arguments": arguments,
                "output": output_text,
                "elapsedMs": duration,
            }
            if tool_call.agent is not None:
                run.tools[call_id]["agent"] = tool_call.agent
            self._bump_run_locked(run)
