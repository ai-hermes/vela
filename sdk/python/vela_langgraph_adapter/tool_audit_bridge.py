"""Opt-in LangGraph adapter for Runtime Protocol v2 §12 tool audit."""

from __future__ import annotations

import logging
import threading
from hashlib import sha256
from typing import Any

from vela_runtime_sdk.adapter import AdapterHealth
from vela_runtime_sdk.errors import AdapterNotFoundError
from vela_runtime_sdk.protocol import (
    DEFAULT_TOOL_PAGE_LIMIT,
    TERMINAL_STATUSES,
    Capabilities,
    ToolCallRecord,
)
from vela_runtime_sdk.store import MemoryStateStore
from vela_runtime_sdk.tool_audit import ToolAuditConflict, ToolAuditJournal

from .adapter import _SUBMISSIONS_NS, _TOOLS_NS, LangGraphAdapter, _Run
from .tools import LOCAL_TOOL_DEFINITIONS

_LOCAL_NAMES = frozenset(tool["function"]["name"] for tool in LOCAL_TOOL_DEFINITIONS)
_SETTLED = frozenset({"done", "blocked", "error", "aborted"})
_RECOVERABLE = frozenset({"interrupted", "unavailable"})
_DENIAL_CODES = frozenset({"tool_denied", "approval_required"})
_CALL_ID_PREFIX = "call_"
_logger = logging.getLogger(__name__)


def _journal_call_id(identity: str) -> str:
    """Stable opaque call ID matching the TypeScript runtime's journal format.

    The TypeScript adapters settle with ``call_<sha256(identity)>`` (see
    ``runtime/src/tool-audit-journal.ts``); the TCK requires that shape for every
    audited target, and user-data-derived identities must never leak verbatim.
    """
    return _CALL_ID_PREFIX + sha256(identity.encode("utf-8", "surrogatepass")).hexdigest()


def _call_identity(submission_id: int, row: dict[str, Any]) -> str:
    prefix = f"submission:{submission_id}/call:"
    ref = (row.get("adapter") or {}).get("ref")
    if isinstance(ref, str) and ref.startswith(prefix):
        return ref[len(prefix):]
    return row["callId"]


class _LangGraphJournal(ToolAuditJournal):
    def __init__(self, adapter: AuditedLangGraphAdapter, *, capacity: int) -> None:
        super().__init__(adapter._store, capacity=capacity)
        self._adapter = adapter

    def read(
        self, submission_id: int, *, after: int = 0, limit: int = DEFAULT_TOOL_PAGE_LIMIT,
    ) -> dict[str, Any]:
        with self._adapter._lock:
            self._adapter._replay_audit_locked(submission_id)
            return super().read(submission_id, after=after, limit=limit)


class AuditedLangGraphAdapter(LangGraphAdapter):
    """Pass this adapter to ``RuntimeServer`` with a persistent ``StateStore``.

    Tool history and committed execution results are the replay source. The
    latter can survive a crash between committing a result and retaining its
    history. The SDK Journal owns durable sequence allocation, ACK and dedup.
    """

    def __init__(self, *, audit_capacity: int = 1024, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        if isinstance(self._store, MemoryStateStore):
            raise ValueError("LangGraph tool audit requires a persistent state store")
        self.tool_audit_journal = _LangGraphJournal(self, capacity=audit_capacity)
        # Cache completed appends only within this process. A restart replays
        # from durable results, including ones whose Journal write failed.
        self._audit_seen: dict[int, set[str]] = {}
        self._audit_sealed: set[int] = set()

    def capabilities(self) -> Capabilities:
        capabilities = super().capabilities()
        capabilities.features["toolAuditJournal"] = True
        return capabilities

    def open(self) -> AdapterHealth:
        with self._lock:
            was_closed = self._state == "closed"
            health = super().open()
            if was_closed:
                self._recover_audit_locked()
            return health

    def wake(self) -> None:
        with self._lock:
            super().wake()
            self._recover_audit_locked()

    def _save_submission_locked(self, submission_id: int, record: dict[str, Any]) -> None:
        super()._save_submission_locked(submission_id, record)
        if record["status"] == "queued" or record["status"] in TERMINAL_STATUSES:
            self._try_replay_audit_locked(submission_id)

    def _retain_tool_result_locked(
        self, run: _Run, result: dict[str, Any], *, deduplicate: bool,
    ) -> bool:
        retained = super()._retain_tool_result_locked(run, result, deduplicate=deduplicate)
        self._try_replay_audit_locked(run.submission_id)
        return retained

    def _run_graph_worker(self, run: _Run, *, resume: bool) -> None:
        try:
            super()._run_graph_worker(run, resume=resume)
        finally:
            with self._lock:
                if run.thread is threading.current_thread():
                    # Cancel and close can commit a terminal submission before
                    # the worker records the result of the tool it was stopping.
                    self._try_replay_audit_locked(run.submission_id, worker_finished=True)

    def _recover_audit_locked(self) -> None:
        try:
            submissions = self._store.list(_SUBMISSIONS_NS)
        except (OSError, ValueError):
            _logger.error("langgraph-tool-audit-recovery-unavailable")
            return
        for key in submissions:
            if key.isascii() and key.isdecimal():
                submission_id = int(key)
                if submission_id not in self._audit_sealed:
                    self._try_replay_audit_locked(submission_id)

    def _try_replay_audit_locked(self, submission_id: int, *, worker_finished: bool = False) -> None:
        try:
            self._replay_audit_locked(submission_id, worker_finished=worker_finished)
        except (OSError, ValueError, RuntimeError, ToolAuditConflict, AdapterNotFoundError):
            _logger.error("langgraph-tool-audit-replay-unavailable submission=%d", submission_id)

    def _replay_audit_locked(self, submission_id: int, *, worker_finished: bool = False) -> None:
        submission = self._load_submission_locked(submission_id)
        if submission is None:
            raise AdapterNotFoundError()
        if submission_id in self._audit_sealed:
            return
        run = self._runs.get(submission_id)
        can_seal = submission["status"] in TERMINAL_STATUSES and (
            worker_finished or run is None or run.thread is None or not run.thread.is_alive()
        )
        journal = self.tool_audit_journal
        journal.open(submission_id)
        seen = self._audit_seen.setdefault(submission_id, set())
        for record in self._audit_records_locked(submission_id, can_seal):
            if record.callId in seen:
                continue
            if not journal.append(submission_id, record, recoverable=not can_seal):
                return  # Stop here so later settlements cannot overtake this one.
            seen.add(record.callId)
        if can_seal:
            journal.finalize(submission_id)
            self._audit_sealed.add(submission_id)
            del self._audit_seen[submission_id]

    def _audit_records_locked(self, submission_id: int, can_seal: bool) -> list[ToolCallRecord]:
        executions = self._tool_executions(submission_id)
        history = self._store.get(_TOOLS_NS, str(submission_id)) or []
        checkpoint = self._load_checkpoint_locked(submission_id) or {}
        pending = checkpoint.get("pending") or []
        rejected = {
            (entry["callId"], entry["name"]): entry["decision"]["at"]
            for entry in pending
            if entry.get("kind") == "tool_approval" and (entry.get("decision") or {}).get("kind") == "reject"
        }
        committed = {
            entry["callIdentity"]: entry["result"]
            for entry in executions.values()
            if entry["result"] is not None
        }
        rows = [*history, *committed.values()]
        eligible = _SETTLED | _RECOVERABLE if can_seal else _SETTLED
        records: dict[str, ToolCallRecord] = {}
        for row in rows:
            name, status = row["name"], row["status"]
            if name not in _LOCAL_NAMES or status not in eligible:
                continue
            identity = _call_identity(submission_id, row)
            call_id = _journal_call_id(identity)
            prior = records.get(call_id)
            if prior is not None and (prior.status in _SETTLED or status in _RECOVERABLE):
                continue
            ended_at = row.get("endedAt")
            rejected_at = rejected.get((row["callId"], name))
            diagnostics = row.get("diagnostics") or []
            if status == "error" and (
                any(item.get("code") in _DENIAL_CODES for item in diagnostics)
                or (rejected_at is not None and ended_at is not None and ended_at >= rejected_at
                    and identity not in committed)
                or (row.get("error") == "approval_required: approvals are not supported")
            ):
                status = "blocked"
            records[call_id] = ToolCallRecord(
                callId=call_id, name=name, status=status, isError=row.get("isError", False), endedAt=ended_at,
            )
        if can_seal:
            # The host may close a checkpoint while a started invocation or
            # approval is still unresolved. Only then is the interruption final.
            for entry in [*executions.values(), *pending]:
                name = entry.get("name")
                if name in _LOCAL_NAMES:
                    execution = executions.get(entry.get("fingerprint")) or entry
                    call_id = _journal_call_id(execution.get("callIdentity") or entry["callId"])
                    records.setdefault(call_id, ToolCallRecord(callId=call_id, name=name, status="interrupted"))
        return sorted(records.values(), key=lambda record: (record.endedAt is None, record.endedAt or 0))
