"""Per-submission tool audit journal for the proposed Runtime Protocol v2 §12."""

from __future__ import annotations

import logging
import os
import re
from typing import Any, Callable
from uuid import uuid4

from .errors import AdapterNotFoundError, HttpError
from .protocol import DEFAULT_TOOL_PAGE_LIMIT, MAX_TOOL_PAGE_LIMIT, ToolCallRecord
from .store import StateStore

_NAMESPACE = "tool-audit"
_MAX_INT64 = 2**63 - 1
_AUDITED_TOOLS = frozenset({"read", "write", "edit", "bash", "codemode", "tool_search", "echo"})
_CALL_ID = re.compile(r"[A-Za-z0-9_.:/-]{1,256}")
_RESULTS = {"blocked": "denied", "error": "failure", "aborted": "failure",
            "interrupted": "failure", "unavailable": "failure"}
_logger = logging.getLogger(__name__)
_State = dict[str, Any]


def parse_audit_sequence(value: Any) -> int:
    """Parse an unsigned decimal wire string in the nonnegative int64 range."""
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        digits = value.lstrip("0") or "0"
        if len(digits) <= 19 and (number := int(digits)) <= _MAX_INT64:
            return number
    raise ValueError("expected a nonnegative int64 decimal string")


class ToolAuditConflict(HttpError):
    def __init__(self, message: str, **fields: str) -> None:
        super().__init__(409, message)
        self.body = {"error": message, **fields}


class _Unchanged(Exception):
    """Return the snapshot from StateStore.update without rewriting its key."""


def _require_journal(state: _State | None) -> _State:
    if state is None:
        raise AdapterNotFoundError()
    return state


def _check_tail(state: _State, seq: int) -> None:
    if seq > state["highWatermark"]:
        raise ToolAuditConflict(
            "tool audit sequence exceeds high watermark",
            journalId=state["journalId"], highWatermark=str(state["highWatermark"]),
        )


class ToolAuditJournal:
    """Store each journal in one atomic StateStore entry.

    The adapter calls open for an admitted submission and append with registered,
    audited tools and stable, safe call IDs. On a False return it replays from
    its durable settlement source. It calls finalize once the submission and
    every eligible settlement are durable. Store locking is process-local.
    """

    def __init__(self, store: StateStore, *, capacity: int = 1024) -> None:
        self._store = store
        override = os.environ.get("VELA_TEST_AUDIT_JOURNAL_CAP")
        self._capacity = capacity if override is None else parse_audit_sequence(override)
        if type(self._capacity) is not int or not 1 <= self._capacity <= _MAX_INT64:
            raise ValueError("tool audit capacity must be a positive int64")
        self._fault = os.environ.get("VELA_TEST_AUDIT_FAULT")
        if self._fault not in (None, "fail_next_write", "crash_before_failure_flush"):
            raise ValueError("invalid VELA_TEST_AUDIT_FAULT")

    def _update(self, submission_id: int, mutate: Callable[[_State | None], _State]) -> _State:
        try:
            return self._store.update(_NAMESPACE, str(submission_id), mutate)
        except _Unchanged as unchanged:
            return unchanged.args[0]
        except ValueError:
            raise ToolAuditConflict("tool audit journal gap") from None

    def open(self, submission_id: int) -> str:
        """Register a known submission and return its stable journal ID."""
        def create(state: _State | None) -> _State:
            if state is not None:
                raise _Unchanged(state)
            return {
                "journalId": str(uuid4()), "highWatermark": 0, "finalSeq": None,
                "writeFailures": 0, "ackedThrough": 0, "events": {}, "gaps": [], "settled": {},
            }

        return self._update(submission_id, create)["journalId"]

    def append(self, submission_id: int, record: ToolCallRecord, *, recoverable: bool = True) -> bool:
        """Return True when handled, or False when the adapter should replay the settlement."""
        status = record.status
        if record.name not in _AUDITED_TOOLS:
            return True
        if status in ("interrupted", "unavailable") and recoverable:
            return True
        if status == "done":
            result = "failure" if record.isError else "success"
        elif status in _RESULTS:
            result = _RESULTS[status]
        else:
            return True
        if not _CALL_ID.fullmatch(record.callId):
            raise ValueError("tool audit callId must be a safe opaque identifier")
        ended_at = record.endedAt
        if ended_at is not None and (type(ended_at) is not int or ended_at < 0):
            raise ValueError("tool audit endedAt must be epoch milliseconds or None")
        fault = None

        def settle(previous: _State | None) -> _State:
            nonlocal fault
            state = _require_journal(previous)
            if record.callId in state["settled"]:
                raise _Unchanged(state)
            if state["finalSeq"] is not None:
                raise RuntimeError("tool audit journal is finalized")
            fault, self._fault = self._fault, None
            if fault is not None:
                raise OSError("injected tool audit write failure")
            seq = state["highWatermark"] + 1
            if seq > _MAX_INT64:
                raise OverflowError("tool audit sequence exhausted")
            events = state["events"]
            if len(events) < self._capacity:
                events[str(seq)] = {
                    "seq": str(seq), "callId": record.callId, "name": record.name,
                    "endedAt": ended_at, "status": status, "result": result,
                }
            else:
                gaps = state["gaps"]
                if gaps and gaps[-1][1] == seq - 1:
                    gaps[-1][1] = seq
                else:
                    gaps.append([seq, seq])
            state["settled"][record.callId] = True
            state["highWatermark"] = seq
            return state

        def count_failure(previous: _State | None) -> _State:
            state = _require_journal(previous)
            state["writeFailures"] = min(state["writeFailures"] + 1, _MAX_INT64)
            return state

        try:
            self._update(submission_id, settle)
        except OSError:
            if fault == "crash_before_failure_flush":
                os._exit(1)
            try:
                self._update(submission_id, count_failure)
            except (OSError, ToolAuditConflict, AdapterNotFoundError):
                _logger.error("tool-audit-write-failure-count-unpersisted")
            return False
        return True

    def finalize(self, submission_id: int) -> str:
        def finish(previous: _State | None) -> _State:
            state = _require_journal(previous)
            if state["finalSeq"] is not None:
                raise _Unchanged(state)
            state["finalSeq"] = state["highWatermark"]
            return state

        return str(self._update(submission_id, finish)["finalSeq"])

    def read(self, submission_id: int, *, after: int = 0, limit: int = DEFAULT_TOOL_PAGE_LIMIT) -> _State:
        if (type(after) is not int or type(limit) is not int
                or not 0 <= after <= _MAX_INT64 or not 1 <= limit <= MAX_TOOL_PAGE_LIMIT):
            raise ValueError("invalid tool audit page bounds")
        try:
            state = _require_journal(self._store.get(_NAMESPACE, str(submission_id)))
        except ValueError:
            raise ToolAuditConflict("tool audit journal gap") from None
        _check_tail(state, after)
        if after < state["ackedThrough"]:
            raise ToolAuditConflict("tool audit cursor was compacted")
        retained = state["events"]
        gap = next(((start, end) for start, end in state["gaps"] if end > after), None)
        high = state["highWatermark"]
        events = []
        seq = after + 1
        while seq <= high and len(events) < limit:
            if gap is not None and seq >= gap[0]:
                break
            event = retained.get(str(seq))
            if event is None:
                if events:
                    break
                raise ToolAuditConflict(
                    "tool audit journal gap",
                    journalId=state["journalId"], writeFailures=str(state["writeFailures"]),
                )
            events.append(event)
            seq += 1
        gap_count = gap[1] - seq + 1 if gap is not None and seq >= gap[0] else 0
        final = state["finalSeq"]
        return {
            "journalId": state["journalId"], "events": events,
            "highWatermark": str(high), "finalSeq": None if final is None else str(final),
            "writeFailures": str(state["writeFailures"]), "capacity": str(self._capacity),
            "retained": str(len(retained)), "droppedSinceSeq": str(seq) if gap_count else None,
            "droppedCount": str(gap_count),
        }

    def ack(self, submission_id: int, journal_id: str, through: int) -> str:
        if type(through) is not int or not 0 <= through <= _MAX_INT64:
            raise ValueError("invalid tool audit acknowledgement")

        def compact(previous: _State | None) -> _State:
            state = _require_journal(previous)
            if journal_id != state["journalId"]:
                raise ToolAuditConflict("tool audit journal mismatch", journalId=state["journalId"])
            _check_tail(state, through)
            acked = state["ackedThrough"]
            if through <= acked:
                raise _Unchanged(state)
            events = {seq: event for seq, event in state["events"].items() if int(seq) > through}
            gaps = [[max(start, through + 1), end] for start, end in state["gaps"] if end > through]
            removed = len(state["events"]) - len(events)
            removed += sum(max(0, min(end, through) - start + 1) for start, end in state["gaps"])
            if removed != through - acked:
                raise ToolAuditConflict(
                    "tool audit journal gap",
                    journalId=state["journalId"], writeFailures=str(state["writeFailures"]),
                )
            state.update(ackedThrough=through, events=events, gaps=gaps)
            return state

        return str(self._update(submission_id, compact)["ackedThrough"])
