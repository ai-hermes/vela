"""Invocation identity available to LangGraph tool bodies."""

from __future__ import annotations

import hashlib
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Iterator

from vela_runtime_sdk.protocol import json_dumps_compact


@dataclass(frozen=True)
class ToolContext:
    call_id: str
    idempotency_key: str


_tool_context: ContextVar[ToolContext | None] = ContextVar("tool_context", default=None)


def current_tool_context() -> ToolContext | None:
    return _tool_context.get()


@contextmanager
def tool_context(request_id: str | None, call_id: str | None) -> Iterator[None]:
    invocation = None
    if request_id and call_id:
        # Escape lone surrogates as JSON.stringify does.
        payload = json_dumps_compact([request_id, call_id]).encode("utf-8", "backslashreplace")
        invocation = ToolContext(call_id, hashlib.sha256(payload).hexdigest())
    token = _tool_context.set(invocation)
    try:
        yield
    finally:
        _tool_context.reset(token)
