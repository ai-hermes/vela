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


def has_tool_runtime_identity(tenant_id: str | None, agent_id: str | None) -> bool:
    return bool((tenant_id or "").strip(" \t\n\r\v\f") and (agent_id or "").strip(" \t\n\r\v\f"))


def make_tool_context(
    *,
    tenant_id: str | None,
    agent_id: str | None,
    aggregate_id: str | None,
    request_id: str | None,
    call_id: str | None,
) -> ToolContext | None:
    if has_tool_runtime_identity(tenant_id, agent_id) and request_id and call_id:
        # Escape lone surrogates as JSON.stringify does.
        payload = json_dumps_compact(
            [tenant_id, agent_id, aggregate_id, request_id, call_id]
        ).encode("utf-8", "backslashreplace")
        return ToolContext(call_id, hashlib.sha256(payload).hexdigest())
    return None


def tool_context(**identity):
    return bind_tool_context(make_tool_context(**identity))


@contextmanager
def bind_tool_context(invocation: ToolContext | None) -> Iterator[None]:
    token = _tool_context.set(invocation)
    try:
        yield
    finally:
        _tool_context.reset(token)
