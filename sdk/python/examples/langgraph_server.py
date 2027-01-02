#!/usr/bin/env python3
"""Run the LangGraph adapter as a standalone Vela runtime or Substrate Actor.

Environment:

- ``VELA_API_TOKEN`` (required, >=16 chars)
- ``VELA_HOST`` (default ``127.0.0.1``), ``VELA_PORT``/``PORT`` (default ``8787``)
- ``VELA_HARNESS_ID`` (health identity, default ``langgraph``)
- ``VELA_TENANT_ID`` / ``VELA_AGENT_ID`` (binding identity for tool idempotency)
- ``VELA_ACTOR_METADATA_DIR`` (mounted Actor metadata, enables Actor mode)
- ``VELA_HARNESS_PREFIX`` (required in Actor mode)
- ``VELA_WORKSPACE_ROOT`` (tool workspace), ``VELA_STATE_DIR`` (durable file store)
- ``VELA_LLM_BASE_URL`` / ``VELA_LLM_API_KEY`` / ``VELA_LLM_MODEL``
- ``VELA_LLM_AVAILABLE_MODELS`` (comma-separated model IDs selectable per submission;
  the default ``VELA_LLM_MODEL`` is always available)
- ``VELA_APPROVAL_TOOLS`` (comma-separated local tools needing approval)
- ``VELA_DURABLE_PENDING`` (``1|true|yes|on`` enables pending/approval capabilities)
- ``VELA_TOOL_AUDIT_ENABLED`` (``1`` enables the Runtime Protocol v2 §12 tool audit
  journal; requires ``VELA_STATE_DIR``; mirrors the TypeScript runtime's switch)

Usage::

    VELA_API_TOKEN=local-demo-token-change-me \\
    VELA_TENANT_ID=demo VELA_AGENT_ID=langgraph-demo \\
    VELA_LLM_BASE_URL=http://127.0.0.1:9000/v1 VELA_LLM_MODEL=mock-model \\
    python3 sdk/python/examples/langgraph_server.py
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vela_langgraph_adapter import HARNESS_LABEL, LangGraphAdapter  # noqa: E402
from vela_langgraph_adapter.tool_audit_bridge import AuditedLangGraphAdapter  # noqa: E402
from vela_runtime_sdk import RuntimeServer  # noqa: E402


def _build_adapter(harness_id: str | None) -> LangGraphAdapter:
    """Build the production adapter, attaching the audit journal via the TS-side switch.

    ``VELA_TOOL_AUDIT_ENABLED=1`` mirrors ``runtime/src/server.ts``: settlements are
    journaled only when the operator enables it. Audited mode needs a persistent state
    store (``VELA_STATE_DIR``); without one the adapter refuses to start so a deployment
    cannot silently drop audit records.
    """
    if os.environ.get("VELA_TOOL_AUDIT_ENABLED") == "1":
        return AuditedLangGraphAdapter(harness_id=harness_id)
    return LangGraphAdapter(harness_id=harness_id)


def main() -> int:
    token = os.environ.get("VELA_API_TOKEN")
    if not token:
        print("VELA_API_TOKEN is required", file=sys.stderr)
        return 2
    host = os.environ.get("VELA_HOST", "127.0.0.1")
    raw_port = os.environ.get("VELA_PORT") or os.environ.get("PORT") or "8787"
    try:
        port = int(raw_port)
        server = RuntimeServer(
            adapter_factory=_build_adapter,
            token=token,
            host=host,
            port=port,
        )
    except (OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 2
    if not all(
        os.environ.get(name, "").strip(" \t\n\r\v\f")
        for name in ("VELA_TENANT_ID", "VELA_AGENT_ID")
    ):
        print(
            json.dumps({
                "event": "tool_idempotency_disabled",
                "message": (
                    "Tool idempotency uses submission identity (tenantId and agentId) from the control plane when available. "
                    "The VELA_TENANT_ID and VELA_AGENT_ID fallback is unavailable for submissions without stored identity."
                ),
            }),
            file=sys.stderr,
            flush=True,
        )
    server.start()
    listening_port = server.port
    print(
        json.dumps(
            {
                "event": "listening",
                "host": host,
                "port": listening_port,
                "address": {"host": host, "port": listening_port},
                "harness": HARNESS_LABEL,
                "harnessId": server.adapter.harness_id,
            }
        ),
        flush=True,
    )
    done = threading.Event()

    def stop(_signum: int, _frame: object) -> None:
        done.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        while not done.wait(timeout=0.5):
            pass
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
