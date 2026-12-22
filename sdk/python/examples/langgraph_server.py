#!/usr/bin/env python3
"""Run the LangGraph adapter as a standalone Vela runtime.

Environment:

- ``VELA_API_TOKEN`` (required, >=16 chars)
- ``VELA_HOST`` (default ``127.0.0.1``), ``VELA_PORT``/``PORT`` (default ``8787``)
- ``VELA_HARNESS_ID`` (health identity, default ``langgraph``)
- ``VELA_WORKSPACE_ROOT`` (tool workspace), ``VELA_STATE_DIR`` (durable file store)
- ``VELA_LLM_BASE_URL`` / ``VELA_LLM_API_KEY`` / ``VELA_LLM_MODEL``
- ``VELA_APPROVAL_TOOLS`` (comma-separated local tools needing approval)
- ``VELA_DURABLE_PENDING`` (``1|true|yes|on`` enables pending/approval capabilities)

Usage::

    VELA_API_TOKEN=local-demo-token-change-me \\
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

from vela_langgraph_adapter import LangGraphAdapter, LangGraphConfig  # noqa: E402
from vela_runtime_sdk import RuntimeServer  # noqa: E402


def main() -> int:
    token = os.environ.get("VELA_API_TOKEN")
    if not token:
        print("VELA_API_TOKEN is required", file=sys.stderr)
        return 2
    host = os.environ.get("VELA_HOST", "127.0.0.1")
    raw_port = os.environ.get("VELA_PORT") or os.environ.get("PORT") or "8787"
    try:
        port = int(raw_port)
        config = LangGraphConfig.from_env()
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2
    adapter = LangGraphAdapter(config=config)
    server = RuntimeServer(adapter, token=token, host=host, port=port)
    server.start()
    listening_port = server.port
    print(
        json.dumps(
            {
                "event": "listening",
                "host": host,
                "port": listening_port,
                "address": {"host": host, "port": listening_port},
                "harness": config.harness_label,
                "harnessId": config.harness_id,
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
