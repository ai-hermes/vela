#!/usr/bin/env python3
"""Run the Python reference adapter as a standalone Vela runtime.

Environment:

- ``VELA_API_TOKEN`` (required, ≥16 chars)
- ``VELA_HOST`` (default ``127.0.0.1``), ``VELA_PORT`` (default ``8787``)
- ``VELA_HARNESS_ID`` (default ``reference``)
- ``VELA_STATE_DIR`` (optional; enables the durable file state store)
- ``VELA_REFERENCE_PENDING=1`` (optional; enables pending/input support)
- ``VELA_REFERENCE_REQUEST_ID_MISMATCH=conflict|idempotent`` (default
  ``conflict``: same ``requestId`` with a different prompt/aggregate answers 409;
  ``idempotent`` mirrors the TCK §7.3 duplicate-requestId replay behaviour)

Usage::

    VELA_API_TOKEN=local-demo-token-change-me \\
    python3 sdk/python/examples/reference_server.py
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vela_runtime_sdk import (  # noqa: E402
    FileStateStore,
    MemoryStateStore,
    ReferenceAdapter,
    RuntimeServer,
)


def main() -> int:
    token = os.environ.get("VELA_API_TOKEN")
    if not token:
        print("VELA_API_TOKEN is required", file=sys.stderr)
        return 2
    host = os.environ.get("VELA_HOST", "127.0.0.1")
    port = int(os.environ.get("VELA_PORT", "8787"))
    harness = os.environ.get("VELA_HARNESS_ID", "reference")
    state_dir = os.environ.get("VELA_STATE_DIR")
    store = FileStateStore(state_dir) if state_dir else MemoryStateStore()
    enable_pending = os.environ.get("VELA_REFERENCE_PENDING", "") in ("1", "true", "yes")
    request_id_mismatch = os.environ.get("VELA_REFERENCE_REQUEST_ID_MISMATCH", "conflict")
    adapter = ReferenceAdapter(
        harness=harness,
        store=store,
        enable_pending=enable_pending,
        request_id_mismatch=request_id_mismatch,
    )
    server = RuntimeServer(adapter, token=token, host=host, port=port)
    server.start()
    print(
        json.dumps(
            {
                "event": "listening",
                "host": host,
                "port": server.port,
                "harness": harness,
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
