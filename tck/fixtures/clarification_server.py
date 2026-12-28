"""Serve a scripted clarification through the Python SDK runtime envelope."""

import json
import os
import signal
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from vela_runtime_sdk import FileStateStore, ReferenceAdapter, RuntimeServer


def main() -> None:
    host = os.environ["VELA_HOST"]
    adapter = ReferenceAdapter(
        harness="tck-clarification",
        store=FileStateStore(os.environ["VELA_STATE_DIR"]),
        enable_pending=True,
        script=[
            {
                "toolCalls": [
                    {
                        "name": "tck_ask",
                        "pendingKind": "clarification",
                        "arguments": {"question": "Which city?"},
                        "summary": "Which city?",
                    }
                ]
            },
            {"text": "Clarification received."},
        ],
    )
    stopping = threading.Event()

    def stop(_signum: int, _frame: object) -> None:
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with RuntimeServer(
        adapter,
        token=os.environ["VELA_API_TOKEN"],
        host=host,
        port=int(os.environ["VELA_PORT"]),
    ) as server:
        print(
            json.dumps({"event": "listening", "address": {"host": host, "port": server.port}}),
            flush=True,
        )
        stopping.wait()


if __name__ == "__main__":
    main()
