"""Production path: ``examples/langgraph_server.py`` journals and serves tool audit.

The stock LangGraph server is the deployment entry point (Substrate image, TCK target).
With ``VELA_TOOL_AUDIT_ENABLED=1`` it must attach ``AuditedLangGraphAdapter`` and serve
the Runtime Protocol v2 §12 journal over HTTP with the TypeScript runtime's wire shape;
without the switch it must keep the plain adapter (no ``toolAuditJournal`` capability).
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.test_envelope import wait_for
from tests.test_langgraph_adapter import HAVE_LANGGRAPH, ScriptedChatServer

SERVER = Path(__file__).resolve().parents[1] / "examples" / "langgraph_server.py"
TOKEN = "langgraph-audit-e2e-token-0"


def request(port: int, method: str, path: str, body: dict | None = None) -> tuple[int, object]:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    headers = {"Authorization": f"Bearer {TOKEN}"}
    payload = None
    if body is not None:
        payload = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    connection.request(method, path, body=payload, headers=headers)
    response = connection.getresponse()
    raw = response.read()
    connection.close()
    if not raw:
        return response.status, None
    return response.status, json.loads(raw.decode("utf-8"))


@unittest.skipUnless(HAVE_LANGGRAPH, "LangGraph optional dependencies not installed")
class LangGraphServerAuditTests(unittest.TestCase):
    def setUp(self) -> None:
        self.model = ScriptedChatServer()
        self.addCleanup(self.model.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        workspace = self.root / "workspace"
        workspace.mkdir()
        (workspace / "audit.txt").write_text("audit payload", encoding="utf-8")
        self.workspace = workspace
        self.child: subprocess.Popen | None = None

    def _env(self, audit_enabled: bool) -> dict[str, str]:
        env = {key: value for key, value in os.environ.items() if not key.startswith("VELA_")}
        env.update({
            "VELA_API_TOKEN": TOKEN,
            "VELA_TENANT_ID": "audit-test",
            "VELA_AGENT_ID": "langgraph-audit",
            "VELA_HARNESS_ID": "langgraph-audit",
            "VELA_HOST": "127.0.0.1",
            "VELA_PORT": "0",
            "VELA_WORKSPACE_ROOT": str(self.workspace),
            "VELA_STATE_DIR": str(self.root / "state"),
            "VELA_LLM_BASE_URL": self.model.base_url,
            "VELA_LLM_MODEL": "mock-model",
            "VELA_LLM_API_KEY": "test-key",
        })
        if audit_enabled:
            env["VELA_TOOL_AUDIT_ENABLED"] = "1"
        return env

    def _start(self, audit_enabled: bool) -> int:
        self.child = subprocess.Popen(
            [sys.executable, "-B", str(SERVER)],
            cwd=str(Path(__file__).resolve().parents[1]),
            env=self._env(audit_enabled),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(self._stop)
        port = None
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            line = self.child.stdout.readline()
            if not line:
                break
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if event.get("event") == "listening":
                port = event["port"]
                break
        if port is None:
            stderr = self.child.stderr.read() if self.child.stderr else ""
            self.child.kill()
            raise AssertionError(f"langgraph server did not report listening\n{stderr[-2000:]}")
        self.port = port
        return port

    def _stop(self) -> None:
        child, self.child = self.child, None
        if child is None:
            return
        try:
            child.send_signal(signal.SIGTERM)
            child.wait(timeout=10)
        except Exception:
            child.kill()
        for pipe in (child.stdout, child.stderr):
            if pipe is not None:
                pipe.close()

    def _submit_and_wait_terminal(self) -> int:
        status, body = request(self.port, "POST", "/submissions", body={
            "requestId": "audit-e2e-request",
            "prompt": "read the audit file",
        })
        self.assertEqual(status, 202)
        submission_id = body["submissionId"]

        def terminal() -> str | None:
            status, record = request(self.port, "GET", f"/submissions/{submission_id}")
            if status != 200 or not isinstance(record, dict):
                return None
            status_value = record.get("status")
            return status_value if status_value in ("done", "unanswered") else None

        self.assertEqual(wait_for(terminal, timeout=10), "done")
        return submission_id

    def test_one_tool_call_produces_a_pullable_audit_record(self) -> None:
        self.model.set_script([
            {"toolCalls": [{"id": "call_probe", "name": "read", "arguments": {"path": "audit.txt"}}]},
            {"text": "audit done"},
        ])
        self._start(audit_enabled=True)
        submission_id = self._submit_and_wait_terminal()

        status, capabilities = request(self.port, "GET", "/capabilities")
        self.assertEqual(status, 200)
        self.assertIs(capabilities["features"]["toolAuditJournal"], True)

        status, page = request(self.port, "GET", f"/submissions/{submission_id}/tool-audit")
        self.assertEqual(status, 200)
        self.assertRegex(page["journalId"], r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$")
        self.assertEqual(page["highWatermark"], "1")
        self.assertEqual(page["finalSeq"], "1")
        self.assertEqual(page["writeFailures"], "0")
        self.assertEqual(len(page["events"]), 1)
        event = page["events"][0]
        self.assertEqual(event["seq"], "1")
        self.assertEqual(event["name"], "read")
        self.assertEqual(event["status"], "done")
        self.assertEqual(event["result"], "success")
        self.assertRegex(event["callId"], r"^call_[a-f0-9]{64}$")
        self.assertIsInstance(event["endedAt"], int)

        status, acked = request(self.port, "POST", f"/submissions/{submission_id}/tool-audit/ack", body={
            "journalId": page["journalId"],
            "through": "1",
        })
        self.assertEqual((status, acked), (200, {"ackedThrough": "1"}))

    def test_audit_switch_off_keeps_plain_adapter(self) -> None:
        self.model.set_script([{"text": "no tools"}])
        self._start(audit_enabled=False)
        status, capabilities = request(self.port, "GET", "/capabilities")
        self.assertEqual(status, 200)
        self.assertNotIn("toolAuditJournal", capabilities["features"])


if __name__ == "__main__":
    unittest.main()
