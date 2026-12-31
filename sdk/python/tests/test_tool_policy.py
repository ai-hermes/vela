from __future__ import annotations

import hashlib
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tests.test_langgraph_adapter import HAVE_LANGGRAPH, ScriptedChatServer, wait_pending, wait_terminal

if HAVE_LANGGRAPH:
    from vela_langgraph_adapter import LangGraphAdapter, McpTool, ToolExecutionResult
    from vela_langgraph_adapter.graph import RunShutdown
    from vela_runtime_sdk import ConfigRef, InputRequest, SubmitRequest


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class ToolPolicyTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.model = ScriptedChatServer()
        self.addCleanup(self.model.close)

    def adapter(self, approvals="", pending=True, mcp_tools=(), mode="verify"):
        adapter = LangGraphAdapter(env={
            "VELA_LLM_BASE_URL": self.model.base_url,
            "VELA_LLM_MODEL": "mock-model",
            "VELA_LLM_API_KEY": "test-key",
            "VELA_WORKSPACE_ROOT": str(self.root / "workspace"),
            "VELA_STATE_DIR": str(self.root / "state"),
            "VELA_CONFIG_DIR": str(self.root),
            "VELA_DURABLE_PENDING": "1" if pending else "0",
            "VELA_APPROVAL_TOOLS": approvals,
            "VELA_LANGGRAPH_CONFIG_REVISION": mode,
        }, mcp_tools=mcp_tools)
        adapter.open()
        self.addCleanup(adapter.close)
        return adapter

    def request(self, key, config):
        data = json.dumps(config).encode()
        digest = hashlib.sha256(data).hexdigest()
        path = self.root / "revisions" / f"sha256-{digest}" / "config.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return SubmitRequest(key, "run", config=ConfigRef(key, f"sha256:{digest}")), path

    def offered(self, turn=-1):
        return {tool["function"]["name"] for tool in self.model.calls[turn]["body"].get("tools", [])}

    def test_mcp_aliases_denial_audit_and_pinned_approval_union(self):
        execute = Mock(return_value=ToolExecutionResult("looked up", False))
        delete = Mock()
        mcp = (
            McpTool("memory", "lookup", "find_key", "Find key", {}, execute),
            McpTool("memory", "delete", "delete_key", "Delete key", {}, delete),
            McpTool("memory-backup", "lookup", "find_backup", "Find backup", {}, Mock()),
            McpTool("memory-backup", "list", "list_backup", "List backups", {}, Mock()),
        )
        with self.assertRaisesRegex(ValueError, "ambiguous MCP"):
            self.adapter(mcp_tools=(mcp[0], mcp[0]))
        adapter = self.adapter("write", mcp_tools=mcp)
        request, path = self.request("pinned", {
            "toolConfig": {"allow": ["mcp:memory/*", "find_backup", "write"], "deny": ["mcp:memory/delete"]},
            "approvalConfig": {"tools": ["mcp:memory/lookup"], "future": None},
        })
        self.model.set_script([{"toolCalls": [
            {"id": "denied", "name": "delete_key", "arguments": {"secret": "private"}},
            {"id": "lookup", "name": "find_key"},
            {"id": "write", "name": "write", "arguments": {"path": "a.txt", "content": "approved"}},
        ]}, {"text": "done"}])
        sid = adapter.submit(request).submissionId
        pending = wait_pending(adapter, sid, 2).pendingInputs
        self.assertEqual({item["name"] for item in pending}, {"find_key", "write"})
        self.assertEqual(self.offered(), {"find_key", "find_backup", "write"})
        self.assertNotIn("toolPolicy", adapter.capabilities().features)
        progress, stop = [], threading.Event()
        adapter.progress(sid, lambda snapshot: (progress.extend(snapshot.tools), stop.set()), stop)
        rejection = next(row for row in progress if row["callId"] == "denied")
        self.assertEqual(rejection["diagnostics"][0]["code"], "tool_denied")
        self.assertTrue(rejection["isError"])
        adapter.close()
        path.unlink()
        reopened = self.adapter("read", mcp_tools=mcp, mode="echo")
        self.assertFalse(reopened.submit(request).created)
        with patch.object(reopened, "_retain_tool_result_locked", side_effect=RunShutdown):
            for item in pending:
                reopened.input(sid, InputRequest(item["id"], "approve", {}, item["id"]))
            reopened._runs[sid].thread.join(timeout=5)
            execute.assert_called_once_with({})
        reopened.close()
        finished = self.adapter(mcp_tools=mcp)
        self.assertEqual(wait_terminal(finished, sid).answer, "done")
        execute.assert_called_once_with({})
        delete.assert_not_called()
        self.assertEqual(self.offered(), {"find_key", "find_backup", "write"})
        history = finished.tool_calls(sid, 20).tools
        denied, = [row for row in history if row["callId"] == "denied"]
        self.assertEqual(denied["arguments"], {})
        self.assertEqual(denied["details"]["config"], request.config.to_dict())
        tool_message = next(row for row in self.model.calls[-1]["body"]["messages"]
                            if row.get("tool_call_id") == "denied")
        self.assertEqual(json.loads(tool_message["content"])["error"]["code"], "tool_denied")

    def test_empty_invalid_and_missing_approval_capability(self):
        adapter = self.adapter(pending=False)
        cases = (
            ({"toolConfig": {"allow": []}}, set(), "tool_denied"),
            ({"toolConfig": {"allow": None}}, set(), "tool_denied"),
            ({"approvalConfig": {"tools": ["read"]}}, {"bash", "read", "write", "edit", "publish_artifact"},
             "approval_required"),
        )
        for index, (config, offered, code) in enumerate(cases):
            with self.subTest(code=code):
                self.model.set_script([{"toolCalls": [{"id": "read", "name": "read"}]}, {"text": "done"}])
                request, _ = self.request(f"verify-{index}", config)
                sid = adapter.submit(request).submissionId
                self.assertEqual(wait_terminal(adapter, sid).answer, "done")
                self.assertEqual(self.offered(-2), offered)
                row, = adapter.tool_calls(sid, 10).tools
                self.assertEqual((row["status"], row["diagnostics"][0]["code"]), ("error", code))

    def test_protocol_intent_requires_approval_first_and_resumes(self):
        adapter = self.adapter()
        request, _ = self.request("event", {"approvalConfig": {"tools": ["wait_for_event"]}})
        self.model.set_script([{"toolCalls": [{
            "name": "wait_for_event", "id": "event", "arguments": {"source": "timer", "at": 1},
        }]}, {"text": "done"}])
        sid = adapter.submit(request).submissionId
        approval, = wait_pending(adapter, sid).pendingInputs
        self.assertEqual(approval["kind"], "tool_approval")
        adapter.input(sid, InputRequest("approve", "approve", {}, approval["id"]))
        intent, = wait_pending(adapter, sid).pendingInputs
        self.assertEqual((intent["kind"], intent["callId"]), ("event", approval["callId"]))
        self.assertNotEqual(intent["id"], approval["id"])
        adapter.close()
        reopened = self.adapter()
        reopened.input(sid, InputRequest("result", "result", {"output": "timer fired"}, intent["id"]))
        self.assertEqual(wait_terminal(reopened, sid).answer, "done")
