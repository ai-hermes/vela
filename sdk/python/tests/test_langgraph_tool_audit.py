from __future__ import annotations

import json
import re
import tempfile
import threading
import unittest
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch

from tests.test_envelope import EnvelopeTestBase
from tests.test_langgraph_adapter import (
    HAVE_LANGGRAPH,
    ScriptedChatServer,
    wait_for,
    wait_pending,
    wait_terminal,
)
from vela_runtime_sdk import FileStateStore, InputRequest, MemoryStateStore, SubmitRequest
from vela_runtime_sdk.tool_audit import ToolAuditJournal

if HAVE_LANGGRAPH:
    from vela_langgraph_adapter import LangGraphAdapter, LangGraphConfig
    from vela_langgraph_adapter.graph import RunShutdown
    from vela_langgraph_adapter.tool_audit_bridge import AuditedLangGraphAdapter
    from vela_langgraph_adapter.tools import ToolExecutionResult


def journal_call_id(identity: str) -> str:
    """Journal call ID shape shared with the TypeScript runtime (``call_<sha256>``)."""
    return "call_" + sha256(identity.encode("utf-8", "surrogatepass")).hexdigest()


def tool(call_id, name="read", **arguments):
    return {"id": call_id, "name": name, "arguments": arguments}


def turn(*calls):
    return {"toolCalls": calls}


class FailingJournalStore(FileStateStore):
    def put(self, namespace, key, value):
        if namespace == "tool-audit" and value["highWatermark"] > 1:
            raise OSError("test journal append failure")
        super().put(namespace, key, value)


@unittest.skipUnless(HAVE_LANGGRAPH, "LangGraph optional dependencies not installed")
class LangGraphToolAuditTests(EnvelopeTestBase):
    def setUp(self):
        self.model = ScriptedChatServer()
        self.addCleanup(self.model.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.config = LangGraphConfig.from_env({
            "VELA_LLM_BASE_URL": self.model.base_url,
            "VELA_LLM_MODEL": "mock-model",
            "VELA_WORKSPACE_ROOT": str(root / "workspace"),
            "VELA_STATE_DIR": str(root / "state"),
            "VELA_CONFIG_DIR": str(root / "config"),
            "VELA_DURABLE_PENDING": "1",
            "VELA_APPROVAL_TOOLS": "write",
            "VELA_ARTIFACT_RETENTION_DAYS": "0",
        })
        super().setUp()

    def adapter_factory(self):
        return AuditedLangGraphAdapter(config=self.config)

    def reopen(self, *, store=None):
        adapter = AuditedLangGraphAdapter(config=self.config, store=store)
        adapter.open()
        self.addCleanup(adapter.close)
        return adapter

    def start_run(self, adapter=None):
        return (adapter or self.adapter).submit(SubmitRequest("audit", "audit tools")).submissionId

    def test_http_capability_page_and_ack(self):
        self.assertNotIn("toolAuditJournal", LangGraphAdapter(config=self.config).capabilities().features)
        with self.assertRaises(ValueError):
            AuditedLangGraphAdapter(config=self.config, store=MemoryStateStore())
        self.assertTrue(self.request("GET", "/capabilities").json()["features"]["toolAuditJournal"])
        (self.config.workspace_root / "present.txt").write_text("private result", encoding="utf-8")
        self.model.set_script([
            turn(tool("first", path="present.txt"), tool("second", path="missing.txt")),
            {"text": "done"},
        ])
        sid = self.start_run()
        self.assertEqual(wait_terminal(self.adapter, sid).answer, "done")
        path = f"/submissions/{sid}/tool-audit"
        first = self.request("GET", path + "?limit=1").json()
        self.assertEqual(first, self.request("GET", path + "?limit=1").json())
        event, = first["events"]
        self.assertEqual(event, {
            "seq": "1", "name": "read", "callId": journal_call_id("first"),
            "endedAt": self.adapter.tool_calls(sid, 50).tools[0]["endedAt"],
            "status": "done", "result": "success",
        })
        self.assertEqual((first["highWatermark"], first["finalSeq"]), ("2", "2"))
        for through in ("1", "1", "0"):
            ack = self.request("POST", path + "/ack", body={"journalId": first["journalId"], "through": through})
            self.assertEqual((ack.status, ack.json()), (200, {"ackedThrough": "1"}))
        self.assertEqual(self.request("GET", path).status, 409)
        second, = self.request("GET", path + "?after=1").json()["events"]
        self.assertEqual((second["seq"], second["callId"], second["result"]), ("2", journal_call_id("second"), "failure"))

    def test_approval_restart_and_wake_preserve_unacked_suffix(self):
        self.model.set_script([
            turn(tool("first", path="missing.txt"), tool("second", path="missing.txt")),
            turn(tool("approval", "write", path="output.txt", content="private contents")),
            {"text": "done"},
        ])
        sid = self.start_run()
        pending, = wait_pending(self.adapter, sid).pendingInputs
        self.adapter.prepare_sleep()
        journal = self.adapter.tool_audit_journal
        parked = journal.read(sid)
        self.assertEqual([event["callId"] for event in parked["events"]], [journal_call_id("first"), journal_call_id("second")])
        self.assertEqual(parked["highWatermark"], "2")
        self.assertIsNone(parked["finalSeq"])
        journal.ack(sid, parked["journalId"], 1)
        suffix = journal.read(sid, after=1)
        self.adapter.close()

        restarted = self.reopen()
        restarted.wake()
        journal = restarted.tool_audit_journal
        self.assertEqual(journal.read(sid, after=1), suffix)
        request = InputRequest("decision", "reject", {"reason": "private reason"}, pending["id"])
        receipt = restarted.input(sid, request)
        self.assertEqual(restarted.input(sid, request).inputId, receipt.inputId)
        self.assertEqual(wait_terminal(restarted, sid).answer, "done")
        final = journal.read(sid, after=1)
        self.assertEqual(final["journalId"], parked["journalId"])
        self.assertEqual((final["highWatermark"], final["finalSeq"]), ("3", "3"))
        self.assertEqual(final["events"][0], suffix["events"][0])
        denied = final["events"][1]
        self.assertEqual((denied["callId"], denied["status"], denied["result"]), (journal_call_id("approval"), "blocked", "denied"))
        self.assertNotIn("private", json.dumps(final))

    def test_cancelling_parked_approval_is_final(self):
        self.model.set_script([turn(tool("approval", "write", path="out", content="private"))])
        sid = self.start_run()
        wait_pending(self.adapter, sid)
        self.adapter.prepare_sleep()
        self.adapter.wake()
        journal = self.adapter.tool_audit_journal
        self.assertEqual(journal.read(sid)["events"], [])
        self.adapter.cancel(sid)
        final = journal.read(sid)
        self.assertEqual(final["finalSeq"], "1")
        self.assertEqual(final["events"], [{
            "seq": "1", "callId": journal_call_id("approval"), "name": "write", "status": "interrupted",
            "result": "failure", "endedAt": None,
        }])

    def test_cancellation_waits_for_in_flight_tool_settlement(self):
        entered, release = threading.Event(), threading.Event()

        def execute(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise AssertionError("tool settlement was not released")
            return ToolExecutionResult("output", False)

        self.model.set_script([turn(tool("running", path="missing.txt"))])
        with patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=execute):
            sid = self.start_run()
            try:
                self.assertTrue(entered.wait(5))
                self.adapter.cancel(sid)
                journal = self.adapter.tool_audit_journal
                page = journal.read(sid)
                self.assertIsNone(page["finalSeq"])
                self.assertEqual(page["events"], [])
            finally:
                release.set()
            wait_for(lambda: journal.read(sid)["finalSeq"])
            final = journal.read(sid)
        event, = final["events"]
        self.assertEqual((final["finalSeq"], event["status"], event["result"]), ("1", "aborted", "failure"))

    def test_disk_failure_does_not_fail_tool_or_seal_and_replays_on_restart(self):
        self.adapter.close()
        adapter = self.reopen(store=FailingJournalStore(self.config.state_dir))
        self.model.set_script([
            turn(tool("first", path="missing.txt"), tool("second", path="missing.txt")),
            {"text": "tool responses delivered"},
        ])
        sid = self.start_run(adapter)
        self.assertEqual(wait_terminal(adapter, sid).answer, "tool responses delivered")
        adapter._runs[sid].thread.join(timeout=5)
        self.assertFalse(adapter._runs[sid].thread.is_alive())
        journal = adapter.tool_audit_journal
        before = journal.read(sid)
        self.assertEqual((before["highWatermark"], before["finalSeq"]), ("1", None))
        self.assertGreater(int(before["writeFailures"]), 0)
        adapter.close()
        # Read the durable value before the replacement adapter retries the append.
        journal = ToolAuditJournal(FileStateStore(self.config.state_dir))
        self.assertEqual(journal.read(sid), before)
        restarted = self.reopen()
        recovered = restarted.tool_audit_journal.read(sid)
        self.assertEqual(recovered["journalId"], before["journalId"])
        self.assertEqual(recovered["writeFailures"], before["writeFailures"])
        self.assertEqual((recovered["highWatermark"], recovered["finalSeq"]), ("2", "2"))
        self.assertEqual(recovered["events"][0], before["events"][0])
        self.assertEqual([event["callId"] for event in recovered["events"]], [journal_call_id("first"), journal_call_id("second")])

    def test_replay_uses_committed_execution_even_when_tool_history_write_was_interrupted(self):
        self.model.set_script([turn(tool("provider id", path="missing.txt")), {"text": "done"}])
        with patch.object(self.adapter, "_retain_tool_result_locked", side_effect=RunShutdown):
            sid = self.start_run()
            self.adapter._runs[sid].thread.join(timeout=5)
            self.assertFalse(self.adapter._runs[sid].thread.is_alive())
        self.assertEqual(self.adapter.tool_calls(sid, 50).tools, [])
        self.adapter.close()
        restarted = self.reopen()
        self.assertEqual(wait_terminal(restarted, sid).answer, "done")
        final = restarted.tool_audit_journal.read(sid)
        event, = final["events"]
        self.assertTrue(re.fullmatch(r"call_[a-f0-9]{64}", event["callId"]))
        self.assertEqual((event["seq"], final["finalSeq"]), ("1", "1"))

    def test_provider_call_id_reused_by_distinct_invocations(self):
        self.model.set_script([
            turn(tool("reused", path="first.txt")),
            turn(tool("reused", path="second.txt")),
            {"text": "done"},
        ])
        sid = self.start_run()
        wait_terminal(self.adapter, sid)
        journal = self.adapter.tool_audit_journal
        final = journal.read(sid)
        first, second = final["events"]
        self.assertEqual((first["callId"], first["seq"], second["seq"]), (journal_call_id("reused"), "1", "2"))
        self.assertNotEqual(first["callId"], second["callId"])
        self.assertTrue(re.fullmatch(r"call_[a-f0-9]{64}", second["callId"]))
        journal.ack(sid, final["journalId"], 2)
        self.adapter.close()
        restarted = self.reopen()
        after_ack = restarted.tool_audit_journal.read(sid, after=2)
        self.assertEqual((after_ack["events"], after_ack["finalSeq"]), ([], "2"))
