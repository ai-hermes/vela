from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch
from uuid import UUID

from tests import test_envelope
from vela_runtime_sdk import FileStateStore, MemoryStateStore, ReferenceAdapter
from vela_runtime_sdk.protocol import ToolCallRecord
from vela_runtime_sdk.tool_audit import ToolAuditJournal


class JournalTests(unittest.TestCase):
    def test_final_settlements_and_metadata(self):
        journal = ToolAuditJournal(MemoryStateStore())
        journal.open(1)
        for status in ("pending", "running", "sleeping", "waiting", "interrupted", "unavailable"):
            journal.append(1, ToolCallRecord("recoverable-" + status, "echo", status=status))
        journal.append(1, ToolCallRecord("mcp", "mcp_search"))
        self.assertEqual(journal.read(1)["highWatermark"], "0")
        cases = [
            ("done", False, "success"), ("done", True, "failure"),
            ("blocked", False, "denied"), ("error", False, "failure"),
            ("aborted", False, "failure"), ("interrupted", False, "failure"),
            ("unavailable", False, "failure"),
        ]
        for i, (status, is_error, result) in enumerate(cases, 1):
            call_id = f"call-{i}"
            record = ToolCallRecord(
                call_id, "echo", status=status, isError=is_error, endedAt=1234,
                arguments={"secret": "value"}, output=[{"text": "private"}], error="detail",
            )
            journal.append(1, record, recoverable=False)
            journal.append(1, record, recoverable=False)
            self.assertEqual(journal.read(1, after=i - 1)["events"], [
                {"seq": str(i), "callId": call_id, "name": "echo", "endedAt": 1234,
                 "status": status, "result": result},
            ])
        self.assertIsNone(journal.read(1)["finalSeq"])
        self.assertEqual(journal.finalize(1), "7")
        self.assertEqual(journal.finalize(1), "7")

    def test_concurrent_writers_on_the_same_file_store(self):
        with tempfile.TemporaryDirectory() as root, ThreadPoolExecutor() as workers:
            left = ToolAuditJournal(FileStateStore(root))
            right = ToolAuditJournal(FileStateStore(root))
            journal_ids = list(workers.map(lambda journal: journal.open(1), (left, right)))
            self.assertEqual(journal_ids[0], journal_ids[1])

            def append(index: int) -> bool:
                journal = left if index % 2 else right
                return journal.append(1, ToolCallRecord(f"call-{index // 2}", "echo"))

            self.assertTrue(all(list(workers.map(append, range(20)))))
            events = right.read(1)["events"]
            self.assertEqual([event["seq"] for event in events], [str(n) for n in range(1, 11)])
            self.assertEqual(len({event["callId"] for event in events}), 10)

    def test_capacity_gaps_ack_and_resumed_writes(self):
        with patch.dict(os.environ, {"VELA_TEST_AUDIT_JOURNAL_CAP": "1"}):
            journal = ToolAuditJournal(MemoryStateStore())
        journal_id = journal.open(1)
        for call_id in ("first", "dropped", "also-dropped"):
            self.assertTrue(journal.append(1, ToolCallRecord(call_id, "echo")))
        page = journal.read(1, limit=1)
        self.assertEqual((page["capacity"], page["retained"], page["highWatermark"]), ("1", "1", "3"))
        self.assertEqual((page["droppedSinceSeq"], page["droppedCount"]), ("2", "2"))
        self.assertEqual(page["events"][0]["seq"], "1")
        self.assertEqual(journal.ack(1, journal_id, 1), "1")
        journal.append(1, ToolCallRecord("resumed", "echo"))
        journal.append(1, ToolCallRecord("dropped", "echo"))
        gap = journal.read(1, after=2)
        self.assertEqual((gap["events"], gap["droppedSinceSeq"], gap["droppedCount"]), ([], "3", "1"))
        self.assertEqual(journal.ack(1, journal_id, 3), "3")
        self.assertEqual(journal.finalize(1), "4")
        page = journal.read(1, after=3)
        self.assertEqual([event["callId"] for event in page["events"]], ["resumed"])
        self.assertEqual((page["droppedSinceSeq"], page["droppedCount"], page["finalSeq"]), (None, "0", "4"))

    def test_fault_replay_and_same_store_restart(self):
        with tempfile.TemporaryDirectory() as root:
            store = FileStateStore(root)
            record = ToolCallRecord("retry", "echo")
            journal = ToolAuditJournal(store)
            journal_id = journal.open(1)
            journal.append(1, ToolCallRecord("first", "echo"))
            for failures in ("1", "2"):
                with patch.dict(os.environ, {"VELA_TEST_AUDIT_FAULT": "fail_next_write"}):
                    journal = ToolAuditJournal(store)
                self.assertFalse(journal.append(1, record))
                page = journal.read(1)
                self.assertEqual(page["writeFailures"], failures)
                self.assertEqual(page["highWatermark"], "1")
                self.assertIsNone(page["finalSeq"])
            self.assertTrue(journal.append(1, record))
            journal.finalize(1)
            restarted = ToolAuditJournal(FileStateStore(root))
            self.assertEqual(restarted.open(1), journal_id)
            self.assertEqual(restarted.read(1), journal.read(1))
            self.assertEqual(restarted.ack(1, journal_id, 2), "2")
            restarted = ToolAuditJournal(FileStateStore(root))
            self.assertTrue(restarted.append(1, record))
            self.assertEqual(restarted.ack(1, journal_id, 1), "2")
            self.assertEqual(restarted.read(1, after=2)["events"], [])

    def test_process_crash_before_failure_flush(self):
        with tempfile.TemporaryDirectory() as root:
            journal = ToolAuditJournal(FileStateStore(root))
            journal.open(1)
            journal.append(1, ToolCallRecord("retained", "echo"))
            before = journal.read(1)
            code = (
                "import sys\n"
                "from vela_runtime_sdk import FileStateStore\n"
                "from vela_runtime_sdk.protocol import ToolCallRecord\n"
                "from vela_runtime_sdk.tool_audit import ToolAuditJournal\n"
                "ToolAuditJournal(FileStateStore(sys.argv[1])).append(1, ToolCallRecord('lost', 'echo'))\n"
                "sys.exit(2)\n"
            )
            crashed = subprocess.run(
                [sys.executable, "-c", code, root], timeout=10, capture_output=True,
                env={**os.environ, "VELA_TEST_AUDIT_FAULT": "crash_before_failure_flush"},
            )
            self.assertEqual(crashed.returncode, 1, crashed.stderr)
            restarted = ToolAuditJournal(FileStateStore(root))
            self.assertEqual(restarted.read(1), before)
            self.assertTrue(restarted.append(1, ToolCallRecord("lost", "echo")))
            self.assertEqual(restarted.finalize(1), "2")


class _AuditAdapter(ReferenceAdapter):
    def __init__(self):
        super().__init__()
        self.tool_audit_journal = ToolAuditJournal(MemoryStateStore())

    def capabilities(self):
        caps = super().capabilities()
        caps.features["toolAuditJournal"] = True
        return caps


class ToolAuditHTTPTests(test_envelope.EnvelopeTestBase):
    adapter_factory = _AuditAdapter
    path = "/submissions/1/tool-audit"

    def test_read_confirm_and_conflicts(self):
        journal = self.adapter.tool_audit_journal
        journal_id = journal.open(1)
        UUID(journal_id)
        for name in ("read", "echo"):
            journal.append(1, ToolCallRecord(name, name))
        self.assertTrue(self.request("GET", "/capabilities").json()["features"]["toolAuditJournal"])
        first = self.request("GET", self.path + "?limit=1")
        self.assertEqual(first.status, 200)
        self.assertEqual(first.json()["events"][0]["seq"], "1")
        self.assertEqual(self.request("GET", self.path + "?limit=1").json(), first.json())

        def ack(through, identity=journal_id):
            return self.request("POST", self.path + "/ack", body={"journalId": identity, "through": through})

        for through in ("1", "1", "0"):
            response = ack(through)
            self.assertEqual((response.status, response.json()), (200, {"ackedThrough": "1"}))
        second = self.request("GET", self.path + "?after=1&limit=1")
        self.assertEqual([event["seq"] for event in second.json()["events"]], ["2"])
        tail = {"error": "tool audit sequence exceeds high watermark",
                "journalId": journal_id, "highWatermark": "2"}
        conflicts = [
            (ack("1", journal.open(2)), {"error": "tool audit journal mismatch", "journalId": journal_id}),
            (ack("3"), tail), (self.request("GET", self.path + "?after=3"), tail),
            (self.request("GET", self.path), {"error": "tool audit cursor was compacted"}),
        ]
        for response, body in conflicts:
            self.assertEqual((response.status, response.json()), (409, body))

    def test_auth_unknown_submission_and_invalid_wire_values(self):
        journal_id = self.adapter.tool_audit_journal.open(1)
        for method, suffix in (("GET", ""), ("POST", "/ack")):
            self.assertEqual(self.request(method, self.path + suffix, token=None).status, 401)
            self.assertEqual(self.request(method, self.path + suffix, token="incorrect").status, 401)
            body = {"journalId": journal_id, "through": "0"} if suffix else None
            self.assertEqual(self.request(method, "/submissions/9/tool-audit" + suffix, body=body).status, 404)
        for query in ("after=-1", "after=9223372036854775808", "after=1&after=2", "limit=0", "limit=201"):
            self.assertEqual(self.request("GET", self.path + "?" + query).status, 400)
        for through in (0, "-1", "9223372036854775808"):
            body = {"journalId": journal_id, "through": through}
            self.assertEqual(self.request("POST", self.path + "/ack", body=body).status, 400)
        raw = '{"journalId":"different","through":"1","through":"0"}'
        self.assertEqual(self.request("POST", self.path + "/ack", raw=raw).status, 400)


class DisabledToolAuditHTTPTests(test_envelope.EnvelopeTestBase):
    def test_default_adapter_has_no_audit_capability_or_routes(self):
        self.assertFalse(self.request("GET", "/capabilities").json()["features"].get("toolAuditJournal"))
        self.assertEqual(self.request("GET", "/submissions/1/tool-audit").status, 404)
        self.assertEqual(self.request("POST", "/submissions/1/tool-audit/ack").status, 404)
