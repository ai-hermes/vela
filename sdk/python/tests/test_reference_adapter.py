from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from vela_runtime_sdk import (
    AdapterBusyError,
    AdapterNotFoundError,
    AdapterUnsupportedError,
    ConfigRef,
    FileStateStore,
    HttpError,
    MemoryStateStore,
    ModelRef,
    ReferenceAdapter,
    ReferenceToolCall,
    ReferenceTurn,
    SubmitRequest,
    ToolCallPage,
)
from vela_runtime_sdk.protocol import (
    MAX_TOOL_RECORD_BYTES,
    InputRequest,
    parse_input_request,
)


def wait_for(predicate, timeout: float = 3.0, interval: float = 0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition was not met before timeout")


def wait_terminal(adapter: ReferenceAdapter, submission_id: int):
    def check():
        record = adapter.status(submission_id)
        if record is not None and record.status in ("done", "unanswered"):
            return record
        return None

    return wait_for(check)


def wait_pending(adapter: ReferenceAdapter, submission_id: int):
    def check():
        record = adapter.status(submission_id)
        if record is not None and record.pendingInputs:
            return record
        return None

    return wait_for(check)


class ReferenceAdapterLifecycleTests(unittest.TestCase):
    def test_lifecycle_open_ready_sleep_wake_close(self) -> None:
        adapter = ReferenceAdapter()
        self.assertEqual(adapter.health().state, "closed")
        caps = adapter.capabilities().to_dict()
        self.assertEqual(caps["harness"], "reference")
        self.assertEqual(caps["features"]["cancel"], "cooperative")
        self.assertTrue(caps["features"]["toolCallHistory"])
        self.assertTrue(caps["features"]["suspend"])
        self.assertNotIn("approvals", caps["features"])

        self.assertEqual(adapter.open().state, "ready")
        self.assertEqual(adapter.open().state, "ready")
        adapter.ready()
        self.assertEqual(adapter.health().state, "ready")
        adapter.prepare_sleep()
        self.assertEqual(adapter.health().state, "sleeping")
        adapter.ready()
        self.assertEqual(adapter.health().state, "ready")
        adapter.prepare_sleep()
        adapter.wake()
        self.assertEqual(adapter.health().state, "ready")
        adapter.wake()
        adapter.close()
        self.assertEqual(adapter.health().state, "closed")
        adapter.close()

    def test_pending_capabilities_are_opt_in(self) -> None:
        adapter = ReferenceAdapter(enable_pending=True)
        features = adapter.capabilities().to_dict()["features"]
        self.assertEqual(features["approvals"], "live+decisions")
        self.assertTrue(features["subagentCalls"])
        self.assertTrue(features["eventWaits"])
        self.assertEqual(features["inputInjection"], "followUp")
        self.assertNotIn("artifacts", features)
        self.assertTrue(adapter.supports_input())
        self.assertFalse(ReferenceAdapter().supports_input())
        default_features = ReferenceAdapter().capabilities().to_dict()["features"]
        for key in (
            "approvals",
            "subagentCalls",
            "eventWaits",
            "inputInjection",
            "artifacts",
            "handoff",
            "agentIdentity",
        ):
            self.assertNotIn(key, default_features)
        self.assertFalse(default_features["durableResume"])
        self.assertIs(default_features["modelSelection"], False)
        self.assertNotIn("submissionIdentity", default_features)

    def test_capabilities_are_static_before_open(self) -> None:
        adapter = ReferenceAdapter()
        adapter.capabilities()
        self.assertEqual(adapter.health().state, "closed")


class ReferenceAdapterSubmissionTests(unittest.TestCase):
    def test_submit_idempotency_usage_and_config(self) -> None:
        adapter = ReferenceAdapter(script=[{"text": "hello"}])
        adapter.open()
        config = ConfigRef(revisionId="rev_1", digest="sha256:abc")
        first = adapter.submit(
            SubmitRequest(requestId="req-1", prompt="p", aggregateId="agg", config=config)
        )
        self.assertTrue(first.created)
        again = adapter.submit(
            SubmitRequest(requestId="req-1", prompt="p", aggregateId="agg")
        )
        self.assertFalse(again.created)
        self.assertEqual(again.submissionId, first.submissionId)

        # Duplicate requestId is idempotent regardless of prompt/aggregate/config (v2 §7.3).
        for request in (
            SubmitRequest(requestId="req-1", prompt="different", aggregateId="agg"),
            SubmitRequest(requestId="req-1", prompt="p", aggregateId="other"),
            SubmitRequest(requestId="req-1", prompt="ignored", model={"invalid": True}),
            SubmitRequest(
                requestId="req-1",
                prompt="different",
                aggregateId="other",
                config=ConfigRef(revisionId="rev_2", digest="sha256:other"),
            ),
        ):
            duplicate = adapter.submit(request)
            self.assertFalse(duplicate.created)
            self.assertEqual(duplicate.submissionId, first.submissionId)

        record = wait_terminal(adapter, first.submissionId)
        self.assertEqual(record.status, "done")
        self.assertEqual(record.answer, "hello")
        self.assertEqual(record.config, config.to_dict())
        self.assertEqual(record.state, None)
        self.assertIsNone(record.pendingInputs)
        self.assertIsNotNone(record.usage)
        self.assertEqual(len(record.usage), 1)
        usage = record.usage[0]
        self.assertEqual(usage["model"], "reference-model")
        self.assertGreater(usage["inputTokens"], 0)
        self.assertGreater(usage["outputTokens"], 0)
        self.assertEqual(usage["requests"], 1)
        self.assertNotIn("cachedInputTokens", usage)
        self.assertNotIn("reasoningTokens", usage)
        self.assertNotIn("artifacts", record.to_dict())
        self.assertIsNone(adapter.status(999))
        adapter.close()

    def test_model_requires_model_selection_capability_and_replays_first(self) -> None:
        adapter = ReferenceAdapter()
        adapter.open()
        self.addCleanup(adapter.close)
        selected = ModelRef(provider="reference", id="chosen-model")
        with self.assertRaises(HttpError) as ctx:
            adapter.submit(SubmitRequest("mem-model", "p", model=selected))
        self.assertEqual((ctx.exception.status, str(ctx.exception)), (400, "model not available"))
        with self.assertRaises(HttpError) as ctx:
            adapter.submit(SubmitRequest("mem-invalid", "p", model={"provider": ""}))
        self.assertEqual((ctx.exception.status, str(ctx.exception)), (400, "invalid model"))
        # First rejection leaves no submission or request index behind.
        self.assertIsNone(adapter.status(1))
        self.assertEqual(adapter._store.list("submissions"), {})
        self.assertEqual(adapter._store.list("requests"), {})
        self.assertIsNone(adapter._store.get("meta", "nextSubmissionId"))

        # Existing requestId replays before model validation, even with an invalid model.
        admitted = adapter.submit(SubmitRequest("mem-replay", "p"))
        replay = adapter.submit(
            SubmitRequest("mem-replay", "ignored", model={"invalid": True}),
        )
        self.assertFalse(replay.created)
        self.assertEqual(replay.submissionId, admitted.submissionId)
        wait_terminal(adapter, admitted.submissionId)

    def test_durable_reference_declares_model_selection_and_persists_model(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            adapter = ReferenceAdapter(store=FileStateStore(temp), script=[{"text": "ok"}])
            adapter.open()
            self.assertIs(adapter.capabilities().features["modelSelection"], True)
            selected = ModelRef("reference", "chosen-model")
            admitted = adapter.submit(SubmitRequest("durable-model", "p", model=selected))
            done = wait_terminal(adapter, admitted.submissionId)
            self.assertEqual(done.model, selected.to_dict())
            self.assertEqual(done.usage[0]["model"], "chosen-model")
            adapter.close()

            reopened = ReferenceAdapter(store=FileStateStore(temp))
            reopened.open()
            self.addCleanup(reopened.close)
            restored = reopened.status(admitted.submissionId)
            self.assertEqual(restored.model, selected.to_dict())

    def test_default_duplicate_request_id_replays_existing_submission(self) -> None:
        adapter = ReferenceAdapter()
        adapter.open()
        first = adapter.submit(SubmitRequest(requestId="req-idem", prompt="first"))
        duplicate = adapter.submit(
            SubmitRequest(
                requestId="req-idem",
                prompt="ignored duplicate",
                aggregateId="other",
                config=ConfigRef(revisionId="rev_b", digest="sha256:b"),
            )
        )
        self.assertEqual(duplicate.submissionId, first.submissionId)
        self.assertFalse(duplicate.created)
        record = wait_terminal(adapter, first.submissionId)
        self.assertEqual(record.answer, "ok")
        self.assertIsNone(record.config)
        adapter.close()

    def test_config_is_not_compared_on_duplicate_request_id(self) -> None:
        adapter = ReferenceAdapter()
        adapter.open()
        first = adapter.submit(
            SubmitRequest(
                requestId="req-config",
                prompt="p",
                config=ConfigRef(revisionId="rev_a", digest="sha256:a"),
            )
        )
        duplicate = adapter.submit(
            SubmitRequest(
                requestId="req-config",
                prompt="p",
                config=ConfigRef(revisionId="rev_b", digest="sha256:b"),
            )
        )
        self.assertEqual(duplicate.submissionId, first.submissionId)
        self.assertFalse(duplicate.created)
        record = wait_terminal(adapter, first.submissionId)
        self.assertEqual(record.config, {"revisionId": "rev_a", "digest": "sha256:a"})
        adapter.close()

    def test_tool_records_and_pagination(self) -> None:
        adapter = ReferenceAdapter(
            script=[
                {
                    "toolCalls": [
                        {"callId": "c1", "name": "read", "arguments": {"path": "a"}, "output": "A"},
                        {
                            "callId": "c2",
                            "name": "bash",
                            "arguments": {"command": "echo b"},
                            "output": "B",
                        },
                    ]
                },
                {
                    "toolCalls": [
                        {
                            "callId": "c3",
                            "name": "bash",
                            "arguments": {"command": "false"},
                            "isError": True,
                            "error": "failed",
                        }
                    ]
                },
                {"text": "final-answer"},
            ]
        )
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-tools", prompt="run tools"))
        record = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(record.answer, "final-answer")

        page = adapter.tool_calls(admission.submissionId, 50)
        self.assertIsInstance(page, ToolCallPage)
        self.assertEqual([tool["callId"] for tool in page.tools], ["c1", "c2", "c3"])
        self.assertIsNone(page.nextCursor)
        self.assertEqual(page.tools[0]["arguments"], {"path": "a"})
        self.assertEqual(page.tools[0]["output"], [{"type": "text", "text": "A"}])
        self.assertEqual(page.tools[1]["name"], "bash")
        self.assertTrue(page.tools[2]["isError"])
        self.assertEqual(page.tools[2]["status"], "error")
        self.assertEqual(page.tools[2]["error"], "failed")
        for tool in page.tools:
            for key in (
                "callId",
                "name",
                "kind",
                "parentCallId",
                "status",
                "isError",
                "error",
                "arguments",
                "output",
                "diagnostics",
                "startedAt",
                "endedAt",
                "durationMs",
                "truncated",
            ):
                self.assertIn(key, tool)

        first = adapter.tool_calls(admission.submissionId, 1)
        self.assertEqual([t["callId"] for t in first.tools], ["c1"])
        self.assertIsNotNone(first.nextCursor)
        second = adapter.tool_calls(admission.submissionId, 1, first.nextCursor)
        self.assertEqual([t["callId"] for t in second.tools], ["c2"])
        third = adapter.tool_calls(admission.submissionId, 1, second.nextCursor)
        self.assertEqual([t["callId"] for t in third.tools], ["c3"])
        self.assertIsNone(third.nextCursor)

        with self.assertRaises(HttpError) as ctx:
            adapter.tool_calls(admission.submissionId, 1, "not-a-valid-cursor")
        self.assertEqual(ctx.exception.status, 400)
        with self.assertRaises(AdapterNotFoundError):
            adapter.tool_calls(999, 50)
        adapter.close()

    def test_progress_stream_snapshots_and_terminal_replay(self) -> None:
        adapter = ReferenceAdapter(script=[{"text": "late-answer", "delay": 0.05}])
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-progress", prompt="go"))
        stop = threading.Event()
        snapshots = []
        adapter.progress(admission.submissionId, snapshots.append, stop)
        self.assertGreaterEqual(len(snapshots), 1)
        seqs = [snapshot.seq for snapshot in snapshots]
        self.assertEqual(seqs, sorted(seqs))
        self.assertEqual(len(seqs), len(set(seqs)))
        self.assertTrue(all(s.submissionId == admission.submissionId for s in snapshots))
        self.assertTrue(all(s.state in ("running", "waiting", "interrupted") for s in snapshots))
        self.assertIn("late-answer", snapshots[-1].text)

        replay = []
        adapter.progress(admission.submissionId, replay.append, stop)
        self.assertEqual(len(replay), 1)
        self.assertEqual(replay[0].text, "late-answer")
        self.assertEqual(replay[0].seq, 1)

        with self.assertRaises(AdapterNotFoundError):
            adapter.progress(999, lambda _snap: None, stop)
        adapter.close()

    def test_unknown_script_echo_and_default_answer(self) -> None:
        adapter = ReferenceAdapter()
        adapter.open()
        echo = adapter.submit(SubmitRequest(requestId="echo", prompt="echo:hello world"))
        self.assertEqual(wait_terminal(adapter, echo.submissionId).answer, "hello world")
        default = adapter.submit(SubmitRequest(requestId="default", prompt="anything"))
        self.assertEqual(wait_terminal(adapter, default.submissionId).answer, "ok")
        adapter.close()


class ReferenceAdapterCancelTests(unittest.TestCase):
    def test_running_cancel_and_prepare_sleep(self) -> None:
        adapter = ReferenceAdapter(script=[{"text": "never", "delay": 5.0}])
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-cancel", prompt="slow"))
        wait_for(
            lambda: (
                (record := adapter.status(admission.submissionId)) is not None
                and record.status == "placed"
                and record.state == "running"
            )
        )
        with self.assertRaises(AdapterBusyError):
            adapter.prepare_sleep()

        result = adapter.cancel(admission.submissionId)
        self.assertEqual(result.state, "aborted")
        record = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(record.status, "unanswered")
        self.assertEqual(record.reason, "aborted")
        self.assertIsNone(record.state)
        self.assertEqual(adapter.cancel(admission.submissionId).state, "settled")
        adapter.prepare_sleep()
        self.assertEqual(adapter.health().state, "sleeping")
        adapter.wake()

        with self.assertRaises(AdapterNotFoundError):
            adapter.cancel(999)
        adapter.close()

    def test_cancel_while_pending(self) -> None:
        adapter = ReferenceAdapter(
            enable_pending=True,
            script=[
                {
                    "toolCalls": [
                        {
                            "callId": "c1",
                            "name": "bash",
                            "arguments": {"command": "rm"},
                            "pendingKind": "tool_approval",
                        }
                    ]
                },
                {"text": "never"},
            ],
        )
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-pcancel", prompt="park"))
        wait_pending(adapter, admission.submissionId)
        self.assertEqual(adapter.cancel(admission.submissionId).state, "aborted")
        record = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(record.status, "unanswered")
        self.assertEqual(record.reason, "aborted")
        self.assertIsNone(record.pendingInputs)
        adapter.close()


class ReferenceAdapterPendingTests(unittest.TestCase):
    def _pending_adapter(self, tool_call: dict, *, text: str = "done-answer") -> ReferenceAdapter:
        adapter = ReferenceAdapter(
            enable_pending=True,
            script=[{"toolCalls": [tool_call]}, {"text": text}],
        )
        adapter.open()
        return adapter

    def test_approve_modified_arguments_replay_conflict_and_late_rejection(self) -> None:
        adapter = self._pending_adapter(
            {
                "callId": "c1",
                "name": "bash",
                "arguments": {"command": "echo original"},
                "pendingKind": "tool_approval",
                "summary": "approve bash",
            }
        )
        admission = adapter.submit(SubmitRequest(requestId="req-approve", prompt="approve"))
        record = wait_pending(adapter, admission.submissionId)
        self.assertEqual(record.status, "placed")
        self.assertEqual(record.state, "interrupted")
        pending = record.pendingInputs[0]
        self.assertEqual(pending["id"], "pi_c1")
        self.assertEqual(pending["kind"], "tool_approval")
        self.assertEqual(pending["callId"], "c1")
        self.assertEqual(pending["name"], "bash")
        self.assertEqual(pending["arguments"], {"command": "echo original"})
        self.assertEqual(pending["summary"], "approve bash")
        self.assertIsNone(pending["expiresAt"])

        # Interrupted pending runs may sleep and survive wake identically.
        adapter.prepare_sleep()
        self.assertEqual(adapter.health().state, "sleeping")
        adapter.wake()
        self.assertEqual(adapter.health().state, "ready")
        after_wake = adapter.status(admission.submissionId)
        self.assertEqual(after_wake.pendingInputs, record.pendingInputs)
        self.assertEqual(after_wake.state, "interrupted")

        request = parse_input_request(
            {
                "idempotencyKey": "approve-key",
                "kind": "approve",
                "target": "pi_c1",
                "payload": {"arguments": {"command": "echo modified"}},
            }
        )
        accepted = adapter.input(admission.submissionId, request)
        self.assertEqual(accepted.inputId, "in_pi_c1")
        replay = adapter.input(admission.submissionId, request)
        self.assertEqual(replay, accepted)

        conflict = parse_input_request(
            {
                "idempotencyKey": "approve-key",
                "kind": "reject",
                "target": "pi_c1",
                "payload": {"reason": "changed"},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, conflict)
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(str(ctx.exception), "idempotency key conflict")

        done = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(done.status, "done")
        self.assertEqual(done.answer, "done-answer")
        self.assertIsNone(done.state)
        self.assertIsNone(done.pendingInputs)

        tools = adapter.tool_calls(admission.submissionId, 50).tools
        self.assertEqual(len(tools), 1)
        self.assertEqual(tools[0]["arguments"], {"command": "echo modified"})
        self.assertEqual(tools[0]["status"], "done")
        self.assertFalse(tools[0]["isError"])
        self.assertEqual(tools[0]["output"][0]["text"], "bash ok")

        late = parse_input_request(
            {
                "idempotencyKey": "late-key",
                "kind": "approve",
                "target": "pi_c1",
                "payload": {},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, late)
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn("already resolved", str(ctx.exception))
        # Old key replay still returns the original receipt after terminal.
        self.assertEqual(adapter.input(admission.submissionId, request), accepted)
        adapter.close()

    def test_reject_result_error_and_clarification_resolution(self) -> None:
        cases = [
            (
                {"pendingKind": "tool_approval", "name": "bash", "arguments": {}},
                {"kind": "reject", "target": "pi_c1", "payload": {"reason": "nope"}},
                True,
                "nope",
            ),
            (
                {
                    "pendingKind": "subagent_call",
                    "name": "call_agent",
                    "arguments": {"agent": "analyst", "prompt": "work"},
                },
                {"kind": "result", "target": "pi_c1", "payload": {"output": {"answer": "child"}}},
                False,
                "child",
            ),
            (
                {
                    "pendingKind": "event",
                    "name": "wait_for_event",
                    "arguments": {"source": "webhook", "key": "k"},
                },
                {
                    "kind": "error",
                    "target": "pi_c1",
                    "payload": {"code": "forbidden", "message": "denied"},
                },
                True,
                "forbidden",
            ),
            (
                {"pendingKind": "clarification", "name": "ask", "arguments": {"q": "?"}},
                {"kind": "message", "target": "pi_c1", "payload": {"text": "clarified"}},
                False,
                "clarified",
            ),
            (
                {"pendingKind": "custom", "name": "custom_tool", "arguments": {}},
                {"kind": "custom", "target": "pi_c1", "payload": {"value": 7}},
                False,
                "7",
            ),
        ]
        for index, (tool, body, is_error, output_fragment) in enumerate(cases):
            with self.subTest(case=index):
                adapter = self._pending_adapter(
                    {"callId": "c1", **tool},
                    text=f"answer-{index}",
                )
                admission = adapter.submit(SubmitRequest(requestId=f"req-{index}", prompt="p"))
                wait_pending(adapter, admission.submissionId)
                request = parse_input_request({"idempotencyKey": f"key-{index}", **body})
                accepted = adapter.input(admission.submissionId, request)
                self.assertTrue(accepted.inputId.startswith("in_"))
                done = wait_terminal(adapter, admission.submissionId)
                self.assertEqual(done.status, "done")
                self.assertEqual(done.answer, f"answer-{index}")
                tool_record = adapter.tool_calls(admission.submissionId, 50).tools[0]
                self.assertEqual(tool_record["isError"], is_error)
                output_text = tool_record["output"][0]["text"]
                self.assertIn(output_fragment, output_text)
                if is_error:
                    self.assertEqual(tool_record["status"], "error")
                    self.assertIsNotNone(tool_record["error"])
                else:
                    self.assertEqual(tool_record["status"], "done")
                adapter.close()

    def test_pending_validation_errors(self) -> None:
        adapter = self._pending_adapter(
            {"callId": "c1", "name": "bash", "arguments": {}, "pendingKind": "tool_approval"}
        )
        admission = adapter.submit(SubmitRequest(requestId="req-invalid", prompt="p"))
        wait_pending(adapter, admission.submissionId)

        unknown = parse_input_request(
            {
                "idempotencyKey": "k-unknown",
                "kind": "approve",
                "target": "missing",
                "payload": {},
            }
        )
        with self.assertRaises(AdapterNotFoundError):
            adapter.input(admission.submissionId, unknown)

        mismatch = parse_input_request(
            {
                "idempotencyKey": "k-mismatch",
                "kind": "result",
                "target": "pi_c1",
                "payload": {"output": None},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, mismatch)
        self.assertEqual(ctx.exception.status, 400)

        message_wrong = parse_input_request(
            {
                "idempotencyKey": "k-message",
                "kind": "message",
                "target": "pi_c1",
                "payload": {"text": "hi"},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, message_wrong)
        self.assertEqual(ctx.exception.status, 400)

        with self.assertRaises(AdapterNotFoundError):
            adapter.input(999, parse_input_request(
                {"idempotencyKey": "k-x", "kind": "custom", "target": "p", "payload": None}
            ))
        adapter.close()

    def test_terminal_message_rejected_and_idle_message_creates_submission(self) -> None:
        adapter = ReferenceAdapter(enable_pending=True, script=[{"text": "base"}])
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-msg", prompt="p"))
        wait_terminal(adapter, admission.submissionId)
        terminal_message = parse_input_request(
            {
                "idempotencyKey": "k-terminal",
                "kind": "message",
                "payload": {"text": "late"},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, terminal_message)
        self.assertEqual(ctx.exception.status, 409)
        self.assertIn("terminal", str(ctx.exception))

        slow = ReferenceAdapter(enable_pending=True, script=[{"text": "slow", "delay": 0.3}])
        slow.open()
        first = slow.submit(SubmitRequest(requestId="req-slow", prompt="p"))
        wait_for(
            lambda: (
                (record := slow.status(first.submissionId)) is not None
                and record.status == "placed"
            )
        )
        body = parse_input_request(
            {
                "idempotencyKey": "k-follow",
                "kind": "message",
                "payload": {"text": "follow-up"},
            }
        )
        accepted = slow.input(first.submissionId, body)
        self.assertIsNotNone(accepted.createdSubmissionId)
        self.assertNotEqual(accepted.createdSubmissionId, first.submissionId)
        replay = slow.input(first.submissionId, body)
        self.assertEqual(replay, accepted)
        conflict_body = parse_input_request(
            {
                "idempotencyKey": "k-follow",
                "kind": "message",
                "payload": {"text": "changed"},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            slow.input(first.submissionId, conflict_body)
        self.assertEqual(ctx.exception.status, 409)
        created = wait_terminal(slow, accepted.createdSubmissionId)
        self.assertEqual(created.answer, "slow")
        self.assertNotIn("config", created.to_dict())
        slow.cancel(first.submissionId)
        slow.close()
        adapter.close()

    def test_pending_arguments_too_large_fails_as_tool_error_without_parking(self) -> None:
        adapter = ReferenceAdapter(
            enable_pending=True,
            script=[
                {
                    "toolCalls": [
                        {
                            "callId": "huge",
                            "name": "call_agent",
                            "arguments": {"agent": "analyst", "prompt": "😀" * 32768},
                            "pendingKind": "subagent_call",
                        }
                    ]
                },
                {"text": "after-large"},
            ],
        )
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-large", prompt="p"))
        done = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(done.status, "done")
        self.assertEqual(done.answer, "after-large")
        self.assertIsNone(done.pendingInputs)
        tool = adapter.tool_calls(admission.submissionId, 50).tools[0]
        self.assertTrue(tool["isError"])
        self.assertEqual(tool["status"], "error")
        self.assertIn("arguments_too_large", tool["error"])
        adapter.close()

    def test_pending_progress_snapshot_reports_interrupted(self) -> None:
        adapter = self._pending_adapter(
            {"callId": "c1", "name": "bash", "arguments": {}, "pendingKind": "tool_approval"}
        )
        admission = adapter.submit(SubmitRequest(requestId="req-progress-pending", prompt="p"))
        wait_pending(adapter, admission.submissionId)
        stop = threading.Event()
        snapshots = []
        thread = threading.Thread(
            target=adapter.progress,
            args=(admission.submissionId, snapshots.append, stop),
        )
        thread.start()
        wait_for(lambda: any(s.state == "interrupted" for s in snapshots))
        interrupted = next(s for s in snapshots if s.state == "interrupted")
        self.assertEqual(interrupted.pendingInputs[0]["id"], "pi_c1")
        adapter.input(
            admission.submissionId,
            parse_input_request(
                {
                    "idempotencyKey": "k-progress",
                    "kind": "approve",
                    "target": "pi_c1",
                    "payload": {},
                }
            ),
        )
        thread.join(timeout=3.0)
        self.assertFalse(thread.is_alive())
        self.assertTrue(any("done-answer" in s.text for s in snapshots))
        adapter.close()


class ReferenceAdapterMessageAndSleepTests(unittest.TestCase):
    def test_follow_up_inherits_config_and_replays_original_receipt_after_restart(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            adapter = ReferenceAdapter(
                enable_pending=True,
                store=FileStateStore(temp),
                script=[{"text": "slow", "delay": 2.0}],
            )
            adapter.open()
            self.addCleanup(adapter.close)
            config = ConfigRef(revisionId="rev_parent", digest="opaque digest")
            model = ModelRef(provider="reference", id="chosen-model")
            parent = adapter.submit(SubmitRequest("parent", "original", config=config, model=model))
            message = parse_input_request({
                "idempotencyKey": "follow-up", "kind": "message", "payload": {"text": "child"},
            })
            receipt = adapter.input(parent.submissionId, message)
            child = adapter.status(receipt.createdSubmissionId)
            self.assertEqual(child.config, config.to_dict())
            self.assertEqual(child.model, model.to_dict())
            independent = adapter.submit(SubmitRequest("independent", "next"))
            self.assertIsNone(adapter.status(independent.submissionId).model)
            adapter.cancel(independent.submissionId)
            adapter.cancel(parent.submissionId)
            adapter.cancel(receipt.createdSubmissionId)
            adapter.close()

            reopened = ReferenceAdapter(enable_pending=True, store=FileStateStore(temp))
            reopened.open()
            self.addCleanup(reopened.close)
            explicit_mode = parse_input_request({
                "idempotencyKey": "follow-up", "kind": "message",
                "payload": {"text": "child", "mode": "followUp"},
            })
            with patch.object(reopened, "_submit_locked", side_effect=AssertionError):
                self.assertEqual(reopened.input(parent.submissionId, explicit_mode), receipt)
            restored_child = reopened.status(receipt.createdSubmissionId)
            self.assertEqual(restored_child.config, config.to_dict())
            self.assertEqual(restored_child.model, model.to_dict())
            reopened.close()

    def test_message_is_gated_on_input_injection_capability(self) -> None:
        default = ReferenceAdapter()
        default.open()
        terminal = default.submit(SubmitRequest(requestId="req-msg-default", prompt="p"))
        wait_terminal(default, terminal.submissionId)
        message = parse_input_request(
            {
                "idempotencyKey": "k-message",
                "kind": "message",
                "payload": {"text": "hello"},
            }
        )
        with self.assertRaises(AdapterUnsupportedError):
            default.input(terminal.submissionId, message)
        default.close()

        # Pending opt-in advertises only followUp and rejects steer honestly.
        pending = ReferenceAdapter(enable_pending=True, script=[{"text": "slow", "delay": 2.0}])
        pending.open()
        self.assertEqual(
            pending.capabilities().to_dict()["features"]["inputInjection"],
            "followUp",
        )
        admission = pending.submit(SubmitRequest(requestId="req-steer", prompt="p"))
        steer = parse_input_request(
            {
                "idempotencyKey": "k-steer",
                "kind": "message",
                "payload": {"text": "hello", "mode": "steer"},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            pending.input(admission.submissionId, steer)
        self.assertEqual(ctx.exception.status, 400)
        pending.cancel(admission.submissionId)
        pending.close()

    def test_message_new_submission_request_id_uses_submission_and_key(self) -> None:
        adapter = ReferenceAdapter(enable_pending=True, script=[{"text": "slow", "delay": 2.0}])
        adapter.open()
        original = adapter.submit(SubmitRequest(requestId="req-msg-root", prompt="root"))
        wait_for(
            lambda: (record := adapter.status(original.submissionId)) is not None
            and record.status in ("queued", "placed")
        )
        first_request = parse_input_request(
            {
                "idempotencyKey": "key-one",
                "kind": "message",
                "payload": {"text": "same text"},
            }
        )
        second_request = parse_input_request(
            {
                "idempotencyKey": "key-two",
                "kind": "message",
                "payload": {"text": "same text"},
            }
        )
        first = adapter.input(original.submissionId, first_request)
        second = adapter.input(original.submissionId, second_request)
        self.assertIsNotNone(first.createdSubmissionId)
        self.assertIsNotNone(second.createdSubmissionId)
        self.assertNotEqual(first.createdSubmissionId, second.createdSubmissionId)
        first_record = adapter.status(first.createdSubmissionId)
        second_record = adapter.status(second.createdSubmissionId)
        self.assertIsNotNone(first_record)
        self.assertIsNotNone(second_record)
        self.assertNotEqual(first_record.requestId, second_record.requestId)
        # Replaying the same key returns the same created submission.
        self.assertEqual(adapter.input(original.submissionId, first_request), first)
        for submission_id in (
            original.submissionId,
            first.createdSubmissionId,
            second.createdSubmissionId,
        ):
            adapter.cancel(submission_id)
        adapter.close()

    def test_sleeping_adapter_rejects_submit_and_input_until_wake(self) -> None:
        adapter = ReferenceAdapter(
            enable_pending=True,
            script=[
                {
                    "toolCalls": [
                        {
                            "callId": "c1",
                            "name": "bash",
                            "arguments": {},
                            "pendingKind": "tool_approval",
                        }
                    ]
                },
                {"text": "woke"},
            ],
        )
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-sleep", prompt="p"))
        wait_pending(adapter, admission.submissionId)
        adapter.prepare_sleep()
        self.assertEqual(adapter.health().state, "sleeping")
        with self.assertRaises(HttpError) as ctx:
            adapter.submit(SubmitRequest(requestId="req-while-sleep", prompt="p"))
        self.assertEqual(ctx.exception.status, 409)
        approve = parse_input_request(
            {
                "idempotencyKey": "k-sleep",
                "kind": "approve",
                "target": "pi_c1",
                "payload": {},
            }
        )
        with self.assertRaises(HttpError) as ctx:
            adapter.input(admission.submissionId, approve)
        self.assertEqual(ctx.exception.status, 409)
        adapter.wake()
        accepted = adapter.input(admission.submissionId, approve)
        self.assertEqual(accepted.inputId, "in_pi_c1")
        done = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(done.answer, "woke")
        adapter.close()

    def test_reference_stores_bounded_tool_records(self) -> None:
        adapter = ReferenceAdapter(
            script=[
                {
                    "toolCalls": [
                        {
                            "callId": "big",
                            "name": "bash",
                            "isError": True,
                            "error": "line\n" + "e" * 2000,
                            "arguments": {"command": "c" * (20 * 1024)},
                            "output": "o" * (100 * 1024),
                            "details": {"blob": "d" * (100 * 1024)},
                            "structuredOutput": {"blob": "s" * (40 * 1024)},
                            "usage": {"model": "m", "inputTokens": 1, "outputTokens": 2, "x": "u" * 8000},
                        }
                    ]
                },
                {"text": "done"},
            ]
        )
        adapter.open()
        admission = adapter.submit(SubmitRequest(requestId="req-big-tool", prompt="p"))
        wait_terminal(adapter, admission.submissionId)
        tool = adapter.tool_calls(admission.submissionId, 50).tools[0]
        wire_bytes = len(
            __import__("json")
            .dumps(tool, ensure_ascii=False, separators=(",", ":"))
            .encode("utf-8")
        )
        self.assertLessEqual(wire_bytes, MAX_TOOL_RECORD_BYTES)
        self.assertTrue(tool["truncated"])
        self.assertGreater(tool["originalBytes"], wire_bytes)
        self.assertLessEqual(len(tool["error"]), 512)
        self.assertNotIn("\n", tool["error"])
        adapter.close()


class ReferenceAdapterPersistenceTests(unittest.TestCase):
    def test_file_store_persists_submission_idempotency_config_usage_and_tools(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = FileStateStore(tmp)
            adapter = ReferenceAdapter(
                store=store,
                script=[
                    {
                        "toolCalls": [
                            {"callId": "c1", "name": "read", "arguments": {"path": "x"}, "output": "X"}
                        ]
                    },
                    {"text": "persisted-answer"},
                ],
            )
            adapter.open()
            config = ConfigRef(revisionId="rev_1", digest="sha256:persist")
            admission = adapter.submit(
                SubmitRequest(
                    requestId="req-persist",
                    prompt="p",
                    aggregateId="agg",
                    config=config,
                )
            )
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.answer, "persisted-answer")
            adapter.close()

            reopened_store = FileStateStore(tmp)
            reopened = ReferenceAdapter(store=reopened_store)
            self.assertTrue(reopened.capabilities().to_dict()["features"]["durableResume"])
            reopened.open()
            record = reopened.status(admission.submissionId)
            self.assertIsNotNone(record)
            self.assertEqual(record.status, "done")
            self.assertEqual(record.answer, "persisted-answer")
            self.assertEqual(record.config, config.to_dict())
            self.assertEqual(record.usage[0]["model"], "reference-model")
            tools = reopened.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(len(tools), 1)
            self.assertEqual(tools[0]["callId"], "c1")

            duplicate = reopened.submit(
                SubmitRequest(requestId="req-persist", prompt="p", aggregateId="agg")
            )
            self.assertFalse(duplicate.created)
            self.assertEqual(duplicate.submissionId, admission.submissionId)
            duplicate_other = reopened.submit(
                SubmitRequest(requestId="req-persist", prompt="different", aggregateId="agg")
            )
            self.assertFalse(duplicate_other.created)
            self.assertEqual(duplicate_other.submissionId, admission.submissionId)
            # New admissions continue the persisted id counter.
            second = reopened.submit(SubmitRequest(requestId="req-2", prompt="p"))
            self.assertGreater(second.submissionId, admission.submissionId)
            reopened.close()


class ReferenceAdapterRestartTests(unittest.TestCase):
    def test_pending_survives_close_and_reopen_then_input_completes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            script = [
                {
                    "toolCalls": [
                        {
                            "callId": "c1",
                            "name": "bash",
                            "arguments": {"command": "echo original"},
                            "pendingKind": "tool_approval",
                            "summary": "approve bash",
                        }
                    ]
                },
                {"text": "after-restart"},
            ]
            adapter = ReferenceAdapter(
                store=FileStateStore(tmp),
                enable_pending=True,
                script=script,
            )
            self.assertTrue(adapter.capabilities().to_dict()["features"]["durableResume"])
            adapter.open()
            admission = adapter.submit(SubmitRequest(requestId="req-restart", prompt="p"))
            pending_record = wait_pending(adapter, admission.submissionId)
            before = pending_record.pendingInputs
            self.assertEqual(pending_record.state, "interrupted")
            self.assertEqual(before[0]["id"], "pi_c1")
            adapter.prepare_sleep()
            self.assertEqual(adapter.health().state, "sleeping")
            adapter.close()
            adapter.close()  # idempotent

            # Reopen a brand-new adapter on the same state directory with no script.
            reopened = ReferenceAdapter(
                store=FileStateStore(tmp),
                enable_pending=True,
            )
            self.assertTrue(
                reopened.capabilities().to_dict()["features"]["durableResume"]
            )
            reopened.open()
            record = reopened.status(admission.submissionId)
            self.assertIsNotNone(record)
            self.assertNotIn(record.status, ("done", "unanswered"))
            self.assertEqual(record.state, "interrupted")
            self.assertEqual(record.pendingInputs, before)

            reopened.prepare_sleep()
            self.assertEqual(reopened.health().state, "sleeping")
            reopened.wake()
            self.assertEqual(reopened.health().state, "ready")
            after_wake = reopened.status(admission.submissionId)
            self.assertEqual(after_wake.pendingInputs, before)
            self.assertEqual(after_wake.state, "interrupted")

            request = parse_input_request(
                {
                    "idempotencyKey": "restart-key",
                    "kind": "approve",
                    "target": "pi_c1",
                    "payload": {"arguments": {"command": "echo changed"}},
                }
            )
            accepted = reopened.input(admission.submissionId, request)
            self.assertEqual(accepted.inputId, "in_pi_c1")
            done = wait_terminal(reopened, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "after-restart")
            self.assertIsNone(done.pendingInputs)
            tools = reopened.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(len(tools), 1)
            self.assertEqual(tools[0]["callId"], "c1")
            self.assertEqual(tools[0]["status"], "done")
            self.assertEqual(tools[0]["arguments"], {"command": "echo changed"})
            reopened.close()

            # Terminal state, tools, and input receipt replay survive another reopen.
            third = ReferenceAdapter(
                store=FileStateStore(tmp),
                enable_pending=True,
            )
            third.open()
            final_record = third.status(admission.submissionId)
            self.assertEqual(final_record.status, "done")
            self.assertEqual(final_record.answer, "after-restart")
            self.assertIsNone(final_record.state)
            self.assertIsNone(final_record.pendingInputs)
            self.assertEqual(third.input(admission.submissionId, request), accepted)
            self.assertEqual(
                [tool["callId"] for tool in third.tool_calls(admission.submissionId, 50).tools],
                ["c1"],
            )
            # New admissions continue the persisted submission id counter.
            second = third.submit(SubmitRequest(requestId="req-after-restart", prompt="ok"))
            self.assertGreater(second.submissionId, admission.submissionId)
            wait_terminal(third, second.submissionId)
            third.close()
            third.close()

    def test_active_run_survives_close_and_resumes_on_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            adapter = ReferenceAdapter(
                store=FileStateStore(tmp),
                script=[{"text": "active-resumed", "delay": 0.4}],
            )
            adapter.open()
            admission = adapter.submit(SubmitRequest(requestId="req-active", prompt="p"))
            wait_for(
                lambda: (record := adapter.status(admission.submissionId)) is not None
                and record.status == "placed"
            )
            adapter.close()

            reopened = ReferenceAdapter(store=FileStateStore(tmp))
            reopened.open()
            done = wait_terminal(reopened, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "active-resumed")
            reopened.close()


if __name__ == "__main__":
    unittest.main()
