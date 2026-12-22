from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    import langchain_openai  # noqa: F401
    import langgraph  # noqa: F401

    HAVE_LANGGRAPH = True
except Exception:
    HAVE_LANGGRAPH = False

if HAVE_LANGGRAPH:
    from vela_langgraph_adapter import (
        LangGraphAdapter,
        LangGraphConfig,
        execute_local_tool,
        sanitized_env,
    )
    from vela_langgraph_adapter.config import parse_approval_tools, parse_bool
    from vela_langgraph_adapter.tools import (
        validate_call_agent,
        validate_wait_for_event,
    )
    from vela_runtime_sdk import (
        AdapterBusyError,
        AdapterNotFoundError,
        CancelRequest,
        ConfigRef,
        FileStateStore,
        HttpError,
        InputRequest,
        MemoryStateStore,
        RuntimeServer,
        SubmitRequest,
    )
    from vela_runtime_sdk.protocol import parse_input_request


def wait_for(predicate, timeout: float = 5.0, interval: float = 0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition was not met before timeout")


class ScriptedChatServer:
    """Minimal local OpenAI-compatible Chat Completions mock (no external network)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.script: list = []
        self.calls: list[dict] = []
        self._call_event = threading.Event()
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._make_handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}/v1"

    def set_script(self, script: list) -> None:
        with self._lock:
            self.script = list(script)

    def wait_for_calls(self, count: int, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if len(self.calls) >= count:
                    return
            time.sleep(0.01)
        raise AssertionError(f"only {len(self.calls)} of {count} model calls arrived")

    def _make_handler(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("content-length", "0"))
                raw = self.rfile.read(length) if length else b"{}"
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    body = {}
                with outer._lock:
                    outer.calls.append({"body": body})
                    index = len(outer.calls)
                    turn = outer.script.pop(0) if outer.script else {}
                if callable(turn):
                    turn = turn(body)
                turn = turn or {}
                delay = turn.get("delayMs", 0) / 1000.0
                if delay:
                    time.sleep(delay)
                usage = turn.get("usage") or {
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "total_tokens": 15,
                }
                tool_calls = turn.get("toolCalls") or []
                if tool_calls:
                    message = {
                        "role": "assistant",
                        "content": turn.get("text"),
                        "tool_calls": [
                            {
                                "id": item.get("id") or f"call_{index}_{pos}",
                                "type": "function",
                                "function": {
                                    "name": item["name"],
                                    "arguments": item.get("arguments")
                                    if isinstance(item.get("arguments"), str)
                                    else json.dumps(item.get("arguments") or {}),
                                },
                            }
                            for pos, item in enumerate(tool_calls)
                        ],
                    }
                    finish = "tool_calls"
                else:
                    message = {"role": "assistant", "content": turn.get("text", "")}
                    finish = "stop"
                payload = {
                    "id": f"chatcmpl-{index}",
                    "object": "chat.completion",
                    "created": index,
                    "model": "mock-model",
                    "choices": [{"index": 0, "finish_reason": finish, "message": message}],
                    "usage": usage,
                }
                data = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        return Handler

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()


def wait_terminal(adapter: LangGraphAdapter, submission_id: int):
    def check():
        record = adapter.status(submission_id)
        if record is not None and record.status in ("done", "unanswered"):
            return record
        return None

    return wait_for(check)


def wait_pending(adapter: LangGraphAdapter, submission_id: int, count: int = 1):
    def check():
        record = adapter.status(submission_id)
        if record is not None and record.pendingInputs and len(record.pendingInputs) >= count:
            return record
        return None

    return wait_for(check)


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class LangGraphConfigAndToolTests(unittest.TestCase):
    def test_config_parsing_and_capabilities(self) -> None:
        self.assertTrue(parse_bool("yes", name="x"))
        self.assertFalse(parse_bool("off", name="x"))
        with self.assertRaises(ValueError):
            parse_bool("maybe", name="x")
        self.assertEqual(parse_approval_tools(" bash, write ,, "), frozenset({"bash", "write"}))

        with tempfile.TemporaryDirectory() as temp:
            config = LangGraphConfig.from_env(
                {
                    "VELA_LLM_BASE_URL": "http://127.0.0.1:1/v1",
                    "VELA_LLM_MODEL": "mock-model",
                    "VELA_STATE_DIR": temp,
                    "VELA_WORKSPACE_ROOT": temp,
                    "VELA_APPROVAL_TOOLS": "bash",
                }
            )
            adapter = LangGraphAdapter(config=config)
            features = adapter.capabilities().to_dict()["features"]
            self.assertEqual(adapter.capabilities().to_dict()["harness"], "langgraph")
            self.assertEqual(features["cancel"], "cooperative")
            self.assertTrue(features["durableResume"])
            for key in (
                "approvals",
                "subagentCalls",
                "eventWaits",
                "inputInjection",
                "artifacts",
                "handoff",
                "agentIdentity",
            ):
                self.assertNotIn(key, features)
            self.assertFalse(adapter.supports_input())

            pending_config = LangGraphConfig.from_env(
                {
                    "VELA_LLM_BASE_URL": "http://127.0.0.1:1/v1",
                    "VELA_LLM_MODEL": "mock-model",
                    "VELA_DURABLE_PENDING": "1",
                    "VELA_WORKSPACE_ROOT": temp,
                }
            )
            pending = LangGraphAdapter(config=pending_config, store=MemoryStateStore())
            p_features = pending.capabilities().to_dict()["features"]
            self.assertEqual(p_features["approvals"], "live+decisions")
            self.assertTrue(p_features["subagentCalls"])
            self.assertTrue(p_features["eventWaits"])
            self.assertFalse(p_features["durableResume"])
            self.assertNotIn("inputInjection", p_features)
            self.assertTrue(pending.supports_input())

    def test_tool_confinement_env_and_schemas(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output, is_error, _ = execute_local_tool(
                "write", {"path": "notes/a.txt", "content": "hello"}, root
            )
            self.assertFalse(is_error)
            self.assertIn("wrote", output)
            output, is_error, _ = execute_local_tool("read", {"path": "notes/a.txt"}, root)
            self.assertFalse(is_error)
            self.assertEqual(output, "hello")
            output, is_error, _ = execute_local_tool(
                "edit",
                {"path": "notes/a.txt", "oldText": "hello", "newText": "world"},
                root,
            )
            self.assertFalse(is_error)
            self.assertEqual((root / "notes/a.txt").read_text(), "world")
            _, is_error, error = execute_local_tool("read", {"path": "../escape.txt"}, root)
            self.assertTrue(is_error)
            self.assertIn("escapes", error or "")
            env = sanitized_env()
            for key in env:
                self.assertFalse(key.startswith("VELA_"))
            output, is_error, _ = execute_local_tool("bash", {"command": "printf ok"}, root)
            self.assertFalse(is_error)
            self.assertEqual(output, "ok")

        normalized, error = validate_call_agent(
            {
                "agent": "analyst",
                "prompt": "do work",
                "artifacts": [{"uri": "s3://b/x", "extra": 1}],
            }
        )
        self.assertIsNone(error)
        self.assertEqual(normalized["artifacts"], [{"uri": "s3://b/x"}])
        _, error = validate_call_agent(
            {"agent": "analyst", "prompt": "p", "artifacts": [{"uri": "a" * 2200}]}
        )
        self.assertIn("invalid_artifacts", error or "")
        _, error = validate_wait_for_event({"source": "webhook", "key": "k" * 201})
        self.assertIn("Validation failed", error or "")
        normalized, error = validate_wait_for_event({"source": "timer", "at": 1700000000000})
        self.assertIsNone(error)
        self.assertEqual(normalized, {"source": "timer", "at": 1700000000000})


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class LangGraphAdapterFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.workspace = self.root / "workspace"
        self.state_dir = self.root / "state"
        self.mock = ScriptedChatServer()

    def tearDown(self) -> None:
        self.mock.close()
        self.temp.cleanup()

    def make_adapter(self, *, pending: bool = False, approvals: str = "", store=None):
        config = LangGraphConfig.from_env(
            {
                "VELA_LLM_BASE_URL": self.mock.base_url,
                "VELA_LLM_MODEL": "mock-model",
                "VELA_LLM_API_KEY": "test-key",
                "VELA_WORKSPACE_ROOT": str(self.workspace),
                "VELA_STATE_DIR": str(self.state_dir),
                "VELA_DURABLE_PENDING": "1" if pending else "0",
                "VELA_APPROVAL_TOOLS": approvals,
            }
        )
        adapter = LangGraphAdapter(config=config, store=store)
        adapter.open()
        return adapter

    def test_submit_usage_config_and_tool_history(self) -> None:
        adapter = self.make_adapter()
        try:
            self.mock.set_script(
                [
                    {"toolCalls": [{"id": "call_a", "name": "bash", "arguments": {"command": "echo one"}}]},
                    {"toolCalls": [{"id": "call_b", "name": "bash", "arguments": {"command": "echo two"}}]},
                    {"text": "done-answer", "usage": {"prompt_tokens": 12, "completion_tokens": 7, "total_tokens": 19}},
                ]
            )
            config = ConfigRef(revisionId="rev_1", digest="sha256:abc")
            admission = adapter.submit(
                SubmitRequest(requestId="req-1", prompt="run tools", aggregateId="agg", config=config)
            )
            self.assertTrue(admission.created)
            duplicate = adapter.submit(SubmitRequest(requestId="req-1", prompt="ignored"))
            self.assertFalse(duplicate.created)
            self.assertEqual(duplicate.submissionId, admission.submissionId)
            record = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(record.status, "done")
            self.assertEqual(record.answer, "done-answer")
            self.assertEqual(record.config, config.to_dict())
            self.assertIsNone(record.state)
            self.assertEqual(len(record.usage), 1)
            self.assertEqual(record.usage[0]["inputTokens"], 32)
            self.assertEqual(record.usage[0]["outputTokens"], 17)
            self.assertEqual(record.usage[0]["requests"], 3)
            page = adapter.tool_calls(admission.submissionId, 50)
            self.assertEqual([tool["callId"] for tool in page.tools], ["call_a", "call_b"])
            first = adapter.tool_calls(admission.submissionId, 1)
            self.assertEqual(len(first.tools), 1)
            self.assertIsNotNone(first.nextCursor)
            second = adapter.tool_calls(admission.submissionId, 1, first.nextCursor)
            self.assertEqual(second.tools[0]["callId"], "call_b")
        finally:
            adapter.close()

    def test_approval_pending_modified_arguments_and_receipts(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        try:
            self.mock.set_script(
                [
                    {"toolCalls": [{"id": "call_1", "name": "bash", "arguments": {"command": "printf original"}}]},
                    lambda body: {
                        "text": "seen-modified"
                        if "modified" in json.dumps(body.get("messages", []))
                        else "seen-missing"
                    },
                ]
            )
            admission = adapter.submit(SubmitRequest(requestId="approval-1", prompt="approve"))
            pending_record = wait_pending(adapter, admission.submissionId)
            self.assertEqual(pending_record.state, "interrupted")
            pending = pending_record.pendingInputs[0]
            self.assertEqual(pending["kind"], "tool_approval")
            self.assertEqual(pending["name"], "bash")
            self.assertEqual(pending["callId"], "call_1")
            self.assertEqual(pending["arguments"], {"command": "printf original"})

            with self.assertRaises(AdapterNotFoundError) as unknown:
                adapter.input(
                    admission.submissionId,
                    parse_input_request(
                        {
                            "idempotencyKey": "unknown",
                            "kind": "approve",
                            "target": "pi_missing",
                            "payload": {},
                        }
                    ),
                )
            self.assertEqual(unknown.exception.status, 404)

            request = parse_input_request(
                {
                    "idempotencyKey": "key-1",
                    "kind": "approve",
                    "target": pending["id"],
                    "payload": {"arguments": {"command": "printf modified"}},
                }
            )
            accepted = adapter.input(admission.submissionId, request)
            replay = adapter.input(admission.submissionId, request)
            self.assertEqual(accepted.inputId, replay.inputId)
            conflict = parse_input_request(
                {
                    "idempotencyKey": "key-1",
                    "kind": "reject",
                    "target": pending["id"],
                    "payload": {"reason": "changed"},
                }
            )
            with self.assertRaises(HttpError) as conflict_error:
                adapter.input(admission.submissionId, conflict)
            self.assertEqual(conflict_error.exception.status, 409)

            record = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(record.status, "done")
            self.assertEqual(record.answer, "seen-modified")
            tools = adapter.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(len(tools), 1)
            self.assertEqual(tools[0]["arguments"], {"command": "printf modified"})
            self.assertEqual(tools[0]["status"], "done")
            self.assertIn("modified", tools[0]["output"][0]["text"])
            with self.assertRaises(HttpError) as resolved:
                adapter.input(
                    admission.submissionId,
                    parse_input_request(
                        {
                            "idempotencyKey": "late-key",
                            "kind": "approve",
                            "target": pending["id"],
                            "payload": {},
                        }
                    ),
                )
            self.assertEqual(resolved.exception.status, 409)
        finally:
            adapter.close()

    def test_parallel_pending_and_fail_closed_without_capability(self) -> None:
        adapter = self.make_adapter(pending=True)
        try:
            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "sub_1",
                                "name": "call_agent",
                                "arguments": {"agent": "analyst", "prompt": "work"},
                            },
                            {
                                "id": "evt_1",
                                "name": "wait_for_event",
                                "arguments": {"source": "webhook", "key": "k:1"},
                            },
                        ]
                    },
                    lambda body: {
                        "text": "parallel-done"
                        if "child-output" in json.dumps(body.get("messages", []))
                        and "event-error" in json.dumps(body.get("messages", []))
                        else "parallel-missing"
                    },
                ]
            )
            admission = adapter.submit(SubmitRequest(requestId="parallel-1", prompt="park twice"))
            pending_record = wait_pending(adapter, admission.submissionId, count=2)
            self.assertEqual(len(pending_record.pendingInputs), 2)
            subagent = next(p for p in pending_record.pendingInputs if p["kind"] == "subagent_call")
            event = next(p for p in pending_record.pendingInputs if p["kind"] == "event")
            adapter.input(
                admission.submissionId,
                parse_input_request(
                    {
                        "idempotencyKey": "r-1",
                        "kind": "result",
                        "target": subagent["id"],
                        "payload": {"output": "child-output"},
                    }
                ),
            )
            partial = wait_for(
                lambda: (
                    record
                    if (record := adapter.status(admission.submissionId)) is not None
                    and record.pendingInputs
                    and len(record.pendingInputs) == 1
                    else None
                )
            )
            self.assertEqual(partial.pendingInputs[0]["id"], event["id"])
            self.assertEqual(partial.state, "interrupted")
            self.assertEqual(len(self.mock.calls), 1)
            adapter.input(
                admission.submissionId,
                parse_input_request(
                    {
                        "idempotencyKey": "r-2",
                        "kind": "error",
                        "target": event["id"],
                        "payload": {"code": "cancelled", "message": "event-error"},
                    }
                ),
            )
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "parallel-done")
            tools = {tool["callId"]: tool for tool in adapter.tool_calls(admission.submissionId, 50).tools}
            self.assertEqual(tools["sub_1"]["status"], "done")
            self.assertEqual(tools["evt_1"]["status"], "error")
            self.assertTrue(tools["evt_1"]["isError"])
        finally:
            adapter.close()

        # Without VELA_DURABLE_PENDING an approval-gated tool must fail closed.
        closed_adapter = self.make_adapter(pending=False, approvals="bash")
        try:
            self.mock.set_script(
                [
                    {"toolCalls": [{"id": "call_closed", "name": "bash", "arguments": {"command": "printf x > denied.txt"}}]},
                    lambda body: {
                        "text": "closed-done"
                        if "approval_required" in json.dumps(body.get("messages", []))
                        else "closed-missing"
                    },
                ]
            )
            admission = closed_adapter.submit(SubmitRequest(requestId="closed-1", prompt="fail closed"))
            done = wait_terminal(closed_adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "closed-done")
            self.assertFalse((self.workspace / "denied.txt").exists())
            record = closed_adapter.tool_calls(admission.submissionId, 50).tools[0]
            self.assertTrue(record["isError"])
            self.assertEqual(record["status"], "error")
        finally:
            closed_adapter.close()

    def test_pending_survives_restart_and_resumes(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        self.mock.set_script(
            [
                {"toolCalls": [{"id": "call_restart", "name": "bash", "arguments": {"command": "printf restart-ok"}}]},
                lambda body: {
                    "text": "restart-done"
                    if "restart-ok" in json.dumps(body.get("messages", []))
                    else "restart-missing"
                },
            ]
        )
        admission = adapter.submit(SubmitRequest(requestId="restart-1", prompt="sleep pending"))
        pending_record = wait_pending(adapter, admission.submissionId)
        before = pending_record.pendingInputs
        adapter.prepare_sleep()
        adapter.close()

        reopened = self.make_adapter(pending=True, approvals="bash", store=FileStateStore(self.state_dir))
        try:
            reopened.wake()
            restored = wait_pending(reopened, admission.submissionId)
            self.assertEqual(restored.state, "interrupted")
            self.assertEqual(restored.pendingInputs, before)
            reopened.input(
                admission.submissionId,
                parse_input_request(
                    {
                        "idempotencyKey": "restart-key",
                        "kind": "approve",
                        "target": before[0]["id"],
                        "payload": {},
                    }
                ),
            )
            done = wait_terminal(reopened, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "restart-done")
            tools = reopened.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(tools[0]["status"], "done")
            self.assertIn("restart-ok", tools[0]["output"][0]["text"])
            reopened.prepare_sleep()
            reopened.wake()
        finally:
            reopened.close()

    def test_cancel_running_and_shutdown_semantics(self) -> None:
        adapter = self.make_adapter()
        try:
            self.mock.set_script([{"text": "slow", "delayMs": 600}])
            admission = adapter.submit(SubmitRequest(requestId="cancel-1", prompt="cancel me"))
            self.mock.wait_for_calls(1)
            with self.assertRaises(AdapterBusyError):
                adapter.prepare_sleep()
            cancelled = adapter.cancel(admission.submissionId, CancelRequest())
            self.assertEqual(cancelled.state, "aborted")
            record = adapter.status(admission.submissionId)
            self.assertEqual(record.status, "unanswered")
            self.assertEqual(record.reason, "aborted")
            self.assertIsNone(record.state)
            settled = adapter.cancel(admission.submissionId)
            self.assertEqual(settled.state, "settled")
            adapter.prepare_sleep()
            adapter.wake()
        finally:
            adapter.close()

    def test_envelope_targeted_message_validation_without_input_injection(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        server = RuntimeServer(adapter, token="test-token-1234567890", port=0)
        server.start()
        try:
            import urllib.error
            import urllib.request

            def request(method: str, path: str, body=None):
                data = None if body is None else json.dumps(body).encode("utf-8")
                req = urllib.request.Request(
                    server.base_url + path,
                    data=data,
                    method=method,
                    headers={
                        "authorization": "Bearer test-token-1234567890",
                        "content-type": "application/json",
                    },
                )
                try:
                    with urllib.request.urlopen(req, timeout=5) as response:
                        return response.status, json.loads(response.read().decode("utf-8"))
                except urllib.error.HTTPError as error:
                    try:
                        return error.code, json.loads(error.read().decode("utf-8"))
                    finally:
                        error.close()

            self.mock.set_script(
                [
                    {"toolCalls": [{"id": "call_msg", "name": "bash", "arguments": {"command": "echo x"}}]},
                    {"text": "approved-msg"},
                ]
            )
            status, body = request("POST", "/submissions", {"requestId": "msg-1", "prompt": "park"})
            self.assertEqual(status, 202)
            submission_id = body["submissionId"]
            pending = wait_pending(adapter, submission_id).pendingInputs[0]
            status, body = request(
                "POST",
                f"/submissions/{submission_id}/input",
                {
                    "idempotencyKey": "msg-targeted",
                    "kind": "message",
                    "target": pending["id"],
                    "payload": {"text": "hi"},
                },
            )
            self.assertEqual(status, 400, body)
            status, body = request(
                "POST",
                f"/submissions/{submission_id}/input",
                {
                    "idempotencyKey": "msg-untargeted",
                    "kind": "message",
                    "payload": {"text": "hi"},
                },
            )
            self.assertEqual(status, 501, body)
        finally:
            server.stop()


if __name__ == "__main__":
    unittest.main()
