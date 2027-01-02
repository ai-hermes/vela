from __future__ import annotations

import base64
import json
import multiprocessing
import os
import signal
import sys
import tempfile
import threading
import time
import unittest
import hashlib
import http.client
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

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
    from vela_langgraph_adapter.adapter import _Run, _safe_error_detail
    from vela_langgraph_adapter.artifacts import ArtifactPublisher
    from vela_langgraph_adapter.checkpoint import (
        MAX_CHECKPOINTS_PER_THREAD,
        StateStoreCheckpointSaver,
    )
    from vela_langgraph_adapter.config import parse_approval_tools, parse_bool
    from vela_langgraph_adapter.graph import RunShutdown
    from vela_langgraph_adapter.submission_config import load_config_snapshot
    from vela_langgraph_adapter.tool_context import ToolContext, current_tool_context, tool_context
    from vela_langgraph_adapter.tools import (
        MAX_LOCAL_OUTPUT_BYTES,
        execute_local_tool_result,
        normalize_bash_timeout,
        tool_recovery_policy,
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
        ModelRef,
        RuntimeServer,
        SubmitRequest,
    )
    from vela_runtime_sdk.pricing import load_pricing_snapshot
    from vela_runtime_sdk.protocol import parse_input_request, parse_submit_request


_IDENTITY_AGENT = "bD0F0698-fc0e-49f6-8920-bACc5eA23cBf"
_OTHER_IDENTITY_AGENT = "7a1326f8-f4cc-422b-8df1-cb75a408d8f7"
_PRICING_TABLE = (
    b'{"providers":{"example":{"text-v1":{"inputNanoUsdPerMillion":1,'
    b'"outputNanoUsdPerMillion":2}}},"schemaVersion":1}'
)
_LOAD_PRICING = "vela_langgraph_adapter.adapter.load_pricing_snapshot"
_LOAD_CONFIG = "vela_langgraph_adapter.adapter.load_config_snapshot"
_OPEN_CONFIG = "vela_langgraph_adapter.submission_config.open"
_SPEC_CONFIG_VECTORS = (
    (b"{}", "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"),
    (
        ('{"prompt":"你好","skills":[{"image":"registry.example/ns/skill@sha256:'
         '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","name":"demo"}]}')
        .encode("utf-8"),
        "sha256:38c4b5485e6c13db1a1bc9a91d4fc814bdd002a47f59685ff028d8d991575d03",
    ),
)


def expected_tool_context(tenant_id, agent_id, aggregate_id, request_id, call_id):
    payload = json.dumps(
        [tenant_id, agent_id, aggregate_id, request_id, call_id],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8", "backslashreplace")
    return ToolContext(call_id, hashlib.sha256(payload).hexdigest())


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
                                "id": item.get("id", f"call_{index}_{pos}"),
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
                    "model": body.get("model", "mock-model"),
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


def _append_tool_invocation(path, arguments):
    context = current_tool_context()
    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps([
            context.call_id if context else None, context.idempotency_key if context else None, arguments,
        ]) + "\n")
        file.flush()
        os.fsync(file.fileno())


def _kill_during_tool(config, name, log, submission_id, approval, with_identity, retryable):
    def crash(tool_name, arguments, *args, **kwargs):
        if tool_name != name:
            return execute_local_tool_result(tool_name, arguments, *args, **kwargs)
        _append_tool_invocation(log, arguments)
        os.kill(os.getpid(), signal.SIGKILL)

    def policy(tool_name):
        return "retryable" if retryable and tool_name == name else tool_recovery_policy(tool_name)

    with (
        patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=crash),
        patch("vela_langgraph_adapter.adapter.tool_recovery_policy", side_effect=policy),
        patch("vela_langgraph_adapter.graph.tool_recovery_policy", side_effect=policy),
    ):
        adapter = LangGraphAdapter(config=config)
        adapter.open()
        if submission_id is None:
            identity = {"tenantId": "tenant", "agentId": _IDENTITY_AGENT} if with_identity else {}
            submission_id = adapter.submit(SubmitRequest("crash", "run", "group", **identity)).submissionId
        if approval is not None:
            wait_pending(adapter, submission_id)
            adapter.input(submission_id, approval)
        wait_terminal(adapter, submission_id)


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class LangGraphConfigAndToolTests(unittest.TestCase):
    def test_config_revision_mode_and_mount_defaults(self) -> None:
        env = {"VELA_LLM_BASE_URL": "http://127.0.0.1:1/v1", "VELA_LLM_MODEL": "mock-model"}
        for fields in ({}, {"VELA_CONFIG_DIR": ""}):
            config = LangGraphConfig.from_env({**env, **fields})
            self.assertEqual(config.config_dir, Path("/run/vela/config"))
            self.assertEqual(config.config_revision_mode, "echo")
        with self.assertRaisesRegex(ValueError, "VELA_LANGGRAPH_CONFIG_REVISION"):
            LangGraphConfig.from_env({**env, "VELA_LANGGRAPH_CONFIG_REVISION": "unknown"})

    def test_pricing_config_defaults(self) -> None:
        env = {"VELA_LLM_BASE_URL": "http://127.0.0.1:1/v1", "VELA_LLM_MODEL": "mock-model"}
        self.assertIsNone(LangGraphConfig.from_env(env).run_budget_pricing_dir)
        enabled = {**env, "VELA_RUN_BUDGET_PRICING": "1"}
        self.assertEqual(LangGraphConfig.from_env(enabled).run_budget_pricing_dir, Path("/run/vela/config"))
        self.assertEqual(
            LangGraphConfig.from_env({**enabled, "VELA_CONFIG_DIR": ""}).run_budget_pricing_dir,
            Path("/run/vela/config"),
        )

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
            self.assertIs(features["submissionIdentity"], True)
            for key in (
                "approvals",
                "subagentCalls",
                "eventWaits",
                "inputInjection",
                "handoff",
                "agentIdentity",
            ):
                self.assertNotIn(key, features)
            self.assertTrue(features["artifacts"])
            self.assertIs(features["modelSelection"], True)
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
            self.assertIs(p_features["modelSelection"], False)
            self.assertIs(p_features["submissionIdentity"], False)
            self.assertNotIn("inputInjection", p_features)
            self.assertTrue(pending.supports_input())

    def test_safe_env_allowlist_matches_ts_baseline(self) -> None:
        saved = {
            key: os.environ.get(key)
            for key in ("LC_CTYPE", "TMP", "TEMP", "VELA_API_TOKEN", "OPENAI_API_KEY")
        }
        try:
            os.environ["LC_CTYPE"] = "C.UTF-8"
            os.environ["TMP"] = "/tmp"
            os.environ["TEMP"] = "/tmp"
            os.environ["VELA_API_TOKEN"] = "secret-token"
            os.environ["OPENAI_API_KEY"] = "sk-secret"
            env = sanitized_env()
        finally:
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        self.assertEqual(env.get("LC_CTYPE"), "C.UTF-8")
        self.assertEqual(env.get("TMP"), "/tmp")
        self.assertEqual(env.get("TEMP"), "/tmp")
        self.assertNotIn("VELA_API_TOKEN", env)
        self.assertNotIn("OPENAI_API_KEY", env)
        for key in env:
            self.assertFalse(key.startswith("VELA_"))

    def test_config_artifact_retention_days(self) -> None:
        base = {
            "VELA_LLM_BASE_URL": "http://127.0.0.1:1/v1",
            "VELA_LLM_MODEL": "mock-model",
        }
        self.assertEqual(LangGraphConfig.from_env(base).artifact_retention_days, 7)
        self.assertEqual(
            LangGraphConfig.from_env(
                {**base, "VELA_ARTIFACT_RETENTION_DAYS": "0"}
            ).artifact_retention_days,
            0,
        )
        self.assertEqual(
            LangGraphConfig.from_env(
                {**base, "VELA_ARTIFACT_RETENTION_DAYS": " 2 "}
            ).artifact_retention_days,
            2,
        )
        for raw in ("-1", "+7", "1e2", "0x10", "1.5", "١", "garbage"):
            with self.subTest(raw=raw), self.assertRaisesRegex(
                ValueError, "VELA_ARTIFACT_RETENTION_DAYS"
            ):
                LangGraphConfig.from_env(
                    {**base, "VELA_ARTIFACT_RETENTION_DAYS": raw}
                )

    def test_bash_timeout_normalization_and_fractional_floor(self) -> None:
        self.assertEqual(normalize_bash_timeout(None), 120)
        self.assertEqual(normalize_bash_timeout(0), 120)
        self.assertEqual(normalize_bash_timeout(-5), 120)
        self.assertEqual(normalize_bash_timeout("10"), 120)
        self.assertEqual(normalize_bash_timeout(True), 120)
        self.assertEqual(normalize_bash_timeout(float("nan")), 120)
        self.assertEqual(normalize_bash_timeout(float("inf")), 120)
        self.assertEqual(normalize_bash_timeout(0.01), 1)
        self.assertEqual(normalize_bash_timeout(0.5), 1)
        self.assertEqual(normalize_bash_timeout(1.2), 2)
        self.assertEqual(normalize_bash_timeout(600), 600)
        self.assertEqual(normalize_bash_timeout(600.1), 600)
        self.assertEqual(normalize_bash_timeout(9999), 600)

    def test_tool_output_bounds_symlinks_and_large_read(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            workspace = root / "workspace"
            workspace.mkdir()
            large = "a" * 40000
            (workspace / "large.txt").write_text(large, encoding="utf-8")
            result = execute_local_tool_result("read", {"path": "large.txt"}, workspace)
            self.assertFalse(result.is_error)
            self.assertTrue(result.truncated)
            self.assertEqual(result.original_bytes, len(large))
            self.assertLessEqual(len(result.output.encode("utf-8")), MAX_LOCAL_OUTPUT_BYTES)
            self.assertIn("truncated", result.output)

            result = execute_local_tool_result(
                "bash",
                {"command": "python3 -c 'print(\"b\"*40000)'"},
                workspace,
            )
            self.assertFalse(result.is_error, result.error)
            self.assertTrue(result.truncated)
            self.assertGreaterEqual(result.original_bytes or 0, 40000)
            self.assertLessEqual(len(result.output.encode("utf-8")), MAX_LOCAL_OUTPUT_BYTES)
            self.assertIn("truncated", result.output)

            outside = root / "outside.txt"
            outside.write_text("safe", encoding="utf-8")
            link = workspace / "link.txt"
            link.symlink_to(outside)
            result = execute_local_tool_result(
                "write", {"path": "link.txt", "content": "evil"}, workspace
            )
            self.assertTrue(result.is_error)
            self.assertEqual(outside.read_text(encoding="utf-8"), "safe")
            result = execute_local_tool_result(
                "edit",
                {"path": "link.txt", "oldText": "safe", "newText": "evil"},
                workspace,
            )
            self.assertTrue(result.is_error)
            self.assertEqual(outside.read_text(encoding="utf-8"), "safe")

            outside_dir = root / "outside-dir"
            outside_dir.mkdir()
            (workspace / "linkdir").symlink_to(outside_dir)
            result = execute_local_tool_result(
                "write", {"path": "linkdir/new.txt", "content": "evil"}, workspace
            )
            self.assertTrue(result.is_error)
            self.assertFalse((outside_dir / "new.txt").exists())

            # bash keeps bounded tails for both stdout and stderr (stdout cannot evict stderr).
            result = execute_local_tool_result(
                "bash",
                {
                    "command": (
                        "python3 -c 'import sys; "
                        "sys.stdout.write(\"A\"*40000+\"STDOUT_TAIL\\n\"); "
                        "sys.stderr.write(\"B\"*40000+\"STDERR_TAIL\\n\")'"
                    )
                },
                workspace,
            )
            self.assertFalse(result.is_error, result.error)
            self.assertTrue(result.truncated)
            self.assertLessEqual(len(result.output.encode("utf-8")), MAX_LOCAL_OUTPUT_BYTES)
            self.assertIn("STDOUT_TAIL", result.output)
            self.assertIn("STDERR_TAIL", result.output)
            self.assertIn("truncated", result.output)
            self.assertNotIn("A" * 20000, result.output)
            self.assertNotIn("B" * 20000, result.output)

    def test_tool_confinement_env_and_schemas(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            result = execute_local_tool_result(
                "write", {"path": "notes/a.txt", "content": "hello"}, root
            )
            self.assertFalse(result.is_error)
            self.assertIn("wrote", result.output)
            result = execute_local_tool_result("read", {"path": "notes/a.txt"}, root)
            self.assertFalse(result.is_error)
            self.assertEqual(result.output, "hello")
            result = execute_local_tool_result(
                "edit",
                {"path": "notes/a.txt", "oldText": "hello", "newText": "world"},
                root,
            )
            self.assertFalse(result.is_error)
            self.assertEqual((root / "notes/a.txt").read_text(), "world")
            # Undeclared aliases are rejected strictly (schema only declares oldText/newText).
            result = execute_local_tool_result(
                "edit",
                {"path": "notes/a.txt", "old_string": "world", "new_string": "alias"},
                root,
            )
            self.assertTrue(result.is_error)
            self.assertIn("unknown field", result.error or "")
            self.assertIn("old_string", result.error or "")
            result = execute_local_tool_result(
                "edit",
                {"path": "notes/a.txt", "oldText": "world", "newString": "alias"},
                root,
            )
            self.assertTrue(result.is_error)
            self.assertIn("unknown field", result.error or "")
            self.assertEqual((root / "notes/a.txt").read_text(), "world")
            result = execute_local_tool_result("read", {"path": "../escape.txt"}, root)
            self.assertTrue(result.is_error)
            self.assertIn("escapes", result.error or "")
            env = sanitized_env()
            for key in env:
                self.assertFalse(key.startswith("VELA_"))
            result = execute_local_tool_result("bash", {"command": "printf ok"}, root)
            self.assertFalse(result.is_error)
            self.assertEqual(result.output, "ok")

        validation = validate_call_agent(
            {
                "agent": "analyst",
                "prompt": "do work",
                "artifacts": [{"uri": "s3://b/x", "extra": 1}],
            }
        )
        self.assertIsNone(validation.error)
        assert validation.arguments is not None
        self.assertEqual(validation.arguments["artifacts"], [{"uri": "s3://b/x"}])
        validation = validate_call_agent(
            {"agent": "analyst", "prompt": "p", "artifacts": [{"uri": "a" * 2200}]}
        )
        self.assertIn("invalid_artifacts", validation.error or "")
        validation = validate_wait_for_event({"source": "webhook", "key": "k" * 201})
        self.assertIn("Validation failed", validation.error or "")
        validation = validate_wait_for_event({"source": "timer", "at": 1700000000000})
        self.assertIsNone(validation.error)
        self.assertEqual(validation.arguments, {"source": "timer", "at": 1700000000000})

    def test_safe_error_detail_is_bounded_and_redacted(self) -> None:
        detail = _safe_error_detail(
            RuntimeError(
                "boom api_key=sk-supersecret-123456 token=topsecret "
                + "payload " * 200
            )
        )
        self.assertTrue(detail.startswith("RuntimeError: boom"))
        self.assertNotIn("supersecret", detail)
        self.assertNotIn("topsecret", detail)
        self.assertLessEqual(len(detail), 310)
        self.assertNotIn("\n", detail)


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class LangGraphAdapterFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.workspace = self.root / "workspace"
        self.state_dir = self.root / "state"
        self.mock = ScriptedChatServer()
        self.addCleanup(self.mock.close)

    def make_adapter(
        self, *, store=None, **options,
    ):
        adapter = LangGraphAdapter(config=self.make_config(**options), store=store)
        adapter.open()
        return adapter

    def make_config(
        self,
        *,
        pending: bool = False,
        approvals: str = "",
        artifact_env=None,
        identity_env=None,
        pricing: str | None = None,
        config_mode: str = "echo",
        available_models: str | None = None,
    ):
        env = {
            "VELA_LLM_BASE_URL": self.mock.base_url,
            "VELA_LLM_MODEL": "mock-model",
            "VELA_LLM_API_KEY": "test-key",
            "VELA_WORKSPACE_ROOT": str(self.workspace),
            "VELA_STATE_DIR": str(self.state_dir),
            "VELA_DURABLE_PENDING": "1" if pending else "0",
            "VELA_APPROVAL_TOOLS": approvals,
            "VELA_CONFIG_DIR": str(self.root / "config"),
            "VELA_LANGGRAPH_CONFIG_REVISION": config_mode,
        }
        if pricing is not None:
            env["VELA_RUN_BUDGET_PRICING"] = pricing
        if available_models is not None:
            env["VELA_LLM_AVAILABLE_MODELS"] = available_models
        env.update(artifact_env or {})
        env.update(identity_env or {})
        return LangGraphConfig.from_env(env)

    def crash_tool(self, config, name, log, submission_id=None, approval=None, *, with_identity=True, retryable=False):
        process = multiprocessing.get_context("spawn").Process(
            target=_kill_during_tool,
            args=(config, name, log, submission_id, approval, with_identity, retryable),
        )
        process.start()
        try:
            process.join(timeout=12)
            self.assertEqual(process.exitcode, -signal.SIGKILL)
        finally:
            if process.is_alive():
                process.kill()
                process.join()
            process.close()

    def script_crash_tool(self, call_id, name, arguments, *, earlier_turns=()):
        self.mock.set_script([
            *earlier_turns,
            {"toolCalls": [{"id": call_id, "name": name, "arguments": arguments}]},
            lambda body: {"text": [
                message["content"] for message in body["messages"] if message.get("tool_call_id") == call_id
            ][-1]},
        ])

    def mount_pricing(self, version, data=_PRICING_TABLE, *, digest=None):
        digest = digest or "sha256:" + hashlib.sha256(data).hexdigest()
        path = self.root / "config" / "pricing" / version / digest.replace(":", "-") / "table.json"
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        return {"version": version, "digest": digest}, path

    def test_admission_recovers_on_both_sides_of_submission_commit(self) -> None:
        original = SubmitRequest("crash", "original", config=ConfigRef("original", "sha256:abc"))
        retry = SubmitRequest("crash", "retry", config=ConfigRef("retry", "sha256:def"))
        for backend in ("file", "memory"):
            for committed in (False, True):
                with self.subTest(backend=backend, committed=committed):
                    root = self.state_dir / f"{backend}-{committed}"
                    store = FileStateStore(root) if backend == "file" else MemoryStateStore()
                    adapter = self.make_adapter(store=store)
                    self.addCleanup(adapter.close)
                    original_put = store.put
                    calls_before_crash = len(self.mock.calls)

                    def crash_at_commit(namespace, key, value):
                        if namespace == "submissions":
                            if committed:
                                original_put(namespace, key, value)
                            raise SystemExit("simulated process exit")
                        original_put(namespace, key, value)

                    with patch.object(store, "put", side_effect=crash_at_commit):
                        with self.assertRaisesRegex(SystemExit, "simulated process exit"):
                            adapter.submit(original)
                    self.assertEqual(len(self.mock.calls), calls_before_crash)

                    # Reopen the persisted files, or reuse the process-local memory store.
                    if backend == "file":
                        store = FileStateStore(root)
                    reservation = store.get("requests", original.requestId)
                    original_id = reservation["submissionId"]
                    self.assertEqual(adapter.status(original_id) is not None, committed)
                    restarted = self.make_adapter(store=store)
                    self.addCleanup(restarted.close)
                    self.assertEqual(store.get("requests", original.requestId) is not None, committed)
                    admission = restarted.submit(retry)
                    self.assertEqual(admission.created, not committed)
                    self.assertEqual(admission.submissionId == original_id, committed)
                    self.assertEqual(set(store.list("submissions")), {str(admission.submissionId)})
                    index = store.get("requests", retry.requestId)
                    self.assertEqual(index["submissionId"], admission.submissionId)
                    expected_config = original.config if committed else retry.config
                    self.assertEqual(restarted.status(admission.submissionId).config, expected_config.to_dict())
                    duplicate = restarted.submit(original)
                    self.assertEqual(duplicate.submissionId, admission.submissionId)
                    self.assertFalse(duplicate.created)
                    if not committed:
                        wait_terminal(restarted, admission.submissionId)

    def test_restart_recovers_legacy_submission_missing_request_index(self) -> None:
        store = FileStateStore(self.state_dir)
        store.put("meta", "nextSubmissionId", 1)
        config = ConfigRef("original", "sha256:abc")
        store.put("submissions", "1", {
            "submissionId": 1, "requestId": "legacy", "status": "queued", "prompt": "original",
            "aggregateId": "group", "config": config.to_dict(),
        })
        adapter = self.make_adapter(store=FileStateStore(self.state_dir))
        self.addCleanup(adapter.close)
        replay = adapter.submit(SubmitRequest("legacy", "retry", config=ConfigRef("retry", "sha256:def")))
        self.assertEqual(replay.submissionId, 1)
        self.assertFalse(replay.created)
        self.assertEqual(adapter.status(1).config, config.to_dict())
        self.assertEqual(set(store.list("submissions")), {"1"})
        self.assertEqual(store.get("requests", "legacy")["submissionId"], 1)

    def mount_revision(self, data, digest=None):
        digest = digest or "sha256:" + hashlib.sha256(data).hexdigest()
        path = self.root / "config" / "revisions" / digest.replace(":", "-") / "config.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return ConfigRef(revisionId="rev_a", digest=digest), path

    def test_config_verify_http_admission_and_retry(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store, pricing="1", config_mode="verify")
        self.addCleanup(adapter.close)
        token = "test-token-1234567890"
        server = RuntimeServer(adapter, token=token, port=0).start()
        self.addCleanup(server.stop)
        connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
        self.addCleanup(connection.close)

        def request(method, path, body=None):
            connection.request(
                method, path, json.dumps(body) if body is not None else None,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        def submit(request_id, **fields):
            return request("POST", "/submissions", {"requestId": request_id, "prompt": "hello", **fields})

        empty, digest = _SPEC_CONFIG_VECTORS[0]
        ref = {"revisionId": "rev_a", "digest": digest}
        bad_format = (400, {"error": "invalid config"})
        mismatch = (409, {"error": "config mismatch"})
        with patch(_OPEN_CONFIG, create=True) as read, patch(_LOAD_PRICING) as pricing:
            for malformed in (None, {"revisionId": "rev_a"}, *(
                {**ref, "digest": invalid}
                for invalid in ("../config", digest.upper(), digest + "\n", "", 1, "x" * 257)
            )):
                with self.subTest(malformed=malformed):
                    self.assertEqual(submit("new", config=malformed, runBudget={}), bad_format)
            read.assert_not_called()
            pricing.assert_not_called()

        self.assertEqual(submit("new", config=ref, runBudget={}), mismatch)
        self.assertEqual(submit("new", toolCallPolicy={"matchAll": True}),
                         (400, {"error": "toolCallPolicy is not supported"}))
        _, path = self.mount_revision(empty + b"\n", digest)
        self.assertEqual(submit("new", config=ref), mismatch)
        corrupt_ref, _ = self.mount_revision(b"{")
        self.assertEqual(submit("new", config=corrupt_ref.to_dict()), mismatch)
        with patch(_OPEN_CONFIG, create=True, side_effect=PermissionError):
            self.assertEqual(submit("new", config=ref), mismatch)
        self.assertEqual(request("GET", "/readyz"), (200, adapter.health().to_dict()))
        self.assertEqual(store.list("requests"), {})
        self.assertEqual(store.list("submissions"), {})
        self.assertIsNone(store.get("meta", "nextSubmissionId"))

        path.write_bytes(empty)
        for index, config in enumerate((ref, {**ref, "revisionId": "../../different"}), 1):
            status, admitted = submit(f"req-{index}", config=config)
            self.assertEqual(status, 202, admitted)
            self.assertEqual(admitted["submissionId"], index)
            status, record = request("GET", f"/submissions/{index}")
            self.assertEqual((status, record["config"]), (200, config))
            self.assertNotIn("configBytesBase64", record)
            self.assertNotIn("configApplicationVersion", record)

        path.unlink()
        with patch(_OPEN_CONFIG, create=True, side_effect=PermissionError) as read:
            for config in (ref, None, {**ref, "digest": "other"}):
                self.assertEqual(submit("req-1", config=config, runBudget={}), (202, {
                    "submissionId": 1, "requestId": "req-1", "created": False,
                }))
            self.assertEqual(submit("req-1", toolCallPolicy=None), (202, {
                "submissionId": 1, "requestId": "req-1", "created": False,
            }))
            status, admitted = submit("plain")
            self.assertEqual(status, 202)
            self.assertNotIn("config", request("GET", f'/submissions/{admitted["submissionId"]}')[1])
            read.assert_not_called()
        self.assertEqual(request("GET", "/submissions/1")[1]["config"], ref)
        status, capabilities = request("GET", "/capabilities")
        self.assertEqual(status, 200)
        self.assertEqual(capabilities["features"]["configRevision"], "verify")

    def test_model_admission_dedup_get_echo_and_file_persistence(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(
            store=store, available_models="mock-model,mock-model-a,mock-model-b",
        )
        self.addCleanup(adapter.close)
        token = "test-token-1234567890"
        server = RuntimeServer(adapter, token=token, port=0).start()
        self.addCleanup(server.stop)
        connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
        self.addCleanup(connection.close)

        def request(method, path, body=None):
            connection.request(
                method, path, json.dumps(body) if body is not None else None,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        def submit(request_id, model=Ellipsis):
            body = {"requestId": request_id, "prompt": "hello"}
            if model is not Ellipsis:
                body["model"] = model
            return request("POST", "/submissions", body)

        invalid = (
            None, [], "openai/mock-model-a", {}, {"provider": "openai"},
            {"provider": "openai", "id": "mock-model-a", "extra": True},
            {"provider": " ", "id": "mock-model-a"},
            {"provider": "openai", "id": "x" * 129},
        )
        for index, model in enumerate(invalid):
            with self.subTest(model=model):
                self.assertEqual(
                    submit(f"invalid-{index}", model), (400, {"error": "invalid model"}),
                )
        for index, model in enumerate((
            {"provider": "other", "id": "mock-model"},
            {"provider": "openai", "id": "not-configured"},
        )):
            self.assertEqual(
                submit(f"unavailable-{index}", model),
                (400, {"error": "model not available"}),
            )
        self.assertEqual(store.list("submissions"), {})
        self.assertEqual(store.list("requests"), {})
        self.assertIsNone(store.get("meta", "nextSubmissionId"))

        selected = {"provider": "openai", "id": "mock-model-a"}
        status, admitted = submit("selected", selected)
        self.assertEqual(status, 202, admitted)
        # A replay returns the original admission before looking at any model value.
        for replay_model in (
            None,
            {"provider": "", "id": ""},
            {"provider": "openai", "id": "not-configured"},
            {"provider": "other", "id": "mock-model"},
        ):
            with self.subTest(replay_model=replay_model):
                self.assertEqual(submit("selected", replay_model), (202, {
                    "submissionId": admitted["submissionId"], "requestId": "selected",
                    "created": False,
                }))
        status, record = request("GET", f'/submissions/{admitted["submissionId"]}')
        self.assertEqual((status, record["model"]), (200, selected))
        done = wait_terminal(adapter, admitted["submissionId"])
        self.assertEqual(done.model, selected)
        self.assertEqual(self.mock.calls[-1]["body"]["model"], selected["id"])
        self.assertEqual(store.get("submissions", str(done.submissionId))["model"], selected)

        adapter.close()
        reopened = self.make_adapter(store=FileStateStore(self.state_dir))
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.status(done.submissionId).model, selected)

    def test_model_is_rejected_with_memory_store(self) -> None:
        adapter = self.make_adapter(
            store=MemoryStateStore(), available_models="mock-model,mock-model-a",
        )
        self.addCleanup(adapter.close)
        self.assertIs(adapter.capabilities().features["modelSelection"], False)
        token = "test-token-1234567890"
        server = RuntimeServer(adapter, token=token, port=0).start()
        self.addCleanup(server.stop)
        connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
        self.addCleanup(connection.close)

        def request(method, path, body=None):
            connection.request(
                method, path, json.dumps(body) if body is not None else None,
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        def submit(request_id, model=Ellipsis):
            body = {"requestId": request_id, "prompt": "hello"}
            if model is not Ellipsis:
                body["model"] = model
            return request("POST", "/submissions", body)

        self.assertEqual(
            submit("mem-model", {"provider": "openai", "id": "mock-model-a"}),
            (400, {"error": "model not available"}),
        )
        self.assertEqual(
            submit("mem-invalid", {"provider": ""}),
            (400, {"error": "invalid model"}),
        )
        self.assertEqual(adapter._store.list("submissions"), {})
        self.assertEqual(adapter._store.list("requests"), {})
        self.assertIsNone(adapter._store.get("meta", "nextSubmissionId"))
        self.assertEqual(request("GET", "/submissions/1"), (404, {"error": "submission not found"}))

        # Direct admission follows the same capability and dedup contract.
        with self.assertRaises(HttpError) as ctx:
            adapter.submit(SubmitRequest("mem-direct", "p", model=ModelRef("openai", "mock-model-a")))
        self.assertEqual((ctx.exception.status, str(ctx.exception)), (400, "model not available"))

        # An existing requestId replays before any model validation.
        status, admitted = submit("mem-replay")
        self.assertEqual(status, 202, admitted)
        self.assertEqual(
            submit("mem-replay", {"provider": ""}),
            (202, {
                "submissionId": admitted["submissionId"], "requestId": "mem-replay",
                "created": False,
            }),
        )
        status, record = request("GET", f'/submissions/{admitted["submissionId"]}')
        self.assertEqual(status, 200)
        self.assertNotIn("model", record)
        done = wait_terminal(adapter, admitted["submissionId"])
        self.assertEqual(done.status, "done")
        self.assertEqual(self.mock.calls[-1]["body"]["model"], "mock-model")

    def test_model_switches_per_submission_within_one_conversation(self) -> None:
        adapter = self.make_adapter(available_models="mock-model,mock-model-a,mock-model-b")
        self.addCleanup(adapter.close)
        self.mock.set_script([{"text": "a"}, {"text": "default"}, {"text": "b"}])
        selected = (
            ModelRef("openai", "mock-model-a"),
            Ellipsis,
            ModelRef("openai", "mock-model-b"),
        )
        expected = ("mock-model-a", "mock-model", "mock-model-b")
        for index, (model, model_id) in enumerate(zip(selected, expected)):
            admission = adapter.submit(SubmitRequest(
                f"turn-{index}", f"prompt-{index}", aggregateId="shared", model=model,
            ))
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.model, {"provider": "openai", "id": model_id})
            self.assertEqual(done.usage[0]["model"], model_id)
        self.assertEqual(
            [call["body"]["model"] for call in self.mock.calls], list(expected),
        )

    def test_pending_restart_resumes_with_persisted_model(self) -> None:
        selected = ModelRef("openai", "mock-model-a")
        config = self.make_config(
            pending=True, approvals="bash", available_models="mock-model,mock-model-a",
        )
        adapter = LangGraphAdapter(config=config, store=FileStateStore(self.state_dir))
        adapter.open()
        self.addCleanup(adapter.close)
        self.mock.set_script([
            {"toolCalls": [{
                "id": "call_model", "name": "bash",
                "arguments": {"command": "printf persisted"},
            }]},
            {"text": "resumed"},
        ])
        admission = adapter.submit(SubmitRequest("persisted-model", "park", model=selected))
        pending = wait_pending(adapter, admission.submissionId).pendingInputs[0]
        adapter.close()

        reopened = LangGraphAdapter(config=config, store=FileStateStore(self.state_dir))
        reopened.open()
        self.addCleanup(reopened.close)
        restored = wait_pending(reopened, admission.submissionId)
        self.assertEqual(restored.model, selected.to_dict())
        self.assertEqual(restored.pendingInputs[0]["id"], pending["id"])
        reopened.input(
            admission.submissionId,
            InputRequest("approve-model", "approve", {}, pending["id"]),
        )
        done = wait_terminal(reopened, admission.submissionId)
        self.assertEqual((done.status, done.answer), ("done", "resumed"))
        self.assertEqual(done.model, selected.to_dict())
        self.assertEqual(
            [call["body"]["model"] for call in self.mock.calls], [selected.id] * 2,
        )

    def test_config_echo_preserves_opaque_digest(self) -> None:
        adapter = self.make_adapter()
        self.addCleanup(adapter.close)
        self.assertEqual(adapter.capabilities().features["configRevision"], "echo")
        config = {"revisionId": "rev_echo", "digest": " opaque/digest "}
        request = parse_submit_request(
            {"requestId": "echo", "prompt": "hello", "config": config},
            defer_config_validation=True,
        )
        with patch(_OPEN_CONFIG, create=True, side_effect=AssertionError) as read:
            admitted = adapter.submit(request)
            record = wait_terminal(adapter, admitted.submissionId)
            read.assert_not_called()
        self.assertEqual(record.config, config)
        self.assertEqual(self.mock.calls[0]["body"]["messages"], [{"role": "user", "content": "hello"}])

    def test_config_verify_reads_once_for_concurrent_request_id(self) -> None:
        adapters = [
            self.make_adapter(store=FileStateStore(self.state_dir), config_mode="verify")
            for _ in range(2)
        ]
        for adapter in adapters:
            self.addCleanup(adapter.close)
        config, _ = self.mount_revision(*_SPEC_CONFIG_VECTORS[0])
        request = SubmitRequest("concurrent", "hello", config=config)
        with patch(_LOAD_CONFIG, wraps=load_config_snapshot) as verify:
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(adapter.submit, request) for adapter in adapters]
                results = [future.result(timeout=3) for future in futures]
            verify.assert_called_once()
        self.assertEqual(len({result.submissionId for result in results}), 1)
        self.assertEqual(sum(result.created for result in results), 1)
        self.assertEqual(wait_terminal(adapters[0], results[0].submissionId).config, config.to_dict())

    def test_config_rejection_preserves_orphan_reservation_until_valid_retry(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store, config_mode="verify")
        self.addCleanup(adapter.close)
        config, path = self.mount_revision(*_SPEC_CONFIG_VECTORS[0])
        request = SubmitRequest("retry", "hello", config=config)
        with patch.object(adapter, "_save_submission_locked", side_effect=SystemExit):
            with self.assertRaises(SystemExit):
                adapter.submit(request)
        reservation = store.get("requests", request.requestId)
        self.assertEqual(store.list("submissions"), {})

        path.unlink()
        with self.assertRaisesRegex(HttpError, "config mismatch") as rejected:
            adapter.submit(request)
        self.assertEqual(rejected.exception.status, 409)
        self.assertEqual(store.get("requests", request.requestId), reservation)
        self.assertEqual(store.get("meta", "nextSubmissionId"), reservation["submissionId"])
        self.assertEqual(store.list("submissions"), {})

        self.mount_revision(*_SPEC_CONFIG_VECTORS[0])
        admission = adapter.submit(request)
        self.assertTrue(admission.created)
        self.assertEqual(store.get("requests", request.requestId)["submissionId"], admission.submissionId)
        self.assertEqual(wait_terminal(adapter, admission.submissionId).config, config.to_dict())

    def test_config_uses_persisted_verified_bytes_after_mount_changes_and_wake(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store, pending=True, approvals="bash", config_mode="verify")
        self.addCleanup(adapter.close)
        data, digest = _SPEC_CONFIG_VECTORS[1]
        spec_config, _ = self.mount_revision(data, digest)
        text_config = b'{"instructions":"Keep the rules","prompt":"Fixed context"}'
        config, path = self.mount_revision(text_config)
        self.mock.set_script([
            {"text": "vector"},
            {"toolCalls": [{"id": "call_config", "name": "bash", "arguments": {"command": "echo fixed"}}]},
            {"text": "resumed"},
        ])
        vector = adapter.submit(SubmitRequest("vector", "first", config=spec_config))
        self.assertEqual(wait_terminal(adapter, vector.submissionId).status, "done")
        self.assertEqual(self.mock.calls[0]["body"]["messages"][0], {"role": "system", "content": "你好"})

        def verify_once(*args):
            verified = load_config_snapshot(*args)
            path.write_bytes(b'{"prompt":"changed mount"}')
            return verified

        with patch(_LOAD_CONFIG, side_effect=verify_once) as verify:
            admission = adapter.submit(SubmitRequest("fixed", "user message", config=config))
            pending = wait_pending(adapter, admission.submissionId)
            verify.assert_called_once()
        stored = store.get("submissions", str(admission.submissionId))
        self.assertEqual(base64.b64decode(stored["configBytesBase64"]), text_config)
        self.assertEqual(stored["configApplicationVersion"], 1)

        adapter.prepare_sleep()
        adapter.close()
        path.unlink()
        with patch(_OPEN_CONFIG, create=True, side_effect=AssertionError) as read:
            reopened = self.make_adapter(pending=True, approvals="bash", config_mode="verify")
            self.addCleanup(reopened.close)
            reopened.wake()
            restored = reopened.status(admission.submissionId)
            self.assertEqual(restored.config, config.to_dict())
            self.assertEqual(restored.pendingInputs, pending.pendingInputs)
            request = InputRequest("approve-config", "approve", {}, restored.pendingInputs[0]["id"])
            receipt = reopened.input(admission.submissionId, request)
            done = wait_terminal(reopened, admission.submissionId)
            self.assertEqual(reopened.input(admission.submissionId, request), receipt)
            read.assert_not_called()
        self.assertEqual(done.answer, "resumed")
        self.assertEqual(done.config, config.to_dict())
        expected = [
            {"role": "system", "content": "Keep the rules\n\nFixed context"},
            {"role": "user", "content": "user message"},
        ]
        self.assertEqual(self.mock.calls[1]["body"]["messages"], expected)
        self.assertEqual(self.mock.calls[2]["body"]["messages"][:len(expected)], expected)

    def test_config_default_and_unversioned_snapshot_messages(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store, pending=True, approvals="bash", config_mode="verify")
        self.addCleanup(adapter.close)
        vectors = (
            (b"{}", []),
            (b'{"instructions":"","prompt":""}', []),
            (b'{"instructions":"  "}', [{"role": "system", "content": "  "}]),
        )
        self.mock.set_script([
            *[{"text": "done"} for _ in vectors],
            {"toolCalls": [{"id": "call_legacy_config", "name": "bash", "arguments": {"command": "echo fixed"}}]},
            {"text": "resumed"},
        ])
        user = {"role": "user", "content": "user message"}
        for index, (data, system_messages) in enumerate(vectors):
            config, _ = self.mount_revision(data)
            admitted = adapter.submit(SubmitRequest(f"vector-{index}", user["content"], config=config))
            self.assertEqual(wait_terminal(adapter, admitted.submissionId).status, "done")
            self.assertEqual(self.mock.calls[index]["body"]["messages"], [*system_messages, user])

        config, path = self.mount_revision(b'{"instructions":"rules","prompt":"context"}')
        admitted = adapter.submit(SubmitRequest("legacy", user["content"], config=config))
        pending = wait_pending(adapter, admitted.submissionId).pendingInputs[0]
        adapter.close()
        key = str(admitted.submissionId)
        record = store.get("submissions", key)
        del record["configApplicationVersion"]
        store.put("submissions", key, record)
        path.unlink()

        reopened = self.make_adapter(pending=True, approvals="bash", config_mode="verify")
        self.addCleanup(reopened.close)
        self.assertEqual(wait_pending(reopened, admitted.submissionId).config, config.to_dict())
        reopened.input(admitted.submissionId, InputRequest("approve-legacy", "approve", {}, pending["id"]))
        self.assertEqual(wait_terminal(reopened, admitted.submissionId).answer, "resumed")
        self.assertEqual(self.mock.calls[-1]["body"]["messages"][:3], [
            {"role": "system", "content": "rules"},
            {"role": "system", "content": "context"},
            user,
        ])

    def test_pricing_http_admission_and_restart(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store, pending=True, approvals="bash", pricing="1")
        self.addCleanup(adapter.close)
        token = "test-token-1234567890"
        server = RuntimeServer(adapter, token=token, port=0).start()
        self.addCleanup(server.stop)
        connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
        self.addCleanup(connection.close)

        def submit(request_id, run_budget):
            body = {"requestId": request_id, "prompt": "run tools", "runBudget": run_budget}
            connection.request(
                "POST", "/submissions", json.dumps(body),
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        ref, path = self.mount_pricing("valid")
        missing_file, removed = self.mount_pricing("missing-file")
        removed.unlink()
        wrong_digest, _ = self.mount_pricing(
            "wrong-digest", b'{"providers":{},"schemaVersion":1}', digest=ref["digest"],
        )
        invalid_table, _ = self.mount_pricing("invalid-table", b'{"providers":{},"schemaVersion":2}')
        for label, budget in (
            ("missing-version", {"pricing": {**ref, "version": "missing-version"}}),
            ("missing-file", {"pricing": missing_file}),
            ("wrong-digest", {"pricing": wrong_digest}),
            ("invalid-table", {"pricing": invalid_table}),
            ("invalid-version", {"pricing": {**ref, "version": "../valid"}}),
            ("invalid-digest", {"pricing": {**ref, "digest": "sha256:abc"}}),
            ("null", None),
            ("array", []),
            ("missing-ref", {}),
            ("null-ref", {"pricing": None}),
        ):
            with self.subTest(label=label):
                self.assertEqual(
                    submit(label, budget), (400, {"error": "budget pricing snapshot unavailable"}),
                )
                self.assertEqual(store.list("requests"), {})
                self.assertEqual(store.list("submissions"), {})
                self.assertIsNone(store.get("meta", "nextSubmissionId"))

        call = {"id": "call_pricing", "name": "bash", "arguments": {"command": "echo priced"}}
        self.mock.set_script([{"toolCalls": [call]}])
        with patch.object(store, "put", wraps=store.put) as put:
            status, admission = submit("priced", {"pricing": {**ref, "ignored": True}})
            self.assertEqual(status, 202, admission)
            self.assertTrue(admission["created"])
            submission_id = admission["submissionId"]
            self.assertEqual(submission_id, 1)
            first_write = next(write.args[2] for write in put.call_args_list if write.args[0] == "submissions")
            self.assertEqual(first_write["pricingSnapshot"], {
                **ref, "bytesBase64": base64.b64encode(_PRICING_TABLE).decode("ascii"),
            })
        pending = wait_pending(adapter, submission_id)
        self.assertNotIn("pricingSnapshot", pending.to_dict())
        self.assertNotIn("runBudget", adapter.capabilities().features)
        path.unlink()
        self.assertEqual(
            submit("new-request", {"pricing": ref}),
            (400, {"error": "budget pricing snapshot unavailable"}),
        )

        with patch(_LOAD_PRICING, side_effect=AssertionError("read pricing mount on replay")):
            for budget in ({"pricing": ref}, None):
                self.assertEqual(submit("priced", budget), (202, {**admission, "created": False}))
            server.stop()
            restarted = self.make_adapter(pending=True, approvals="bash", pricing="1")
            self.addCleanup(restarted.close)
            self.assertEqual(restarted.status(submission_id).pendingInputs, pending.pendingInputs)
            self.assertEqual(restarted.pricing_snapshot(submission_id), (ref, _PRICING_TABLE))
            replay = restarted.submit(SubmitRequest("priced", "retry", runBudget={"pricing": ref}))
            self.assertEqual(replay.submissionId, submission_id)
            self.assertFalse(replay.created)

    def test_concurrent_priced_submissions_share_one_memory_record(self) -> None:
        store = MemoryStateStore()
        adapter = self.make_adapter(store=store, pricing="1")
        self.addCleanup(adapter.close)
        ref, _ = self.mount_pricing("concurrent")
        request = SubmitRequest("same-request", "prompt", runBudget={"pricing": ref})
        barrier = threading.Barrier(8, timeout=5)

        def submit():
            barrier.wait()
            return adapter.submit(request)

        with patch(_LOAD_PRICING, wraps=load_pricing_snapshot) as load:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(submit) for _ in range(8)]
                admissions = [future.result(timeout=5) for future in futures]
            load.assert_called_once_with(ref, self.root / "config")
        submission_id = admissions[0].submissionId
        self.assertEqual({admission.submissionId for admission in admissions}, {submission_id})
        self.assertEqual(sum(admission.created for admission in admissions), 1)
        self.assertEqual(set(store.list("requests")), {"same-request"})
        self.assertEqual(set(store.list("submissions")), {str(submission_id)})
        self.assertEqual(adapter.pricing_snapshot(submission_id), (ref, _PRICING_TABLE))

    def test_unpriced_admission_skips_mount(self) -> None:
        for toggle, budget_fields in ((None, {"runBudget": None}), ("0", {"runBudget": []}), ("1", {})):
            with self.subTest(toggle=toggle):
                adapter = self.make_adapter(store=MemoryStateStore(), pricing=toggle)
                try:
                    request = parse_submit_request({"requestId": "plain", "prompt": "p", **budget_fields})
                    with patch(_LOAD_PRICING, side_effect=AssertionError("read pricing mount for plain run")):
                        admission = adapter.submit(request)
                        self.assertTrue(admission.created)
                        self.assertIsNone(adapter.pricing_snapshot(admission.submissionId))
                    self.assertEqual(wait_terminal(adapter, admission.submissionId).status, "done")
                finally:
                    adapter.close()

    def test_tool_execution_write_ahead_and_settled_reuse_after_restart(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        self.addCleanup(adapter.close)
        call_id = "call_write_ahead"
        call_identity = f"{call_id}#2"
        read_call = {"id": "call_missing_file", "name": "read", "arguments": {"path": "absent.txt"}}
        self.mock.set_script([
            {"toolCalls": [{**read_call, "id": call_id}]},
            {"toolCalls": [
                {"id": call_id, "name": "bash", "arguments": {"command": "printf original"}},
                read_call,
            ]},
            lambda body: {
                "text": [message["content"] for message in body["messages"]
                         if message.get("tool_call_id") == call_id][-1]
            },
        ])
        admission = adapter.submit(SubmitRequest(
            "write-ahead", "run", "group", tenantId="tenant", agentId=_IDENTITY_AGENT,
        ))
        submission_id = admission.submissionId
        key = str(submission_id)
        store = FileStateStore(self.state_dir)
        pending = wait_pending(adapter, submission_id).pendingInputs[0]
        self.assertEqual(set(store.get("tool_executions", key)), {call_id})
        history_before = adapter.tool_calls(submission_id, 50).tools
        override = {"command": "printf approved"}

        def observe_start(*args, **kwargs):
            invocation = expected_tool_context(
                "tenant", _IDENTITY_AGENT, "group", "write-ahead", call_identity,
            )
            self.assertEqual(current_tool_context(), invocation)
            started = store.get("tool_executions", key)[call_identity]
            self.assertTrue(started.pop("fingerprint"))
            self.assertEqual(started, {
                "requestId": "write-ahead",
                "callId": call_id,
                "callIdentity": call_identity,
                "name": "bash",
                "idempotencyKey": invocation.idempotency_key,
                "arguments": override,
                "recoveryPolicy": "requiresManualResolution",
                "recoveryAttempts": 0,
                "automaticReruns": 0,
                "status": "started",
                "startedAt": adapter._runs[submission_id].tools[call_id]["startedAt"],
                "result": None,
            })
            saver = StateStoreCheckpointSaver(store)
            saved = saver.get_tuple({"configurable": {"thread_id": key}})
            self.assertEqual(
                saved.checkpoint["channel_values"]["messages"][-1].tool_calls[0]["id"],
                call_id,
            )
            return execute_local_tool_result(*args, **kwargs)

        # Stop after the execution result commits, before the retained projection and graph output.
        with (
            patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=observe_start) as execute,
            patch.object(adapter, "_retain_tool_result_locked", side_effect=RunShutdown),
        ):
            adapter.input(submission_id, InputRequest("approve", "approve", {"arguments": override}, pending["id"]))
            run = adapter._runs[submission_id]
            wait_for(lambda: run.thread is not None and not run.thread.is_alive())
            execute.assert_called_once()
        settled = store.get("tool_executions", key)[call_identity]
        self.assertEqual(settled["status"], "done")
        self.assertEqual(settled["modelContent"], "approved")
        self.assertEqual(adapter.tool_calls(submission_id, 50).tools, history_before)
        adapter.close()

        with patch("vela_langgraph_adapter.graph.execute_local_tool_result", wraps=execute_local_tool_result) as execute:
            reopened = self.make_adapter(pending=True, approvals="bash", store=FileStateStore(self.state_dir))
            self.addCleanup(reopened.close)
            self.assertEqual(wait_terminal(reopened, submission_id).answer, "approved")
            execute.assert_called_once()
            self.assertEqual(execute.call_args.args[:2], ("read", {"path": "absent.txt"}))
        executions = store.get("tool_executions", key)
        self.assertEqual(executions[call_identity], settled)
        self.assertEqual(executions["call_missing_file"]["status"], "error")
        self.assertEqual(executions["call_missing_file"]["recoveryPolicy"], "idempotent")
        self.assertTrue(executions["call_missing_file"]["result"]["isError"])
        history = reopened.tool_calls(submission_id, 50).tools
        self.assertEqual([row["callId"] for row in history], [call_id, call_id, "call_missing_file"])

    def test_reused_provider_id_allocates_distinct_identities(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="write")
        self.addCleanup(adapter.close)
        (self.workspace / "a").write_text("AAA", encoding="utf-8")
        (self.workspace / "b").write_text("BBB", encoding="utf-8")
        read_a = {"id": "x", "name": "read", "arguments": {"path": "a"}}
        read_b = {**read_a, "arguments": {"path": "b"}}
        writes = [
            {"id": "x", "name": "write", "arguments": {"path": path, "content": path}}
            for path in ("c", "d")
        ]
        self.mock.set_script([
            {"toolCalls": [read_a]}, {"toolCalls": [read_b]},
            {"toolCalls": [{**read_a, "id": "x#2"}, *writes, read_b, read_b]},
            lambda body: {"text": " ".join(m["content"] for m in body["messages"]
                                           if m.get("role") == "tool" and m["content"] in ("AAA", "BBB"))},
        ])
        run = adapter.submit(SubmitRequest("reuse", "run", "group", tenantId="tenant", agentId=_IDENTITY_AGENT))
        pending = wait_pending(adapter, run.submissionId, count=2).pendingInputs
        self.assertEqual([item["callId"] for item in pending], ["x", "x"])
        for item in pending:
            adapter.input(run.submissionId, InputRequest(item["id"], "approve", {}, item["id"]))
        self.assertEqual(wait_terminal(adapter, run.submissionId).answer, "AAA BBB AAA BBB BBB")
        for path in ("c", "d"):
            self.assertEqual((self.workspace / path).read_text(encoding="utf-8"), path)
        executions = FileStateStore(self.state_dir).get("tool_executions", str(run.submissionId))
        self.assertEqual(set(executions), {"x", "x#2", "x#2#2", "x#3", "x#4", "x#5", "x#6"})
        self.assertEqual(executions["x#2"]["modelContent"], "BBB")
        self.assertEqual(executions["x#2#2"]["callId"], "x#2")
        for identity, row in executions.items():
            self.assertEqual(row["callIdentity"], identity)
            self.assertEqual(row["idempotencyKey"], expected_tool_context(
                "tenant", _IDENTITY_AGENT, "group", "reuse", identity,
            ).idempotency_key)
        history = adapter.tool_calls(run.submissionId, 50).tools
        self.assertEqual([row["callId"] for row in history], ["x", "x", "x#2", "x", "x", "x", "x"])

    def test_failed_started_commit_prevents_tool_execution(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(store=store)
        self.addCleanup(adapter.close)
        self.mock.set_script([{"toolCalls": [
            {"id": "call_fail", "name": "write", "arguments": {"path": "side-effect.txt", "content": "x"}},
        ]}])
        put = store.put

        def fail_start(namespace, key, value):
            if namespace == "tool_executions":
                raise OSError("started commit failed")
            put(namespace, key, value)

        with (
            patch.object(store, "put", side_effect=fail_start),
            patch("vela_langgraph_adapter.graph.execute_local_tool_result") as execute,
            self.assertLogs("vela_langgraph_adapter", level="ERROR") as logs,
        ):
            admission = adapter.submit(SubmitRequest("fail-start", "write"))
            self.assertEqual(wait_terminal(adapter, admission.submissionId).reason, "error")
        self.assertIn("started commit failed", "\n".join(logs.output))
        execute.assert_not_called()
        self.assertEqual(store.list("tool_executions"), {})
        self.assertEqual(adapter.tool_calls(admission.submissionId, 50).tools, [])

    def test_saved_manual_start_recovers_only_into_its_original_slot(self) -> None:
        dispatch = "vela_langgraph_adapter.graph.execute_local_tool_result"
        for orphan in (False, True):
            with self.subTest(orphan=orphan):
                store = FileStateStore(self.state_dir / str(orphan))
                adapter = self.make_adapter(store=store)
                self.addCleanup(adapter.close)
                call_id = "call_write"
                calls_before = len(self.mock.calls)
                self.mock.set_script([
                    {"toolCalls": [{"id": call_id, "name": "write",
                                    "arguments": {"path": "side-effect.txt", "content": "x"}}]},
                    lambda body: {"text": next(
                        message["content"] for message in body["messages"] if message.get("tool_call_id") == call_id
                    )},
                ])
                start = adapter._start_tool

                def stop_after_start(*args, **kwargs):
                    start(*args, **kwargs)
                    raise RunShutdown()

                with patch.object(adapter, "_start_tool", side_effect=stop_after_start), patch(dispatch) as execute:
                    submission_id = adapter.submit(SubmitRequest("saved-start", "write")).submissionId
                    wait_for(lambda: not adapter._runs[submission_id].thread.is_alive())
                    execute.assert_not_called()
                adapter.close()
                key = str(submission_id)
                if orphan:
                    store.delete("langgraph_checkpoints", key)
                with patch(dispatch) as execute:
                    reopened = self.make_adapter(store=store)
                    self.addCleanup(reopened.close)
                    terminal = wait_terminal(reopened, submission_id)
                    execute.assert_not_called()
                self.assertFalse(terminal.pendingInputs)
                if orphan:
                    self.assertEqual((terminal.status, terminal.reason), ("unanswered", "error"))
                    self.assertEqual(len(self.mock.calls), calls_before + 1)
                    self.assertIsNone(store.get("tool_executions", key)[call_id]["result"])
                else:
                    self.assertEqual(terminal.status, "done")
                    self.assertTrue(terminal.answer.startswith("interrupted:"))
                    result = store.get("tool_executions", key)[call_id]["result"]
                    self.assertEqual((result["callId"], result["status"]), (call_id, "error"))

    def test_missing_provider_call_id_fails_before_dispatch(self) -> None:
        store = FileStateStore(self.state_dir)
        adapter = self.make_adapter(pending=True, approvals="write", store=store)
        self.addCleanup(adapter.close)
        self.mock.set_script([{"toolCalls": [
            {"id": "valid", "name": "read", "arguments": {"path": "example.txt"}},
            {"id": None, "name": "write", "arguments": {"path": "example.txt", "content": "x"}},
        ]}])
        with (
            patch("vela_langgraph_adapter.graph.execute_local_tool_result") as execute,
            self.assertLogs("vela_langgraph_adapter", level="ERROR") as logs,
        ):
            admission = adapter.submit(SubmitRequest("missing-call-id", "run"))
            terminal = wait_terminal(adapter, admission.submissionId)
        self.assertEqual(terminal.reason, "error")
        self.assertFalse(terminal.pendingInputs)
        self.assertIn("Tool call is missing a provider call ID", "\n".join(logs.output))
        execute.assert_not_called()
        self.assertEqual(store.list("tool_executions"), {})
        self.assertEqual(adapter.tool_calls(admission.submissionId, 50).tools, [])

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "requires SIGKILL")
    def test_recovery_after_approved_interrupt_hard_kills(self) -> None:
        call_id = "call_reused"
        call_identity = f"{call_id}#2"
        arguments = {"command": "printf approved"}
        expected = expected_tool_context("tenant", _IDENTITY_AGENT, "group", "crash", call_identity)
        dispatch = "vela_langgraph_adapter.graph.execute_local_tool_result"
        for crash_retry in (False, True):
            with self.subTest(crash_retry=crash_retry):
                config = replace(self.make_config(pending=True, approvals="bash"),
                                 state_dir=self.state_dir / f"h3-{crash_retry}")
                store = FileStateStore(config.state_dir)
                invocation_log = self.root / f"invocations-{crash_retry}.jsonl"
                self.script_crash_tool(call_id, "bash", {"command": "printf original"}, earlier_turns=[
                    {"toolCalls": [{"id": call_id, "name": "read", "arguments": {"path": "missing.txt"}}]},
                ])
                initial = InputRequest("initial", "approve", {"arguments": arguments}, f"pi_{call_id}")
                self.crash_tool(config, "bash", invocation_log, approval=initial)
                key = next(iter(store.list("submissions")))
                submission_id = int(key)
                execution = store.get("tool_executions", key)[call_identity]
                self.assertEqual(execution["recoveryAttempts"], 0)
                self.assertIsNone(execution["result"])
                self.assertEqual(execution["idempotencyKey"], expected.idempotency_key)
                counted = [call_identity, expected.idempotency_key, arguments]

                parked = LangGraphAdapter(config=config)
                self.addCleanup(parked.close)
                parked.open()
                pending = wait_pending(parked, submission_id).pendingInputs
                self.assertEqual(len(pending), 1)
                recovery_id = f"tr_{call_identity}"
                self.assertEqual(
                    (pending[0]["id"], pending[0]["callId"], pending[0]["kind"], pending[0]["arguments"]),
                    (recovery_id, call_id, "tool_recovery", arguments),
                )
                parked.prepare_sleep()
                parked.wake()
                self.assertEqual(parked.status(submission_id).pendingInputs, pending)
                self.assertEqual(parked.input(submission_id, initial).inputId, f"in_pi_{call_id}")
                with self.assertRaises(HttpError) as invalid:
                    parked.input(submission_id, InputRequest("edit", "approve", {"arguments": {}}, recovery_id))
                self.assertEqual(invalid.exception.status, 400)
                self.assertEqual([json.loads(line) for line in invocation_log.read_text().splitlines()], [counted])
                parked.close()

                recovery = InputRequest("recovery", "approve", {}, recovery_id)
                if crash_retry:
                    self.crash_tool(config, "bash", invocation_log, submission_id, recovery)
                    started = store.get("tool_executions", key)[call_identity]
                    self.assertEqual(started["recoveryAttempts"], 1)
                    self.assertIsNone(started["result"])

                def observe(tool_name, args, *rest, **kwargs):
                    _append_tool_invocation(invocation_log, args)
                    return execute_local_tool_result(tool_name, args, *rest, **kwargs)

                reopened = LangGraphAdapter(config=config)
                self.addCleanup(reopened.close)
                with patch(dispatch, side_effect=observe) as execute:
                    reopened.open()
                    if not crash_retry:
                        self.assertEqual(reopened.status(submission_id).pendingInputs, pending)
                        reopened.input(submission_id, recovery)
                    terminal = wait_terminal(reopened, submission_id)
                    self.assertEqual(execute.call_count, 0 if crash_retry else 1)
                self.assertEqual(terminal.status, "done")
                if crash_retry:
                    self.assertTrue(terminal.answer.startswith("interrupted:"))
                else:
                    self.assertEqual(terminal.answer, "approved")
                self.assertFalse(terminal.pendingInputs)
                self.assertEqual(reopened.input(submission_id, recovery).inputId, f"in_{recovery_id}")
                decisions = store.load_checkpoint(submission_id)["pending"]
                self.assertEqual([entry["id"] for entry in decisions], [initial.target, recovery_id])
                self.assertEqual([entry["decision"]["kind"] for entry in decisions], ["approve", "approve"])
                self.assertEqual([json.loads(line) for line in invocation_log.read_text().splitlines()], [counted] * 2)
                reopened.close()

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "requires SIGKILL")
    def test_automatic_reruns_stop_after_five_interrupted_bodies(self) -> None:
        config = self.make_config()
        store = FileStateStore(config.state_dir)
        log = self.root / "automatic.jsonl"
        call_id = "call_read"
        arguments = {"path": "fixture.txt"}
        expected = expected_tool_context("tenant", _IDENTITY_AGENT, "group", "crash", call_id)
        self.script_crash_tool(call_id, "read", arguments)
        submission_id = None
        for automatic_reruns in range(5):
            self.crash_tool(config, "read", log, submission_id)
            key = next(iter(store.list("submissions")))
            submission_id = int(key)
            execution = store.get("tool_executions", key)[call_id]
            self.assertEqual(execution["automaticReruns"], automatic_reruns)
            self.assertEqual(execution["recoveryAttempts"], 0)
            self.assertIsNone(execution["result"])
        with patch("vela_langgraph_adapter.graph.execute_local_tool_result") as execute:
            reopened = self.make_adapter()
            self.addCleanup(reopened.close)
            terminal = wait_terminal(reopened, submission_id)
            execute.assert_not_called()
        self.assertEqual(terminal.status, "done")
        self.assertTrue(terminal.answer.startswith("interrupted:"))
        self.assertFalse(terminal.pendingInputs)
        self.assertEqual([json.loads(line) for line in log.read_text().splitlines()],
                         [[call_id, expected.idempotency_key, arguments]] * 5)

    def test_orphan_does_not_discard_another_calls_approval_decision(self) -> None:
        config = self.make_config(pending=True, approvals="bash")
        store = FileStateStore(config.state_dir)
        adapter = self.make_adapter(pending=True, approvals="bash", store=store)
        self.addCleanup(adapter.close)
        self.script_crash_tool("call_valid", "bash", {"command": "printf result"})
        submission_id = adapter.submit(SubmitRequest("mixed", "run")).submissionId
        pending = wait_pending(adapter, submission_id).pendingInputs
        adapter.prepare_sleep()
        adapter.close()
        orphan = {
            "requestId": "mixed", "callId": "call_orphan", "callIdentity": "call_orphan",
            "fingerprint": "orphan", "name": "write", "idempotencyKey": None, "arguments": {},
            "recoveryPolicy": "requiresManualResolution", "recoveryAttempts": 0, "automaticReruns": 0,
            "status": "started", "startedAt": 1, "result": None,
        }
        store.put("tool_executions", str(submission_id), {"call_orphan": orphan})
        with patch("vela_langgraph_adapter.graph.execute_local_tool_result") as execute:
            reopened = LangGraphAdapter(config=config)
            self.addCleanup(reopened.close)
            reopened.open()
            self.assertEqual(reopened.status(submission_id).pendingInputs, pending)
            reopened.input(submission_id, InputRequest("reject", "reject", {"reason": "valid rejection"},
                                                       pending[0]["id"]))
            terminal = wait_terminal(reopened, submission_id)
            execute.assert_not_called()
        self.assertEqual((terminal.status, terminal.answer), ("done", "valid rejection"))
        self.assertFalse(terminal.pendingInputs)
        self.assertEqual(store.get("tool_executions", str(submission_id)), {"call_orphan": orphan})

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "requires SIGKILL")
    def test_oversized_saved_arguments_settle_without_a_recovery_pending(self) -> None:
        config = self.make_config(pending=True)
        store = FileStateStore(config.state_dir)
        log = self.root / "oversized.jsonl"
        call_id = "call_oversized"
        arguments = {"path": "fixture.txt", "content": "字" * 3000}
        self.script_crash_tool(call_id, "write", arguments)
        self.crash_tool(config, "write", log)
        key = next(iter(store.list("submissions")))
        submission_id = int(key)
        with patch("vela_langgraph_adapter.graph.execute_local_tool_result") as execute:
            reopened = self.make_adapter(pending=True)
            self.addCleanup(reopened.close)
            terminal = wait_terminal(reopened, submission_id)
            execute.assert_not_called()
        self.assertEqual(terminal.status, "done")
        self.assertTrue(terminal.answer.startswith("arguments_too_large:"))
        self.assertFalse(store.load_checkpoint(submission_id)["pending"])
        self.assertEqual(len(log.read_text().splitlines()), 1)

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "requires SIGKILL")
    def test_retryable_uses_saved_key_or_restores_a_manual_decision(self) -> None:
        call_id = "call_retryable"
        arguments = {"path": "fixture.txt"}
        for decision, has_key, current_policy in (
            (None, True, "retryable"),
            ("reject", False, "retryable"),
            ("error", False, "retryable"),
            ("reject", True, "idempotent"),
        ):
            with self.subTest(decision=decision, has_key=has_key, current_policy=current_policy):
                case = f"{decision}-{has_key}"
                config = replace(self.make_config(pending=True), state_dir=self.state_dir / case)
                store = FileStateStore(config.state_dir)
                log = self.root / f"retryable-{case}.jsonl"
                self.script_crash_tool(call_id, "read", arguments)
                self.crash_tool(config, "read", log, with_identity=has_key, retryable=True)
                key = next(iter(store.list("submissions")))
                submission_id = int(key)
                self.workspace.joinpath("fixture.txt").write_text("read-result", encoding="utf-8")
                with patch("vela_langgraph_adapter.graph.tool_recovery_policy", return_value=current_policy):
                    reopened = LangGraphAdapter(config=config)
                    self.addCleanup(reopened.close)

                    def observe(name, args, *rest, **kwargs):
                        _append_tool_invocation(log, args)
                        return execute_local_tool_result(name, args, *rest, **kwargs)

                    with patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=observe) as execute:
                        reopened.open()
                        if decision is not None:
                            pending = wait_pending(reopened, submission_id).pendingInputs[0]
                            self.assertEqual(pending["kind"], "tool_recovery")
                            payload = {"reason": "skip"} if decision == "reject" else {
                                "code": "expired", "message": "wait expired",
                            }
                            reopened.prepare_sleep()
                            reopened.wake()
                            with patch.object(reopened, "_schedule_resume_locked"):
                                reopened.input(submission_id, InputRequest("decision", decision, payload, pending["id"]))
                            reopened.close()
                            reopened = LangGraphAdapter(config=config)
                            self.addCleanup(reopened.close)
                            reopened.open()
                        terminal = wait_terminal(reopened, submission_id)
                        self.assertEqual(execute.call_count, int(decision is None))
                self.assertEqual(terminal.status, "done")
                self.assertFalse(terminal.pendingInputs)
                execution = store.get("tool_executions", key)[call_id]
                self.assertEqual(execution["automaticReruns"], int(decision is None))
                expected = expected_tool_context("tenant", _IDENTITY_AGENT, "group", "crash", call_id)
                invocation = [call_id, expected.idempotency_key, arguments] if has_key else [None, None, arguments]
                invocations = [json.loads(line) for line in log.read_text().splitlines()]
                if decision is None:
                    self.assertIn("read-result", terminal.answer)
                    self.assertEqual(invocations, [invocation] * 2)
                else:
                    self.assertEqual(terminal.answer, "skip" if decision == "reject" else "expired: wait expired")
                    self.assertEqual(invocations, [invocation])
                reopened.close()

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

    def test_submission_identity_http_admission_and_deduplication(self) -> None:
        store = FileStateStore(self.state_dir)
        tenant_id = " tenant-请求 "
        adapter = self.make_adapter(
            pending=True,
            store=store,
            identity_env={"VELA_TENANT_ID": tenant_id, "VELA_AGENT_ID": _IDENTITY_AGENT.lower()},
        )
        server = RuntimeServer(adapter, token="test-token-1234567890", port=0)
        server.start()
        self.addCleanup(server.stop)
        connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
        self.addCleanup(connection.close)

        def request(method, path, body=None):
            connection.request(
                method, path, None if body is None else json.dumps(body),
                headers={
                    "Authorization": "Bearer test-token-1234567890",
                    "Content-Type": "application/json",
                },
            )
            response = connection.getresponse()
            return response.status, json.loads(response.read())

        body = {"requestId": "identity", "prompt": "run tools", "aggregateId": "group"}
        identity = {"tenantId": tenant_id, "agentId": _IDENTITY_AGENT}
        other_identity = {**identity, "agentId": _OTHER_IDENTITY_AGENT}
        for fields, message in (
            ({"tenantId": tenant_id}, "tenantId and agentId must be provided together"),
            ({"agentId": _IDENTITY_AGENT}, "tenantId and agentId must be provided together"),
            ({"tenantId": None}, "tenantId and agentId must be provided together"),
            ({**identity, "tenantId": 5}, "tenantId must be a non-blank string of at most 128 UTF-8 bytes"),
            ({**identity, "tenantId": "\u2000"}, "tenantId must be a non-blank string of at most 128 UTF-8 bytes"),
            ({**identity, "tenantId": "😀" * 33}, "tenantId must be a non-blank string of at most 128 UTF-8 bytes"),
            ({**identity, "agentId": None}, "agentId must be a UUID string"),
            ({**identity, "agentId": "bad"}, "agentId must be a UUID string"),
        ):
            with self.subTest(fields=fields):
                self.assertEqual(request("POST", "/submissions", {**body, **fields}), (400, {"error": message}))
        self.assertEqual(store.list("requests"), {})
        self.assertEqual(store.list("submissions"), {})

        call = {"id": "call_identity", "name": "bash", "arguments": {"command": "echo identity"}}
        self.mock.set_script([{"toolCalls": [call]}, {"text": "done"}] * 3)
        invocations = []

        def capture_context(*args, **kwargs):
            invocations.append(current_tool_context())
            return execute_local_tool_result(*args, **kwargs)

        with patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=capture_context):
            with self.assertNoLogs("vela_langgraph_adapter", level="WARNING"):
                status, admission = request("POST", "/submissions", {**body, **identity})
                self.assertEqual(status, 202, admission)
                submission_id = admission["submissionId"]
                for fields in (other_identity, {"tenantId": [], "agentId": False}, {"agentId": None}):
                    status, duplicate = request("POST", "/submissions", {**body, **fields})
                    self.assertEqual((status, duplicate["submissionId"]), (202, submission_id))
                    self.assertFalse(duplicate["created"])
                self.assertEqual(wait_terminal(adapter, submission_id).status, "done")
            with self.assertLogs("vela_langgraph_adapter", level="WARNING") as logs:
                for request_id in ("identity-2", "identity-3"):
                    status, admitted = request(
                        "POST", "/submissions", {**body, **other_identity, "requestId": request_id}
                    )
                    self.assertEqual(status, 202, admitted)
                    self.assertTrue(admitted["created"])
                    self.assertEqual(wait_terminal(adapter, admitted["submissionId"]).status, "done")
        self.assertEqual(len(logs.output), 1)
        self.assertIn("submission_identity_mismatch", logs.output[0])
        saved = store.get("requests", "identity")
        self.assertEqual(json.loads(saved["tenantIdJson"]), tenant_id)
        self.assertEqual(saved["agentId"], _IDENTITY_AGENT)
        self.assertEqual(invocations, [
            expected_tool_context(tenant_id, agent_id, "group", request_id, "call_identity")
            for request_id, agent_id in (
                ("identity", _IDENTITY_AGENT),
                ("identity-2", _OTHER_IDENTITY_AGENT),
                ("identity-3", _OTHER_IDENTITY_AGENT),
            )
        ])

        path = f"/submissions/{submission_id}"
        for kind, payload in (("message", {"text": "hello"}), ("approve", {})):
            for key in identity:
                with self.subTest(kind=kind, key=key):
                    self.assertEqual(request("POST", path + "/input", {
                        "idempotencyKey": "overwrite", "kind": kind,
                        "target": "p", "payload": payload, key: other_identity[key],
                    }), (400, {"error": f"Unknown input request field: {key}"}))
        self.assertEqual(store.get("requests", "identity"), saved)
        status, view = request("GET", path)
        self.assertEqual(status, 200)
        self.assertTrue(identity.keys().isdisjoint(view))
        _, capabilities = request("GET", "/capabilities")
        self.assertIs(capabilities["features"]["submissionIdentity"], True)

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
        identity_env = {"VELA_TENANT_ID": "tenant-1", "VELA_AGENT_ID": "agent-1"}
        adapter = self.make_adapter(pending=True, approvals="bash", identity_env=identity_env)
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
        admission = adapter.submit(
            SubmitRequest(requestId="restart-1", prompt="sleep pending", aggregateId="team-restart")
        )
        pending_record = wait_pending(adapter, admission.submissionId)
        before = pending_record.pendingInputs
        adapter.prepare_sleep()
        adapter.close()

        reopened = self.make_adapter(
            pending=True, approvals="bash", store=FileStateStore(self.state_dir), identity_env=identity_env
        )
        invocations = []

        def capture_context(*args, **kwargs):
            invocations.append(current_tool_context())
            return execute_local_tool_result(*args, **kwargs)

        try:
            reopened.wake()
            restored = wait_pending(reopened, admission.submissionId)
            self.assertEqual(restored.state, "interrupted")
            self.assertEqual(restored.pendingInputs, before)
            with patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=capture_context):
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
            self.assertEqual(tools[0]["callId"], before[0]["callId"])
            self.assertEqual(invocations, [
                ToolContext("call_restart", "70de030b27718e05e7da25ac1351b5a3c07be9bd9b8bd98d0fe6bed235169f38"),
            ])
            self.assertEqual(tools[0]["status"], "done")
            self.assertIn("restart-ok", tools[0]["output"][0]["text"])
            reopened.prepare_sleep()
            reopened.wake()
        finally:
            reopened.close()

    def test_budget_resume_clear_reloads_checkpoint_under_lock(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        try:
            submission_id = 777
            checkpoint = adapter._new_checkpoint(submission_id, "budget resume")
            checkpoint["budgetResume"] = True
            with adapter._lock:
                adapter._save_checkpoint_locked(submission_id, checkpoint)
            original_load = adapter._load_checkpoint_locked
            loads = 0

            def load(sid):
                nonlocal loads
                value = original_load(sid)
                loads += 1
                if loads == 1 and isinstance(value, dict):
                    concurrent = dict(value)
                    concurrent["concurrentMarker"] = True
                    adapter._store.save_checkpoint(sid, concurrent)
                    return value
                return value

            class Graph:
                def get_state(self, config):
                    return SimpleNamespace(next=(), values={}, interrupts=())

                def invoke(self, *args, **kwargs):
                    return {"answer": "done", "messages": [], "usage": []}

            with patch.object(adapter, "_load_checkpoint_locked", side_effect=load):
                adapter._resume_graph(
                    Graph(), {"configurable": {"thread_id": str(submission_id)}},
                    submission_id, None, None,
                )
            stored = adapter._load_checkpoint_locked(submission_id)
            self.assertIs(stored.get("budgetResume"), False)
            self.assertTrue(stored.get("concurrentMarker"))
        finally:
            adapter.close()

    def test_submission_identity_tool_key_on_park_resume_and_file_store_replay(self) -> None:
        tenant_id = " tenant-\ud800 "
        for mode in ("wake", "restart", "replay", "legacy-without-env"):
            with self.subTest(mode=mode):
                legacy = mode == "legacy-without-env"
                store = FileStateStore(self.root / mode)
                adapter = self.make_adapter(pending=True, approvals="bash", store=store)
                self.mock.set_script([
                    {"toolCalls": [{"id": "call_replay", "name": "bash", "arguments": {"command": "echo ok"}}]},
                    {"text": "later request"},
                    {"text": "done"},
                ])
                fields = {} if legacy else {"tenantId": tenant_id, "agentId": _IDENTITY_AGENT}
                invocations = []

                def capture_context(*args, **kwargs):
                    invocations.append(current_tool_context())
                    return execute_local_tool_result(*args, **kwargs)

                try:
                    admission = adapter.submit(SubmitRequest("replay", "park", "group", **fields))
                    submission_id = admission.submissionId
                    pending = wait_pending(adapter, submission_id).pendingInputs[0]
                    later = adapter.submit(SubmitRequest(
                        "later", "later", tenantId="other-tenant", agentId=_OTHER_IDENTITY_AGENT,
                    ))
                    self.assertEqual(wait_terminal(adapter, later.submissionId).status, "done")
                    adapter.prepare_sleep()
                    decision = InputRequest("decision", "approve", {}, pending["id"])
                    if mode == "replay":
                        adapter.wake()
                        # Leave the decision durably queued before the resume worker starts.
                        with patch.object(adapter, "_schedule_resume_locked"):
                            adapter.input(submission_id, decision)
                    with patch("vela_langgraph_adapter.graph.execute_local_tool_result", side_effect=capture_context):
                        if mode != "wake":
                            adapter.close()
                            identity_env = (
                                {"VELA_TENANT_ID": "incomplete"}
                                if legacy else {"VELA_TENANT_ID": "different", "VELA_AGENT_ID": _OTHER_IDENTITY_AGENT}
                            )
                            adapter = self.make_adapter(
                                pending=True, approvals="bash", store=FileStateStore(store.root),
                                identity_env=identity_env,
                            )
                        if mode != "replay":
                            self.assertEqual(wait_pending(adapter, submission_id).pendingInputs[0], pending)
                            adapter.wake()
                            adapter.input(submission_id, decision)
                        self.assertEqual(wait_terminal(adapter, submission_id).answer, "done")
                    expected = expected_tool_context(tenant_id, _IDENTITY_AGENT, "group", "replay", "call_replay")
                    self.assertEqual(invocations, [None if legacy else expected])
                finally:
                    adapter.close()

    def test_tool_context_uses_the_same_key_encoding_as_node(self) -> None:
        fixture = Path(__file__).resolve().parents[3] / "runtime/test/fixtures/tool-idempotency-keys.json"
        fields = ("tenant_id", "agent_id", "aggregate_id", "request_id", "call_id")
        for name, values, expected in json.loads(fixture.read_text(encoding="utf-8")):
            with self.subTest(name=name), tool_context(**dict(zip(fields, values))):
                invocation = current_tool_context()
                self.assertEqual(invocation, ToolContext(values[-1], expected) if expected else None)
        scope = dict(zip(fields, ("tenant-1", "agent-1", "agg-7", "request", "call")))
        with tool_context(**scope):
            invocation = current_tool_context()
            self.assertIsNotNone(invocation)
            with tool_context(**{**scope, "agent_id": None}):
                self.assertIsNone(current_tool_context())
            self.assertEqual(current_tool_context(), invocation)
        self.assertIsNone(current_tool_context())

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

    def test_large_tool_output_bounded_in_history_and_model_context(self) -> None:
        adapter = self.make_adapter()
        try:
            captured: dict = {}

            def second_turn(body):
                captured["messages"] = body.get("messages", [])
                return {"text": "bounded-done"}

            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "call_big",
                                "name": "bash",
                                "arguments": {"command": "python3 -c 'print(\"x\"*50000)'"},
                            }
                        ]
                    },
                    second_turn,
                ]
            )
            admission = adapter.submit(SubmitRequest(requestId="big-1", prompt="big output"))
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "bounded-done")
            tool = adapter.tool_calls(admission.submissionId, 50).tools[0]
            self.assertTrue(tool["truncated"])
            self.assertGreaterEqual(tool["originalBytes"], 50000)
            output_text = tool["output"][0]["text"]
            self.assertLessEqual(len(output_text.encode("utf-8")), MAX_LOCAL_OUTPUT_BYTES)
            self.assertIn("truncated", output_text)
            serialized_messages = json.dumps(captured["messages"])
            self.assertNotIn("x" * 30000, serialized_messages)
        finally:
            adapter.close()

    def test_cancel_and_close_stop_running_bash_promptly(self) -> None:
        adapter = self.make_adapter()
        try:
            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "call_sleep_cancel",
                                "name": "bash",
                                "arguments": {"command": "sleep 5; printf late > late-cancel.txt"},
                            }
                        ]
                    },
                    {"text": "should-not-arrive"},
                ]
            )
            admission = adapter.submit(SubmitRequest(requestId="cancel-bash", prompt="sleep"))
            run = adapter._runs[admission.submissionId]
            wait_for(lambda: run.tools.get("call_sleep_cancel", {}).get("status") == "running")
            adapter.cancel(admission.submissionId, CancelRequest())
            record = adapter.status(admission.submissionId)
            self.assertEqual(record.status, "unanswered")
            self.assertEqual(record.reason, "aborted")
            wait_for(lambda: run.thread is None or not run.thread.is_alive(), timeout=2.0)
            self.assertFalse((self.workspace / "late-cancel.txt").exists())
            self.assertNotEqual(run.tools["call_sleep_cancel"]["status"], "running")
            history = adapter.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0]["callId"], "call_sleep_cancel")
            self.assertEqual(history[0]["status"], "aborted")
            self.assertTrue(history[0]["isError"])
            self.assertIn("cancel", (history[0].get("error") or "").lower())
            adapter.prepare_sleep()
            adapter.wake()
        finally:
            adapter.close()

        shutdown_adapter = self.make_adapter()
        try:
            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "call_sleep_shutdown",
                                "name": "bash",
                                "arguments": {"command": "sleep 5; printf late > late-shutdown.txt"},
                            }
                        ]
                    }
                ]
            )
            admission = shutdown_adapter.submit(
                SubmitRequest(requestId="shutdown-bash", prompt="sleep")
            )
            run = shutdown_adapter._runs[admission.submissionId]
            wait_for(lambda: run.tools.get("call_sleep_shutdown", {}).get("status") == "running")
            shutdown_adapter.close()
            record = shutdown_adapter.status(admission.submissionId)
            self.assertEqual(record.status, "unanswered")
            self.assertEqual(record.reason, "shutdown")
            wait_for(lambda: run.thread is None or not run.thread.is_alive(), timeout=2.0)
            self.assertFalse((self.workspace / "late-shutdown.txt").exists())
            self.assertNotEqual(run.tools["call_sleep_shutdown"]["status"], "running")
            history = shutdown_adapter.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(len(history), 1)
            self.assertEqual(history[0]["callId"], "call_sleep_shutdown")
            self.assertEqual(history[0]["status"], "aborted")
            self.assertTrue(history[0]["isError"])
            self.assertIn("shutdown", (history[0].get("error") or "").lower())
        finally:
            shutdown_adapter.close()

    def test_publish_artifact_content_restart_and_cleanup(self) -> None:
        source = self.workspace / "report.txt"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(b"immutable report\n")
        adapter = self.make_adapter()
        try:
            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "call_publish",
                                "name": "publish_artifact",
                                "arguments": {
                                    "path": "report.txt",
                                    "mediaType": "text/plain",
                                },
                            }
                        ]
                    },
                    {"text": "published"},
                ]
            )
            admission = adapter.submit(
                SubmitRequest(requestId="publish-1", prompt="publish report")
            )
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "published")
            self.assertEqual(len(done.artifacts), 1)
            ref = done.artifacts[0]
            self.assertEqual(ref["uri"], f"vela-runtime-artifact:{ref['uri'].split(':')[-1]}")
            self.assertEqual(ref["name"], "report.txt")
            self.assertEqual(ref["mediaType"], "text/plain")
            self.assertEqual(ref["size"], len(b"immutable report\n"))
            self.assertEqual(
                ref["digest"],
                "sha256:" + hashlib.sha256(b"immutable report\n").hexdigest(),
            )
            opened = adapter.artifact_content(admission.submissionId, ref["uri"].split(":")[-1])
            self.assertIsNotNone(opened)
            assert opened is not None
            with opened.stream:
                self.assertEqual(opened.stream.read(), b"immutable report\n")
            source.write_bytes(b"changed after publish")
        finally:
            adapter.close()

        reopened = self.make_adapter(store=FileStateStore(self.state_dir))
        server = None
        try:
            restored = reopened.status(admission.submissionId)
            self.assertEqual(restored.artifacts, done.artifacts)
            artifact_id = ref["uri"].split(":")[-1]
            private_file = self.root / ".vela-artifacts" / str(admission.submissionId) / artifact_id
            self.assertTrue(private_file.is_file())
            server = RuntimeServer(
                reopened,
                token="artifact-test-token-123",
                open_on_start=False,
            )
            server.start()
            connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
            path = f"/submissions/{admission.submissionId}/artifacts/{artifact_id}/content"
            connection.request("GET", path, headers={"Authorization": "Bearer artifact-test-token-123"})
            response = connection.getresponse()
            body = response.read()
            self.assertEqual(response.status, 200)
            self.assertEqual(body, b"immutable report\n")
            self.assertEqual(response.getheader("Content-Type"), "text/plain")
            self.assertEqual(response.getheader("Content-Length"), str(ref["size"]))
            self.assertEqual(response.getheader("X-Content-Type-Options"), "nosniff")
            self.assertEqual(response.getheader("Digest"), ref["digest"])
            self.assertEqual(response.getheader("Repr-Digest"), ref["digest"])
            connection.request(
                "GET",
                f"/submissions/999/artifacts/{artifact_id}/content",
                headers={"Authorization": "Bearer artifact-test-token-123"},
            )
            self.assertEqual(connection.getresponse().status, 404)
            connection.close()
            reopened.cleanup_artifacts(admission.submissionId)
            reopened.cleanup_artifacts(admission.submissionId)
            self.assertEqual(reopened.status(admission.submissionId).artifacts, done.artifacts)
            self.assertIsNone(reopened.artifact_content(admission.submissionId, artifact_id))
            self.assertFalse(private_file.exists())
        finally:
            if server is not None:
                server.stop()
            reopened.close()

    def test_artifact_retention_terminal_age_disabled_and_restart(self) -> None:
        source = self.workspace / "retention.txt"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("published", encoding="utf-8")
        for days in ("7", "0"):
            with self.subTest(days=days):
                store = FileStateStore(self.state_dir / days)
                artifact_dir = self.root / f".artifacts-{days}"
                adapter = self.make_adapter(
                    store=store,
                    artifact_env={
                        "VELA_ARTIFACT_DIR": str(artifact_dir),
                        "VELA_ARTIFACT_RETENTION_DAYS": days,
                    },
                )
                cases = ("done", "unanswered", "done", "running", "interrupted")
                # Only the explicit sweep should see these fixtures as expired.
                at = int(time.time() * 1000) + 8 * 86400000
                refs = {}
                records = {}
                try:
                    for index, status in enumerate(cases, 1):
                        result = adapter._artifact_publisher.publish(index, f"call-{index}", {"path": "retention.txt"})
                        self.assertFalse(result.is_error, result.error)
                        refs[index] = adapter._artifact_publisher.refs(index)
                        record = {
                            "submissionId": index, "status": status, "prompt": "test",
                            "updatedAt": at if index == 3 else at - 8 * 86400000,
                        }
                        records[index] = record
                        store.put("submissions", str(index), record)
                        store.save_checkpoint(index, {"history": "keep"})
                        store.put("tools", str(index), [{"callId": f"call-{index}"}])
                    # Keep one expired submission non-empty to prove cleaning preserves unexpected files.
                    (artifact_dir / "1" / "unpublished").write_bytes(b"keep")
                    adapter.cleanup_expired_artifacts(at)
                    adapter.cleanup_expired_artifacts(at)
                    for index, status in enumerate(cases, 1):
                        artifact_id = refs[index][0]["uri"].split(":")[-1]
                        private_file = artifact_dir / str(index) / artifact_id
                        content = adapter.artifact_content(index, artifact_id)
                        try:
                            self.assertEqual(content is None, days == "7" and index <= 2)
                        finally:
                            if content is not None:
                                content.stream.close()
                        current = adapter.status(index)
                        self.assertIsNotNone(current)
                        assert current is not None
                        self.assertEqual(current.status, status)
                        self.assertEqual(current.artifacts, refs[index])
                        self.assertEqual(store.get("submissions", str(index)), records[index])
                        self.assertEqual(store.load_checkpoint(index), {"history": "keep"})
                        self.assertEqual(store.get("tools", str(index)), [{"callId": f"call-{index}"}])
                        self.assertEqual(source.read_text(encoding="utf-8"), "published")
                        if days == "7" and index == 2:
                            self.assertFalse(private_file.parent.exists())
                        elif days == "7" and index == 1:
                            self.assertFalse(private_file.exists())
                            self.assertEqual((private_file.parent / "unpublished").read_bytes(), b"keep")
                    # Restore only terminal fixtures; active graph recovery is covered separately.
                    for index in (4, 5):
                        store.delete("submissions", str(index))
                    adapter.close()
                    adapter.open()
                    for index in (1, 2, 3):
                        artifact_id = refs[index][0]["uri"].split(":")[-1]
                        current = adapter.status(index)
                        self.assertIsNotNone(current)
                        assert current is not None
                        self.assertEqual(current.artifacts, refs[index])
                        content = adapter.artifact_content(index, artifact_id)
                        try:
                            self.assertEqual(content is None, days == "7" and index <= 2)
                        finally:
                            if content is not None:
                                content.stream.close()
                        self.assertEqual(store.get("submissions", str(index)), records[index])
                    self.assertEqual(
                        (artifact_dir / "1" / "unpublished").read_bytes(),
                        b"keep",
                    )
                finally:
                    adapter.close()

    def test_artifact_retention_worker_follows_adapter_lifecycle(self) -> None:
        first_scan = threading.Event()
        release = threading.Event()

        def scan() -> list[int]:
            first_scan.set()
            release.wait(timeout=5)
            return []

        with patch.object(ArtifactPublisher, "candidate_submission_ids", side_effect=scan) as scans:
            adapter = self.make_adapter(artifact_env={"VELA_ARTIFACT_RETENTION_DAYS": "7"})
            try:
                self.assertTrue(first_scan.wait(timeout=5))
                first = adapter._retention_thread
                assert first is not None
                self.assertEqual(adapter.open().state, "ready")
                self.assertIs(adapter._retention_thread, first)
                self.assertEqual(scans.call_count, 1)
                adapter.prepare_sleep()
                self.assertTrue(adapter._retention_stop.is_set())
                self.assertIsNone(adapter._retention_thread)
                release.set()
                first.join(timeout=5)
                self.assertFalse(first.is_alive())

                adapter.wake()
                second = adapter._retention_thread
                assert second is not None
                self.assertIsNot(first, second)
                adapter.close()
                self.assertTrue(adapter._retention_stop.is_set())
                self.assertIsNone(adapter._retention_thread)
                self.assertFalse(second.is_alive())
            finally:
                release.set()
                adapter.close()

    def test_artifact_retention_scan_and_candidate_failures_are_isolated(self) -> None:
        with patch.object(
            ArtifactPublisher,
            "candidate_submission_ids",
            side_effect=OSError("scan failed"),
        ):
            adapter = self.make_adapter(
                artifact_env={"VELA_ARTIFACT_RETENTION_DAYS": "7"}
            )
            try:
                self.assertEqual(adapter.health().state, "ready")
                adapter.cleanup_expired_artifacts()
            finally:
                adapter.close()

        source = self.workspace / "candidate.txt"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("published", encoding="utf-8")
        adapter = self.make_adapter(artifact_env={"VELA_ARTIFACT_RETENTION_DAYS": "7"})
        try:
            at = int(time.time() * 1000) + 8 * 86400000
            refs = {}
            for index in (1, 2):
                result = adapter._artifact_publisher.publish(
                    index, f"call-{index}", {"path": "candidate.txt"}
                )
                self.assertFalse(result.is_error, result.error)
                refs[index] = adapter._artifact_publisher.refs(index)
                adapter._store.put(
                    "submissions",
                    str(index),
                    {
                        "submissionId": index,
                        "status": "done",
                        "updatedAt": at - 8 * 86400000,
                    },
                )
            original_load = adapter._load_submission_locked

            def load(submission_id: int):
                if submission_id == 1:
                    raise OSError("lookup failed")
                return original_load(submission_id)

            with patch.object(adapter, "_load_submission_locked", side_effect=load):
                adapter.cleanup_expired_artifacts(at)
            first = adapter.artifact_content(1, refs[1][0]["uri"].split(":")[-1])
            second = adapter.artifact_content(2, refs[2][0]["uri"].split(":")[-1])
            try:
                self.assertIsNotNone(first)
                self.assertIsNone(second)
            finally:
                if first is not None:
                    first.stream.close()
        finally:
            adapter.close()

    def test_publish_artifact_replay_and_duplicate_names(self) -> None:
        source = self.workspace / "same-name.txt"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("first", encoding="utf-8")
        adapter = self.make_adapter()
        try:
            run = _Run(77, "publish twice")
            arguments = {"path": "same-name.txt"}
            first = adapter._publish_artifact(run, "call_replay", arguments)
            self.assertFalse(first.is_error, first.error)
            # Simulate a crash after the metadata commit but before tool history is retained.
            for _ in range(2):
                adapter._record_tool_result(
                    run,
                    call_id="call_replay",
                    name="publish_artifact",
                    arguments=arguments,
                    status="done",
                    is_error=False,
                    error=None,
                    output_text=first.output,
                    started_at=1,
                    deduplicate=True,
                )
            replay = adapter._publish_artifact(run, "call_replay", arguments)
            self.assertEqual(replay.output, first.output)
            self.assertFalse(replay.is_error)
            records = adapter._artifact_publisher.refs(77)
            self.assertEqual(len(records), 1)
            tools = adapter._store.get("tools", "77")
            self.assertEqual(len(tools), 1)
            source.write_text("second", encoding="utf-8")
            duplicate = adapter._publish_artifact(run, "call_duplicate_name", arguments)
            self.assertFalse(duplicate.is_error, duplicate.error)
            self.assertNotEqual(duplicate.output, first.output)
            self.assertEqual(len(adapter._artifact_publisher.refs(77)), 2)
            refs = adapter._artifact_publisher.refs(77)
            adapter.cleanup_artifacts(77)
            self.assertEqual(adapter._artifact_publisher.refs(77), refs)
        finally:
            adapter.close()

    def test_publish_artifact_explicit_empty_metadata_is_rejected_and_defaults_are_preserved(self) -> None:
        source = self.workspace / "report.txt"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text("report", encoding="utf-8")
        adapter = self.make_adapter()
        try:
            publisher = adapter._artifact_publisher
            assert publisher is not None
            for index, name in enumerate(("", None)):
                result = publisher.publish(
                    89,
                    f"call_invalid_name_{index}",
                    {"path": "report.txt", "name": name},
                )
                self.assertTrue(result.is_error)
                self.assertIn("invalid_name", result.error or "")
            for index, media_type in enumerate(("", None)):
                result = publisher.publish(
                    89,
                    f"call_invalid_media_type_{index}",
                    {"path": "report.txt", "mediaType": media_type},
                )
                self.assertTrue(result.is_error)
                self.assertIn("invalid_media_type", result.error or "")
            self.assertEqual(publisher.refs(89), [])

            published = publisher.publish(89, "call_default_name", {"path": "report.txt"})
            self.assertFalse(published.is_error, published.error)
            refs = publisher.refs(89)
            self.assertEqual(len(refs), 1)
            self.assertEqual(refs[0]["name"], "report.txt")
            adapter.cleanup_artifacts(89)
        finally:
            adapter.close()

    def test_publish_artifact_defensive_validation_and_limits(self) -> None:
        adapter = self.make_adapter(
            artifact_env={
                "VELA_ARTIFACT_MAX_BYTES": "8",
                "VELA_ARTIFACT_MAX_TOTAL_BYTES": "12",
            }
        )
        try:
            publisher = adapter._artifact_publisher
            assert publisher is not None
            outside = self.root / "outside.txt"
            outside.write_text("outside", encoding="utf-8")
            link = self.workspace / "outside-link.txt"
            link.symlink_to(outside)
            (self.workspace / "directory").mkdir()
            os.mkfifo(self.workspace / "pipe")
            (self.workspace / "too-large.txt").write_bytes(b"123456789")
            invalid_calls = [
                ("escape", {"path": "../outside.txt"}),
                ("absolute", {"path": str(outside)}),
                ("symlink", {"path": "outside-link.txt"}),
                ("directory", {"path": "directory"}),
                ("fifo", {"path": "pipe"}),
                ("empty", {"path": ""}),
                ("unknown", {"path": "too-large.txt", "extra": True}),
                ("media", {"path": "too-large.txt", "mediaType": "text/plain; charset=utf-8"}),
                ("name", {"path": "too-large.txt", "name": "nested/name.txt"}),
                ("file-limit", {"path": "too-large.txt"}),
            ]
            for label, arguments in invalid_calls:
                result = publisher.publish(88, f"call_{label}", arguments)
                self.assertTrue(result.is_error, label)
            self.assertEqual(publisher.refs(88), [])

            (self.workspace / "first.bin").write_bytes(b"1234567")
            (self.workspace / "second.bin").write_bytes(b"123456")
            first = publisher.publish(88, "call_first", {"path": "first.bin"})
            self.assertFalse(first.is_error, first.error)
            second = publisher.publish(88, "call_second", {"path": "second.bin"})
            self.assertTrue(second.is_error)
            self.assertIn("artifact_total_too_large", second.error or "")
            self.assertEqual(len(publisher.refs(88)), 1)
        finally:
            adapter.close()

    def test_prepare_sleep_releases_lock_while_waiting(self) -> None:
        adapter = self.make_adapter(pending=True, approvals="bash")
        try:
            with adapter._lock:
                run = _Run(999, "waiting")
                run.executing = True
                adapter._runs[999] = run
                checkpoint = adapter._new_checkpoint(999, "waiting")
                checkpoint["pending"] = [
                    {
                        "id": "pi_wait",
                        "kind": "tool_approval",
                        "callId": "call_wait",
                        "name": "bash",
                        "arguments": {"command": "true"},
                        "summary": None,
                        "createdAt": 1,
                        "expiresAt": None,
                        "decision": None,
                    }
                ]
                adapter._save_checkpoint_locked(999, checkpoint)
                adapter._save_submission_locked(
                    999,
                    {
                        "submissionId": 999,
                        "requestId": "req-wait",
                        "aggregateId": "default",
                        "prompt": "waiting",
                        "status": "placed",
                        "answer": None,
                        "reason": None,
                        "config": None,
                        "usage": None,
                        "createdAt": 1,
                        "updatedAt": 1,
                    },
                )
            errors: list[BaseException] = []

            def sleeper() -> None:
                try:
                    adapter.prepare_sleep()
                except BaseException as error:  # noqa: BLE001
                    errors.append(error)

            thread = threading.Thread(target=sleeper)
            thread.start()
            time.sleep(0.05)
            started = time.monotonic()
            cancelled = adapter.cancel(999, CancelRequest())
            cancel_elapsed = time.monotonic() - started
            self.assertEqual(cancelled.state, "aborted")
            self.assertLess(cancel_elapsed, 0.5)
            thread.join(timeout=1.0)
            self.assertFalse(thread.is_alive(), "prepare_sleep should stop waiting after cancel")
            self.assertEqual(errors, [])
            self.assertEqual(adapter.health().state, "sleeping")
        finally:
            adapter.close()

    def test_early_decision_before_interrupt_is_not_lost(self) -> None:
        class EarlyDecisionAdapter(LangGraphAdapter):
            def _register_pending_calls(self, run, descriptors) -> None:
                super()._register_pending_calls(run, descriptors)
                checkpoint = self._load_checkpoint_locked(run.submission_id)
                pending = checkpoint["pending"][0]
                self.input(
                    run.submission_id,
                    parse_input_request(
                        {
                            "idempotencyKey": "early-key",
                            "kind": "approve",
                            "target": pending["id"],
                            "payload": {},
                        }
                    ),
                )

        config = LangGraphConfig.from_env(
            {
                "VELA_LLM_BASE_URL": self.mock.base_url,
                "VELA_LLM_MODEL": "mock-model",
                "VELA_LLM_API_KEY": "test-key",
                "VELA_WORKSPACE_ROOT": str(self.workspace),
                "VELA_STATE_DIR": str(self.state_dir),
                "VELA_DURABLE_PENDING": "1",
                "VELA_APPROVAL_TOOLS": "bash",
            }
        )
        adapter = EarlyDecisionAdapter(config=config)
        adapter.open()
        try:
            self.mock.set_script(
                [
                    {
                        "toolCalls": [
                            {
                                "id": "call_early",
                                "name": "bash",
                                "arguments": {"command": "printf early-output"},
                            }
                        ]
                    },
                    lambda body: {
                        "text": "early-done"
                        if "early-output" in json.dumps(body.get("messages", []))
                        else "early-missing"
                    },
                ]
            )
            admission = adapter.submit(SubmitRequest(requestId="early-1", prompt="early"))
            done = wait_terminal(adapter, admission.submissionId)
            self.assertEqual(done.status, "done")
            self.assertEqual(done.answer, "early-done")
            tools = adapter.tool_calls(admission.submissionId, 50).tools
            self.assertEqual(tools[0]["status"], "done")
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
            # Targeted messages reach the adapter just like the TS envelope: a known
            # non-clarification pending is a kind mismatch (400), an unknown target is 404.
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
                    "idempotencyKey": "msg-unknown-target",
                    "kind": "message",
                    "target": "pi_unknown",
                    "payload": {"text": "hi"},
                },
            )
            self.assertEqual(status, 404, body)
            # Untargeted message injection without inputInjection is pre-rejected by the envelope.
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
            # Direct adapter calls follow the same target/kind validation and reject the
            # unsupported message kind without bypassing target lookup.
            with self.assertRaises(HttpError) as mismatch:
                adapter.input(
                    submission_id,
                    parse_input_request(
                        {
                            "idempotencyKey": "msg-direct",
                            "kind": "message",
                            "target": pending["id"],
                            "payload": {"text": "hi"},
                        }
                    ),
                )
            self.assertEqual(mismatch.exception.status, 400)
            with self.assertRaises(AdapterNotFoundError):
                adapter.input(
                    submission_id,
                    parse_input_request(
                        {
                            "idempotencyKey": "msg-direct-unknown",
                            "kind": "message",
                            "target": "pi_missing",
                            "payload": {"text": "hi"},
                        }
                    ),
                )
            with self.assertRaises(HttpError) as unsupported:
                adapter.input(
                    submission_id,
                    parse_input_request(
                        {
                            "idempotencyKey": "msg-direct-untargeted",
                            "kind": "message",
                            "payload": {"text": "hi"},
                        }
                    ),
                )
            self.assertEqual(unsupported.exception.status, 400)
            # Approval still completes the interrupted run after the rejected messages.
            adapter.input(
                submission_id,
                parse_input_request(
                    {
                        "idempotencyKey": "msg-approve",
                        "kind": "approve",
                        "target": pending["id"],
                        "payload": {},
                    }
                ),
            )
            done = wait_terminal(adapter, submission_id)
            self.assertEqual(done.status, "done")
        finally:
            server.stop()
            adapter.close()



if HAVE_LANGGRAPH:
    class CountingMemoryStore(MemoryStateStore):
        def __init__(self) -> None:
            super().__init__()
            self.puts: list[tuple[str, str]] = []

        def put(self, namespace: str, key: str, value) -> None:
            self.puts.append((namespace, key))
            super().put(namespace, key, value)


@unittest.skipUnless(HAVE_LANGGRAPH, "langgraph dependencies are not installed")
class LangGraphCheckpointSaverTests(unittest.TestCase):
    @staticmethod
    def _checkpoint(index: int) -> dict:
        return {
            "v": 1,
            "id": f"{index:032d}",
            "ts": "2026-01-01T00:00:00Z",
            "channel_values": {"messages": f"message-{index}"},
            "channel_versions": {"messages": str(index)},
            "versions_seen": {},
            "pending_sends": [],
        }

    def test_per_thread_isolation_and_bounded_growth(self) -> None:
        store = CountingMemoryStore()
        saver = StateStoreCheckpointSaver(store)
        config_a = {"configurable": {"thread_id": "A", "checkpoint_ns": ""}}
        config_b = {"configurable": {"thread_id": "B", "checkpoint_ns": ""}}
        saver.put(config_a, self._checkpoint(1), {}, {"messages": "1"})
        saver.put(config_b, self._checkpoint(1), {}, {"messages": "1"})
        self.assertEqual(set(store.list("langgraph_checkpoints")), {"A", "B"})

        store.puts.clear()
        saver.put(config_a, self._checkpoint(2), {}, {"messages": "2"})
        checkpoint_writes = [
            key for namespace, key in store.puts if namespace == "langgraph_checkpoints"
        ]
        self.assertEqual(checkpoint_writes, ["A"], "one put must only rewrite that thread")

        for index in range(3, MAX_CHECKPOINTS_PER_THREAD + 20):
            result = saver.put(config_a, self._checkpoint(index), {}, {"messages": str(index)})
            saver.put_writes(
                result,
                [("messages", f"write-{index}")],
                task_id=f"task-{index}",
            )
        self.assertLessEqual(
            len(saver.storage["A"][""]), MAX_CHECKPOINTS_PER_THREAD
        )
        self.assertLessEqual(len(saver.blobs), MAX_CHECKPOINTS_PER_THREAD + 8)
        self.assertLessEqual(len(saver.writes), MAX_CHECKPOINTS_PER_THREAD + 8)
        stored_a = store.list("langgraph_checkpoints")["A"]
        self.assertLessEqual(
            len(stored_a["storage"][""]), MAX_CHECKPOINTS_PER_THREAD
        )
        stored_b = store.list("langgraph_checkpoints")["B"]
        self.assertEqual(len(stored_b["storage"][""]), 1)

        reloaded = StateStoreCheckpointSaver(store)
        latest = reloaded.get_tuple(config_a)
        self.assertIsNotNone(latest)
        self.assertEqual(latest.checkpoint["id"], f"{MAX_CHECKPOINTS_PER_THREAD + 19:032d}")
        self.assertIn("messages", latest.checkpoint["channel_values"])
        self.assertIsNotNone(reloaded.get_tuple(config_b))

    def test_delete_thread_removes_store_key_and_residual_entries(self) -> None:
        store = MemoryStateStore()
        saver = StateStoreCheckpointSaver(store)
        config_a = {"configurable": {"thread_id": "A", "checkpoint_ns": ""}}
        config_b = {"configurable": {"thread_id": "B", "checkpoint_ns": ""}}
        result_a = saver.put(config_a, self._checkpoint(1), {}, {"messages": "1"})
        saver.put_writes(result_a, [("messages", "write-a")], task_id="task-a")
        saver.put(config_b, self._checkpoint(1), {}, {"messages": "1"})
        saver.transcripts[("A", "", "t1")] = None
        saver.transcript_entries[("A", "", "t1")] = {}
        saver.transcripts[("B", "", "t2")] = None
        self.assertIn("A", store.list("langgraph_checkpoints"))

        saver.delete_thread("A")

        self.assertEqual(set(store.list("langgraph_checkpoints")), {"B"})
        self.assertFalse(
            [key for key in saver.storage if str(key) == "A"],
            "delete_thread must remove all in-memory storage for the thread",
        )
        self.assertFalse(
            [key for key in saver.writes if str(key[0]) == "A"],
            "delete_thread must remove residual writes",
        )
        self.assertFalse(
            [key for key in saver.blobs if str(key[0]) == "A"],
            "delete_thread must remove residual blobs",
        )
        self.assertFalse(
            [key for key in saver.transcripts if str(key[0]) == "A"],
            "delete_thread must remove residual transcripts",
        )
        self.assertFalse(
            [key for key in saver.transcript_entries if str(key[0]) == "A"],
            "delete_thread must remove residual transcript entries",
        )
        reloaded = StateStoreCheckpointSaver(store)
        self.assertIsNone(reloaded.get_tuple(config_a))
        self.assertIsNotNone(reloaded.get_tuple(config_b))

if __name__ == "__main__":
    unittest.main()
