from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import http.client
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any
from unittest import mock

from vela_runtime_sdk import (
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
    MemoryStateStore,
    ReferenceAdapter,
    RuntimeServer,
)
from vela_runtime_sdk.protocol import build_capabilities

TOKEN = "test-token-1234567890"


@dataclass
class Response:
    status: int
    headers: dict[str, str]
    body: bytes

    @property
    def text(self) -> str:
        return self.body.decode("utf-8")

    def json(self) -> Any:
        return json.loads(self.text)


def wait_for(predicate, timeout: float = 3.0, interval: float = 0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError("condition was not met before timeout")


def parse_sse(raw: str) -> list[dict[str, Any]]:
    events = []
    for block in raw.replace("\r\n", "\n").split("\n\n"):
        if not block.strip():
            continue
        event = "message"
        data_lines = []
        for line in block.split("\n"):
            if line.startswith(":"):
                continue
            if ":" in line:
                field, value = line.split(":", 1)
                if value.startswith(" "):
                    value = value[1:]
            else:
                field, value = line, ""
            if field == "event":
                event = value
            elif field == "data":
                data_lines.append(value)
        if event == "progress":
            events.append(json.loads("\n".join(data_lines)))
    return events


class EnvelopeTestBase(unittest.TestCase):
    adapter_factory = staticmethod(lambda: ReferenceAdapter())

    def setUp(self) -> None:
        self.adapter = self.adapter_factory()
        self.server = RuntimeServer(
            self.adapter,
            token=TOKEN,
            port=0,
            heartbeat_interval=0.03,
        )
        self.server.start()
        self.port = self.server.port
        self.assertIsNotNone(self.port)

    def tearDown(self) -> None:
        self.server.stop()

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        raw: str | bytes | None = None,
        token: str | None = TOKEN,
        headers: dict[str, str] | None = None,
        timeout: float = 5.0,
    ) -> Response:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        payload: bytes | None
        if raw is not None:
            payload = raw.encode("utf-8") if isinstance(raw, str) else raw
        elif body is not None:
            payload = json.dumps(body).encode("utf-8")
        else:
            payload = None
        request_headers: dict[str, str] = {}
        if token is not None:
            request_headers["Authorization"] = f"Bearer {token}"
        if payload is not None:
            request_headers["Content-Type"] = "application/json"
        if headers:
            request_headers.update(headers)
        try:
            connection.request(method, path, body=payload, headers=request_headers)
            response = connection.getresponse()
            data = response.read()
            response_headers = {key.lower(): value for key, value in response.getheaders()}
            return Response(response.status, response_headers, data)
        finally:
            connection.close()

    def submit(self, request_id: str, prompt: str = "p", **extra: Any) -> Response:
        payload = {"requestId": request_id, "prompt": prompt, **extra}
        return self.request("POST", "/submissions", body=payload)

    def wait_terminal(self, submission_id: int, timeout: float = 3.0) -> dict[str, Any]:
        def check():
            response = self.request("GET", f"/submissions/{submission_id}")
            if response.status != 200:
                return None
            record = response.json()
            if record["status"] in ("done", "unanswered"):
                return record
            return None

        return wait_for(check, timeout=timeout)

    def wait_pending(self, submission_id: int, timeout: float = 3.0) -> dict[str, Any]:
        def check():
            response = self.request("GET", f"/submissions/{submission_id}")
            if response.status != 200:
                return None
            record = response.json()
            if record.get("pendingInputs"):
                return record
            return None

        return wait_for(check, timeout=timeout)


class ActorLifecycleTests(EnvelopeTestBase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.metadata = Path(directory.name)
        environment = mock.patch.dict(os.environ, {
            "VELA_ACTOR_METADATA_DIR": directory.name,
            "VELA_HARNESS_PREFIX": "test-prefix",
        }, clear=True)
        self.env = environment.start()
        self.addCleanup(environment.stop)
        self.identity = {"atespace": "test-space", "name": "test-actor", "uid": "test-uid"}
        self.write_metadata()
        self.factory = mock.Mock(side_effect=lambda harness_id: ReferenceAdapter(harness=harness_id))

    def tearDown(self) -> None:
        # launch_actor registers cleanup as soon as the server exists.
        pass

    def write_metadata(self) -> None:
        for field, filename in (("atespace", "atespace"), ("name", "actor-name"), ("uid", "actor-uid")):
            (self.metadata / filename).write_text(f" {self.identity[field]}\n", encoding="utf-8")

    def launch_actor(self) -> None:
        self.server = RuntimeServer(adapter_factory=self.factory, token=TOKEN)
        self.adapter = self.server.adapter
        self.addCleanup(self.server.stop)
        self.server.start()
        self.port = self.server.port

    def test_dormant_health_and_capabilities_do_not_activate(self) -> None:
        self.launch_actor()
        self.factory.assert_called_once_with("test-prefix:test-space/test-actor")
        for path, payload in (
            ("/health", {"state": "dormant"}),
            ("/health?controlPlane=1", {"state": "dormant", "identity": self.identity}),
            ("/health?controlPlane=&controlPlane=1", {"state": "dormant"}),
        ):
            response = self.request("GET", path)
            self.assertEqual((response.status, response.json()), (503, payload))
        for method, path in (
            ("GET", "/health?controlPlane=1"),
            ("GET", "/capabilities"),
            ("POST", "/readyz"),
            ("POST", "/wake"),
            ("POST", "/prepare-sleep"),
            ("POST", "/submissions"),
        ):
            with self.subTest(path=path):
                self.assertEqual(self.request(method, path, token=None).status, 401)
        self.assertEqual(self.request("GET", "/capabilities").status, 200)
        self.assertEqual(self.request("GET", "/submissions/1/tools").status, 503)
        self.assertEqual(self.submit("before-activation").status, 503)
        with mock.patch.object(self.adapter, "prepare_sleep") as prepare_sleep:
            response = self.request("POST", "/prepare-sleep", body={})
            self.assertEqual((response.status, response.json()), (200, {"state": "dormant"}))
            prepare_sleep.assert_not_called()
        self.assertEqual(self.adapter.health().state, "closed")

    def test_first_probe_and_sleep_wake(self) -> None:
        self.launch_actor()
        health = {"state": "ready", "harnessId": "test-prefix:test-space/test-actor"}
        expected = {**health, "identity": self.identity}
        with mock.patch.object(self.adapter, "open", wraps=self.adapter.open) as open_adapter:
            with mock.patch.object(self.adapter, "wake", wraps=self.adapter.wake) as wake_adapter:
                response = self.request("GET", "/readyz", token=None)
                self.assertEqual((response.status, response.json()), (200, expected))
                self.assertEqual(self.request("GET", "/health").json(), health)
                self.assertEqual(self.request("GET", "/health?controlPlane=1").json(), expected)
                for method, path in (("POST", "/wake"), ("GET", "/readyz")):
                    self.assertEqual(self.request("POST", "/prepare-sleep").json()["state"], "sleeping")
                    asleep = self.request("GET", "/health?controlPlane=1")
                    self.assertEqual((asleep.status, asleep.json()), (503, {**expected, "state": "sleeping"}))
                    self.assertEqual(self.request(method, path).json(), expected)
                open_adapter.assert_called_once_with()
                self.assertEqual(wake_adapter.call_count, 2)

    def test_golden_probe_does_not_open_adapter(self) -> None:
        self.identity["atespace"] = "ate-golden"
        self.write_metadata()
        self.launch_actor()
        with mock.patch.object(self.adapter, "open") as open_adapter:
            expected = {"state": "golden", "identity": self.identity}
            response = self.request("GET", "/readyz", token=None)
            self.assertEqual((response.status, response.json()), (200, expected))
            self.assertEqual(self.request("POST", "/wake").json(), expected)
            self.assertEqual(self.request("GET", "/health?controlPlane=1").json(),
                             {"state": "dormant", "identity": self.identity})
            open_adapter.assert_not_called()
            self.assertEqual(self.adapter.health().state, "closed")

    def test_missing_prefix_or_invalid_metadata_prevents_derived_id(self) -> None:
        with mock.patch.dict(os.environ, {"VELA_HARNESS_PREFIX": " "}):
            with self.assertRaisesRegex(ValueError, "VELA_HARNESS_PREFIX"):
                RuntimeServer(adapter_factory=self.factory, token=TOKEN)
        uid = self.metadata / "actor-uid"
        uid.unlink()
        with self.assertRaises(FileNotFoundError):
            RuntimeServer(adapter_factory=self.factory, token=TOKEN)
        for invalid in (" \n", "a/b", "a" * 257):
            with self.subTest(invalid=invalid):
                uid.write_text(invalid, encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "Invalid actor metadata field: uid"):
                    RuntimeServer(adapter_factory=self.factory, token=TOKEN)
        self.factory.assert_not_called()

    def test_metadata_is_reread_and_harness_mismatch_fails_activation(self) -> None:
        self.launch_actor()
        uid = self.metadata / "actor-uid"
        uid.unlink()
        self.assertEqual(self.request("GET", "/health?controlPlane=1").status, 503)
        self.assertNotIn("identity", self.request("GET", "/health?controlPlane=1").json())
        uid.write_bytes(b"\xff")
        self.assertEqual(self.request("GET", "/readyz", token=None).status, 503)
        self.identity["uid"] = "updated-uid"
        self.identity["name"] = "another-actor"
        self.write_metadata()
        self.assertEqual(self.request("GET", "/readyz", token=None).status, 503)
        observed = self.request("GET", "/health?controlPlane=1")
        self.assertEqual(observed.json(), {"state": "dormant", "identity": self.identity})
        self.assertEqual(self.adapter.health().state, "closed")
        self.identity["name"] = "test-actor"
        self.write_metadata()
        self.assertEqual(self.request("GET", "/readyz", token=None).json()["identity"], self.identity)

    def test_explicit_harness_id_is_used_and_must_match_for_activation(self) -> None:
        self.env["VELA_HARNESS_ID"] = "explicit-harness"
        self.launch_actor()
        self.factory.assert_called_once_with("explicit-harness")
        self.assertEqual(self.request("GET", "/health").json(),
                         {"state": "dormant", "harnessId": "explicit-harness"})
        self.assertEqual(self.request("GET", "/readyz", token=None).status, 503)
        self.assertEqual(self.adapter.health().state, "closed")

    def test_concurrent_probes_share_single_activation(self) -> None:
        self.launch_actor()
        opening = threading.Event()
        joining = threading.Event()
        release = threading.Event()
        original_open = self.adapter.open
        activation = Future()
        original_result = activation.result

        def slow_open():
            opening.set()
            if not release.wait(timeout=5):
                raise TimeoutError("test did not release activation")
            return original_open()

        def observe_result():
            if not activation.done():
                joining.set()
            return original_result()

        with (
            mock.patch("vela_runtime_sdk.envelope.Future", return_value=activation),
            mock.patch.object(activation, "result", side_effect=observe_result),
            mock.patch.object(self.adapter, "open", side_effect=slow_open) as open_adapter,
        ):
            with ThreadPoolExecutor(max_workers=2) as pool:
                readiness = pool.submit(self.request, "GET", "/readyz", token=None)
                try:
                    self.assertTrue(opening.wait(timeout=5))
                    wake = pool.submit(self.request, "POST", "/wake")
                    self.assertTrue(joining.wait(timeout=5))
                    observed = self.request("GET", "/health?controlPlane=1")
                    self.assertEqual((observed.status, observed.json()),
                                     (503, {"state": "dormant", "identity": self.identity}))
                finally:
                    release.set()
                first, second = readiness.result(timeout=5), wake.result(timeout=5)
                self.assertEqual((first.status, first.json()), (second.status, second.json()))
                self.assertEqual(first.status, 200)
                open_adapter.assert_called_once_with()

    def test_failed_activation_backs_off_and_can_retry(self) -> None:
        self.launch_actor()
        original_open = self.adapter.open
        with (
            mock.patch("vela_runtime_sdk.envelope.time") as clock,
            mock.patch.object(self.adapter, "open", side_effect=RuntimeError("open failed")) as open_adapter,
        ):
            clock.monotonic.return_value = 1.0
            self.assertEqual(self.request("POST", "/wake").status, 503)
            open_adapter.side_effect = original_open
            self.assertEqual(self.request("GET", "/readyz", token=None).status, 503)
            open_adapter.assert_called_once_with()
            self.assertEqual(self.request("GET", "/health").json(), {"state": "dormant"})
            clock.monotonic.return_value = 1.25
            self.assertEqual(self.request("GET", "/readyz", token=None).status, 200)
            self.assertEqual(open_adapter.call_count, 2)


class AuthAndLifecycleTests(EnvelopeTestBase):
    def test_auth_required_on_every_endpoint(self) -> None:
        endpoints = [
            ("GET", "/health", None),
            ("GET", "/readyz", None),
            ("GET", "/capabilities", None),
            ("POST", "/submissions", {}),
            ("GET", "/submissions/1", None),
            ("GET", "/submissions/1/stream", None),
            ("GET", "/submissions/1/tools", None),
            ("POST", "/submissions/1/cancel", {}),
            ("POST", "/submissions/1/input", {}),
            ("POST", "/prepare-sleep", {}),
            ("POST", "/wake", {}),
        ]
        for method, path, body in endpoints:
            with self.subTest(method=method, path=path):
                for token in (None, "wrong-token-value"):
                    response = self.request(method, path, body=body, token=token)
                    self.assertEqual(response.status, 401, response.text)
                    self.assertRegex(response.headers["content-type"], r"application/json")
                    payload = response.json()
                    self.assertEqual(payload, {"error": "Unauthorized"})

    def test_token_from_env_and_short_token_rejected(self) -> None:
        with mock.patch.dict(os.environ, {"VELA_API_TOKEN": "env-token-1234567890"}):
            server = RuntimeServer(ReferenceAdapter(), port=0)
            self.assertEqual(server.token, "env-token-1234567890")
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                RuntimeServer(ReferenceAdapter(), port=0)
        with self.assertRaises(ValueError):
            RuntimeServer(ReferenceAdapter(), token="short", port=0)

    def test_health_readyz_capabilities_and_sleep_wake(self) -> None:
        health = self.request("GET", "/health")
        self.assertEqual(health.status, 200)
        self.assertEqual(health.json()["state"], "ready")
        self.assertEqual(health.json()["harnessId"], "reference")
        self.assertRegex(health.headers["content-type"], r"application/json")

        ready = self.request("GET", "/readyz")
        self.assertEqual(ready.status, 200)
        self.assertEqual(ready.json()["state"], "ready")

        caps = self.request("GET", "/capabilities")
        self.assertEqual(caps.status, 200)
        data = caps.json()
        self.assertEqual(data["protocolVersion"], "2")
        self.assertEqual(data["harness"], "reference")
        for key in (
            "toolCallArguments",
            "toolCallDetails",
            "toolCallOutput",
            "nestedToolCalls",
            "toolCallHistory",
            "toolCallPagination",
            "toolCallFullOutput",
            "thinking",
            "images",
            "usage",
            "cancel",
            "suspend",
            "durableResume",
        ):
            self.assertIn(key, data["features"])
        self.assertEqual(data["features"]["cancel"], "cooperative")
        self.assertEqual(data["features"]["runUsage"], "final")
        self.assertEqual(data["features"]["configRevision"], "echo")
        for key in ("approvals", "subagentCalls", "eventWaits", "inputInjection", "artifacts"):
            self.assertNotIn(key, data["features"])

        slept = self.request("POST", "/prepare-sleep", body={})
        self.assertEqual(slept.status, 200)
        self.assertEqual(slept.json()["state"], "sleeping")
        self.assertEqual(self.request("GET", "/health").status, 503)
        self.assertEqual(self.request("GET", "/readyz").status, 200)
        self.assertEqual(self.request("POST", "/prepare-sleep", body={}).status, 200)
        woken = self.request("POST", "/wake", body={})
        self.assertEqual(woken.status, 200)
        self.assertEqual(woken.json()["state"], "ready")

    def test_capabilities_are_served_without_opening_adapter(self) -> None:
        adapter = ReferenceAdapter()
        server = RuntimeServer(adapter, token=TOKEN, port=0, open_on_start=False)
        server.start()
        try:
            port = server.port
            self.assertEqual(adapter.health().state, "closed")
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", "/capabilities", headers={"Authorization": f"Bearer {TOKEN}"})
            response = conn.getresponse()
            body = json.loads(response.read())
            conn.close()
            self.assertEqual(response.status, 200)
            self.assertEqual(body["harness"], "reference")
            self.assertEqual(adapter.health().state, "closed")
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", "/health", headers={"Authorization": f"Bearer {TOKEN}"})
            response = conn.getresponse()
            body = json.loads(response.read())
            conn.close()
            self.assertEqual(response.status, 503)
            self.assertEqual(body["state"], "closed")
        finally:
            server.stop()

    def test_unknown_routes_and_methods_return_json_errors(self) -> None:
        for method, path, body in (
            ("GET", "/does-not-exist", None),
            ("POST", "/capabilities", {}),
            ("PUT", "/submissions", {}),
            ("DELETE", "/submissions/1", None),
        ):
            with self.subTest(method=method, path=path):
                response = self.request(method, path, body=body)
                self.assertIn(response.status, (404, 405))
                self.assertRegex(response.headers["content-type"], r"application/json")
                self.assertIsInstance(response.json()["error"], str)


class RequestFramingTests(EnvelopeTestBase):
    def test_chunked_transfer_encoding_is_rejected_and_connection_closed(self) -> None:
        smuggled_body = json.dumps({"requestId": "smuggled", "prompt": "smuggled"})
        second_request = (
            "POST /submissions HTTP/1.1\r\n"
            "Host: 127.0.0.1\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(smuggled_body.encode('utf-8'))}\r\n"
            "\r\n"
            f"{smuggled_body}"
        )
        first_request = (
            "POST /submissions HTTP/1.1\r\n"
            "Host: 127.0.0.1\r\n"
            f"Authorization: Bearer {TOKEN}\r\n"
            "Transfer-Encoding: chunked\r\n"
            "\r\n"
            "5\r\nhello\r\n0\r\n\r\n"
        )
        raw = (first_request + second_request).encode("utf-8")
        with socket.create_connection(("127.0.0.1", self.port), timeout=3.0) as client:
            client.sendall(raw)
            client.settimeout(1.5)
            chunks = []
            while True:
                try:
                    data = client.recv(65536)
                except socket.timeout:
                    break
                if not data:
                    break
                chunks.append(data)
        response_bytes = b"".join(chunks)
        self.assertEqual(response_bytes.count(b"HTTP/1.1 "), 1)
        first_line = response_bytes.split(b"\r\n", 1)[0]
        status = int(first_line.split()[1])
        self.assertIn(status, (400, 411), response_bytes[:200])
        self.assertIn(b"Connection: close", response_bytes)
        self.assertIn(b'"error"', response_bytes)
        # The chunked body and pipelined request were never parsed as submissions.
        for submission_id in (1, 2):
            self.assertEqual(
                self.request("GET", f"/submissions/{submission_id}").status,
                404,
            )

    def test_transfer_encoding_with_content_length_is_also_rejected(self) -> None:
        response = self.request(
            "POST",
            "/submissions",
            body={"requestId": "te-cl", "prompt": "p"},
            headers={"Transfer-Encoding": "identity"},
        )
        self.assertEqual(response.status, 400)
        self.assertEqual(response.headers.get("connection"), "close")
        self.assertIsInstance(response.json()["error"], str)


class SubmissionAndStatusTests(EnvelopeTestBase):
    def test_undeclared_tool_call_policy_rejects_fresh_and_replays_duplicates(self) -> None:
        first = self.submit("original").json()
        for policy in ({"matchAll": True}, {"selectors": []}, None):
            with self.subTest(policy=policy):
                fresh = self.submit("fresh", toolCallPolicy=policy)
                self.assertEqual(fresh.status, 400)
                self.assertEqual(fresh.json(), {"error": "toolCallPolicy is not supported"})
                duplicate = self.submit("original", toolCallPolicy=policy)
                self.assertEqual(duplicate.status, 202)
                self.assertEqual(duplicate.json()["submissionId"], first["submissionId"])
        self.assertEqual(self.submit("fresh").status, 202)

    def test_submit_validation_idempotency_and_oversize(self) -> None:
        invalid_json = self.request("POST", "/submissions", raw="{")
        self.assertEqual(invalid_json.status, 400)
        self.assertEqual(invalid_json.json()["error"], "Invalid JSON")

        for body in (
            {"prompt": "x"},
            {"requestId": "r"},
            {"requestId": "r", "prompt": "   "},
            {"requestId": "r" * 201, "prompt": "x"},
            {"requestId": "r", "prompt": "x", "aggregateId": "UPPER"},
            {"requestId": "r", "prompt": "x", "aggregateId": ""},
            {"requestId": "r", "prompt": "x", "aggregateId": 123},
            {"requestId": "r", "prompt": "x", "config": {"revisionId": "rev"}},
        ):
            with self.subTest(body=body):
                response = self.request("POST", "/submissions", body=body)
                self.assertEqual(response.status, 400, response.text)
                self.assertIsInstance(response.json()["error"], str)

        oversized = self.request(
            "POST",
            "/submissions",
            raw=json.dumps({"requestId": "big", "prompt": "x" * (70 * 1024)}),
        )
        self.assertEqual(oversized.status, 413)
        self.assertIn("64 KiB", oversized.json()["error"])

        config = {"revisionId": "rev_1", "digest": "sha256:abc"}
        first = self.request(
            "POST",
            "/submissions",
            body={
                "requestId": "req-1",
                "prompt": "hello",
                "config": config,
                "futureV2Field": {"optional": True},
                "tenantId": None,  # ReferenceAdapter leaves §7.5 validation opt-in.
            },
        )
        self.assertEqual(first.status, 202)
        first_body = first.json()
        self.assertEqual(first_body["requestId"], "req-1")
        self.assertTrue(first_body["created"])
        self.assertIsInstance(first_body["submissionId"], int)
        self.assertGreater(first_body["submissionId"], 0)

        duplicate = self.request(
            "POST",
            "/submissions",
            body={"requestId": "req-1", "prompt": "hello"},
        )
        self.assertEqual(duplicate.status, 202)
        self.assertFalse(duplicate.json()["created"])
        self.assertEqual(duplicate.json()["submissionId"], first_body["submissionId"])

        for duplicate_body in (
            {"requestId": "req-1", "prompt": "different"},
            {"requestId": "req-1", "prompt": "hello", "aggregateId": "other"},
            {"requestId": "req-1", "prompt": "hello", "config": None},
            {
                "requestId": "req-1",
                "prompt": "different",
                "aggregateId": "other",
                "config": {"revisionId": "rev_other", "digest": "sha256:other"},
            },
        ):
            with self.subTest(duplicate_body=duplicate_body):
                duplicate = self.request("POST", "/submissions", body=duplicate_body)
                self.assertEqual(duplicate.status, 202, duplicate.text)
                self.assertFalse(duplicate.json()["created"])
                self.assertEqual(
                    duplicate.json()["submissionId"],
                    first_body["submissionId"],
                )

        record = self.wait_terminal(first_body["submissionId"])
        self.assertEqual(record["status"], "done")
        self.assertEqual(record["answer"], "ok")
        self.assertEqual(record["config"], config)
        self.assertNotIn("state", record)
        self.assertNotIn("pendingInputs", record)
        self.assertNotIn("artifacts", record)
        self.assertNotIn("tenantId", record)
        self.assertEqual(record["usage"][0]["model"], "reference-model")

    def test_model_is_rejected_without_model_selection_capability(self) -> None:
        # The default in-memory ReferenceAdapter does not declare modelSelection.
        selected = {"provider": "reference", "id": "chosen-model"}
        rejected = self.submit("model-rejected", model=selected)
        self.assertEqual(rejected.status, 400, rejected.text)
        self.assertEqual(rejected.json(), {"error": "model not available"})
        invalid = self.submit("model-invalid", model={"provider": ""})
        self.assertEqual(invalid.status, 400, invalid.text)
        self.assertEqual(invalid.json(), {"error": "invalid model"})

        # Rejected admissions create no submission and reserve no requestId.
        self.assertEqual(self.request("GET", "/submissions/1").status, 404)
        admitted = self.submit("model-rejected")
        self.assertEqual(admitted.status, 202, admitted.text)
        self.assertTrue(admitted.json()["created"])
        record = self.wait_terminal(admitted.json()["submissionId"])
        self.assertNotIn("model", record)
        self.assertEqual(record["usage"][0]["model"], "reference-model")

        # An existing requestId replays before any model validation.
        replay = self.submit("model-rejected", model={"provider": ""})
        self.assertEqual(replay.status, 202, replay.text)
        self.assertFalse(replay.json()["created"])
        self.assertEqual(
            replay.json()["submissionId"], admitted.json()["submissionId"],
        )
        plain_replay = self.submit("model-rejected")
        self.assertEqual((plain_replay.status, plain_replay.json()["created"]), (202, False))

    def test_generic_adapter_without_deferred_model_validation_rejects_model(self) -> None:
        # A generic adapter that does not opt into §7.6 handling is rejected by the envelope.
        self.adapter.defer_model_validation = False
        selected = {"provider": "reference", "id": "chosen-model"}
        rejected = self.submit("generic-model", model=selected)
        self.assertEqual(rejected.status, 400, rejected.text)
        self.assertEqual(rejected.json(), {"error": "model not available"})
        invalid = self.submit("generic-invalid", model={"provider": ""})
        self.assertEqual(invalid.status, 400, invalid.text)
        self.assertEqual(invalid.json(), {"error": "invalid model"})
        self.assertEqual(self.request("GET", "/submissions/1").status, 404)
        admitted = self.submit("generic-plain")
        self.assertEqual((admitted.status, admitted.json()["created"]), (202, True))

    def test_unknown_status_404_and_nonterminal_state(self) -> None:
        unknown = self.request("GET", "/submissions/999999999")
        self.assertEqual(unknown.status, 404)
        self.assertEqual(unknown.json(), {"error": "submission not found"})
        huge_id = self.request("GET", "/submissions/" + "9" * 40)
        self.assertEqual(huge_id.status, 400)
        self.assertEqual(huge_id.json(), {"error": "Invalid submission ID"})

        self.adapter.set_script([{"text": "slow", "delay": 0.2}])
        submitted = self.submit("req-slow", "slow")
        submission_id = submitted.json()["submissionId"]
        immediate = self.request("GET", f"/submissions/{submission_id}")
        self.assertEqual(immediate.status, 200)
        body = immediate.json()
        self.assertIn(body["status"], ("queued", "placed", "done"))
        if body["status"] != "done":
            self.assertEqual(body["state"], "running")
            self.assertNotIn("pendingInputs", body)
        self.wait_terminal(submission_id)

    def test_unknown_internal_error_maps_to_503_without_leaking_message(self) -> None:
        class FailingAdapter(ReferenceAdapter):
            def status(self, submission_id: int):
                raise RuntimeError("secret-token-value")

        adapter = FailingAdapter()
        server = RuntimeServer(adapter, token=TOKEN, port=0)
        server.start()
        try:
            conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
            with self.assertLogs("vela_runtime_sdk.envelope", level="ERROR") as logs:
                conn.request(
                    "GET",
                    "/submissions/1",
                    headers={"Authorization": f"Bearer {TOKEN}"},
                )
                response = conn.getresponse()
                body = json.loads(response.read())
                conn.close()
            self.assertEqual(response.status, 503)
            self.assertEqual(
                body,
                {"error": "Runtime unavailable; retry safely with the same requestId"},
            )
            self.assertNotIn("secret-token-value", json.dumps(body))
            self.assertNotIn("secret-token-value", "\n".join(logs.output))
        finally:
            server.stop()


class SseAndToolsTests(EnvelopeTestBase):
    def test_sse_progress_keepalive_terminal_close_and_replay(self) -> None:
        self.adapter.set_script([{"text": "sse-answer", "delay": 0.15}])
        submitted = self.submit("req-sse", "sse")
        submission_id = submitted.json()["submissionId"]

        stream = self.request("GET", f"/submissions/{submission_id}/stream")
        self.assertEqual(stream.status, 200, stream.text[:500])
        self.assertRegex(stream.headers["content-type"], r"text/event-stream")
        self.assertIn(": keepalive", stream.text)
        events = parse_sse(stream.text)
        self.assertGreaterEqual(len(events), 1)
        last_seq = -1
        for snapshot in events:
            self.assertEqual(snapshot["submissionId"], submission_id)
            self.assertIsInstance(snapshot["seq"], int)
            self.assertGreater(snapshot["seq"], last_seq)
            last_seq = snapshot["seq"]
            self.assertIn(snapshot["state"], ("running", "waiting", "interrupted"))
            self.assertIsInstance(snapshot["thinking"], str)
            self.assertIsInstance(snapshot["text"], str)
            self.assertIsInstance(snapshot["tools"], list)
            self.assertIsInstance(snapshot["updatedAt"], str)
        self.assertTrue(any("sse-answer" in snapshot["text"] for snapshot in events))

        record = self.wait_terminal(submission_id)
        self.assertEqual(record["answer"], "sse-answer")

        replay = self.request("GET", f"/submissions/{submission_id}/stream")
        self.assertEqual(replay.status, 200)
        replay_events = parse_sse(replay.text)
        self.assertGreaterEqual(len(replay_events), 1)
        self.assertEqual(replay_events[-1]["text"], "sse-answer")

        unknown = self.request("GET", "/submissions/999999999/stream")
        self.assertEqual(unknown.status, 404)
        self.assertRegex(unknown.headers["content-type"], r"application/json")
        self.assertEqual(unknown.json(), {"error": "submission not found"})

    def test_tools_pagination_and_validation(self) -> None:
        self.adapter.set_script(
            [
                {
                    "toolCalls": [
                        {"callId": "c1", "name": "read", "arguments": {"path": "a"}, "output": "A"},
                        {"callId": "c2", "name": "bash", "arguments": {"command": "echo b"}, "output": "B"},
                    ]
                },
                {"text": "done"},
            ]
        )
        submitted = self.submit("req-tools", "tools")
        submission_id = submitted.json()["submissionId"]
        self.wait_terminal(submission_id)

        page = self.request("GET", f"/submissions/{submission_id}/tools?limit=50")
        self.assertEqual(page.status, 200)
        body = page.json()
        self.assertEqual([tool["callId"] for tool in body["tools"]], ["c1", "c2"])
        self.assertIsNone(body["nextCursor"])

        first = self.request("GET", f"/submissions/{submission_id}/tools?limit=1")
        self.assertEqual(first.status, 200)
        self.assertEqual(len(first.json()["tools"]), 1)
        cursor = first.json()["nextCursor"]
        self.assertIsInstance(cursor, str)
        second = self.request(
            "GET",
            f"/submissions/{submission_id}/tools?limit=1&cursor={cursor}",
        )
        self.assertEqual(second.status, 200)
        self.assertEqual([tool["callId"] for tool in second.json()["tools"]], ["c2"])
        self.assertIsNone(second.json()["nextCursor"])

        for query in ("limit=0", "limit=201", "limit=abc", "limit=1.5", "limit="):
            with self.subTest(query=query):
                response = self.request("GET", f"/submissions/{submission_id}/tools?{query}")
                self.assertEqual(response.status, 400, response.text)
                self.assertIsInstance(response.json()["error"], str)
        bad_cursor = self.request(
            "GET",
            f"/submissions/{submission_id}/tools?cursor=not-a-valid-cursor",
        )
        self.assertEqual(bad_cursor.status, 400)

        unknown = self.request("GET", "/submissions/999999999/tools")
        self.assertEqual(unknown.status, 404)

        self.adapter.set_script([{"text": "plain"}])
        empty_id = self.submit("req-empty", "plain").json()["submissionId"]
        self.wait_terminal(empty_id)
        empty = self.request("GET", f"/submissions/{empty_id}/tools")
        self.assertEqual(empty.status, 200)
        self.assertEqual(empty.json(), {"tools": [], "nextCursor": None})


class CancelAndInputTests(EnvelopeTestBase):
    def test_cancel_validation_terminal_and_inflight(self) -> None:
        unknown = self.request("POST", "/submissions/999999999/cancel", body={})
        self.assertEqual(unknown.status, 404)
        self.assertEqual(unknown.json(), {"error": "submission not found"})
        empty_unknown = self.request("POST", "/submissions/999999999/cancel")
        self.assertEqual(empty_unknown.status, 404)
        self.assertEqual(empty_unknown.json(), {"error": "submission not found"})

        for raw in (
            "{",
            "[]",
            json.dumps({"unknown": True}),
            json.dumps({"reason": 7}),
            json.dumps({"reason": "r" * 201}),
        ):
            with self.subTest(raw=raw):
                response = self.request("POST", "/submissions/999999999/cancel", raw=raw)
                self.assertEqual(response.status, 400, response.text)
                self.assertIsInstance(response.json()["error"], str)

        self.adapter.set_script([{"text": "slow", "delay": 5.0}])
        submitted = self.submit("req-cancel", "cancel me")
        submission_id = submitted.json()["submissionId"]
        wait_for(
            lambda: (
                (record := self.request("GET", f"/submissions/{submission_id}").json())
                .get("status") == "placed"
                and record.get("state") == "running"
            )
        )
        busy = self.request("POST", "/prepare-sleep", body={})
        self.assertEqual(busy.status, 409)
        self.assertIsInstance(busy.json()["error"], str)

        cancelled = self.request("POST", f"/submissions/{submission_id}/cancel", body={})
        self.assertEqual(cancelled.status, 202, cancelled.text)
        self.assertEqual(cancelled.json()["submissionId"], submission_id)
        self.assertIn(cancelled.json()["cancel"]["state"], ("aborted", "already_placed"))

        record = self.wait_terminal(submission_id)
        self.assertEqual(record["status"], "unanswered")
        self.assertEqual(record["reason"], "aborted")
        self.assertNotIn("state", record)
        self.assertNotIn("pendingInputs", record)

        repeated = self.request("POST", f"/submissions/{submission_id}/cancel")
        self.assertEqual(repeated.status, 200)
        self.assertEqual(
            repeated.json(),
            {"submissionId": submission_id, "cancel": {"state": "settled"}},
        )
        slept = self.request("POST", "/prepare-sleep", body={})
        self.assertEqual(slept.status, 200)
        self.assertEqual(slept.json()["state"], "sleeping")
        self.assertEqual(self.request("POST", "/wake", body={}).status, 200)

    def test_input_unsupported_returns_501(self) -> None:
        probe = {
            "idempotencyKey": "tck-probe",
            "kind": "custom",
            "target": "pi_probe",
            "payload": None,
        }
        response = self.request("POST", "/submissions/999999999/input", body=probe)
        self.assertEqual(response.status, 501)
        self.assertEqual(response.json(), {"error": "not supported"})
        malformed = self.request("POST", "/submissions/999999999/input", raw="{")
        self.assertEqual(malformed.status, 501)

    def test_message_requires_input_injection_and_creates_no_submission(self) -> None:
        store = MemoryStateStore()
        calls = []

        class NoInjectionAdapter(ReferenceAdapter):
            def capabilities(self):
                return build_capabilities("no-injection", {})

            def supports_input(self) -> bool:
                return True

            def input(self, submission_id, request):
                calls.append((submission_id, request))
                if request.kind == "message":
                    if request.target == "pi_unknown":
                        raise AdapterNotFoundError("pending input not found")
                    if request.target == "pi_known":
                        raise HttpError(400, "input kind does not match pending kind")
                    raise AdapterUnsupportedError("not supported")
                raise AssertionError("unexpected non-message input")

        adapter = NoInjectionAdapter(store=store)
        server = RuntimeServer(adapter, token=TOKEN, port=0, heartbeat_interval=0.03)
        server.start()
        try:
            old_server, old_adapter, old_port = self.server, self.adapter, self.port
            self.server, self.adapter, self.port = server, adapter, server.port
            try:
                submitted = self.submit("req-no-injection", "p")
                submission_id = submitted.json()["submissionId"]
                self.wait_terminal(submission_id)
                submissions_before = set(store.list("submissions"))
                message = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "k-message",
                        "kind": "message",
                        "payload": {"text": "should not inject"},
                    },
                )
                self.assertEqual(message.status, 501, message.text)
                self.assertIsInstance(message.json()["error"], str)
                # Targeted messages reach adapter target/kind validation (matching TS):
                # unknown target -> 404, non-matching pending kind -> 400.
                self.assertEqual(calls, [])
                targeted_unknown = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "k-message-targeted-unknown",
                        "kind": "message",
                        "target": "pi_unknown",
                        "payload": {"text": "unknown target"},
                    },
                )
                self.assertEqual(targeted_unknown.status, 404, targeted_unknown.text)
                self.assertEqual(len(calls), 1)
                self.assertEqual(calls[0][1].target, "pi_unknown")
                targeted_known = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "k-message-targeted-known",
                        "kind": "message",
                        "target": "pi_known",
                        "payload": {"text": "kind mismatch"},
                    },
                )
                self.assertEqual(targeted_known.status, 400, targeted_known.text)
                self.assertEqual(len(calls), 2)
                self.assertEqual(calls[1][1].target, "pi_known")
                self.assertEqual(set(store.list("submissions")), submissions_before)
                # Non-message inputs still reach the adapter.
                custom = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "k-custom",
                        "kind": "custom",
                        "target": "pi_x",
                        "payload": {"ok": True},
                    },
                )
                self.assertEqual(custom.status, 503)
                self.assertEqual(len(calls), 3)
            finally:
                self.server, self.adapter, self.port = old_server, old_adapter, old_port
        finally:
            server.stop()

    def test_pending_input_validation_idempotency_and_terminal_message(self) -> None:
        adapter = ReferenceAdapter(
            enable_pending=True,
            script=[
                {
                    "toolCalls": [
                        {
                            "callId": "c1",
                            "name": "bash",
                            "arguments": {"command": "echo original"},
                            "pendingKind": "tool_approval",
                        }
                    ]
                },
                {"text": "approved-answer"},
            ],
        )
        server = RuntimeServer(adapter, token=TOKEN, port=0, heartbeat_interval=0.03)
        server.start()
        try:
            # Temporarily point the test helper at this server.
            old_server, old_adapter, old_port = self.server, self.adapter, self.port
            self.server, self.adapter, self.port = server, adapter, server.port
            try:
                submitted = self.submit("req-input", "approve me")
                submission_id = submitted.json()["submissionId"]
                pending_record = self.wait_pending(submission_id)
                self.assertEqual(pending_record["state"], "interrupted")
                pending = pending_record["pendingInputs"][0]
                self.assertEqual(pending["id"], "pi_c1")
                self.assertEqual(pending["kind"], "tool_approval")
                self.assertNotIn("artifacts", pending_record)

                caps = self.request("GET", "/capabilities").json()
                self.assertEqual(caps["features"]["approvals"], "live+decisions")
                self.assertTrue(caps["features"]["subagentCalls"])
                self.assertTrue(caps["features"]["eventWaits"])

                bad_json = self.request("POST", f"/submissions/{submission_id}/input", raw="{")
                self.assertEqual(bad_json.status, 400)

                invalid_bodies = [
                    {"idempotencyKey": "k", "kind": "approve", "target": "pi_c1", "payload": {}, "extra": 1},
                    {"kind": "approve", "target": "pi_c1", "payload": {}},
                    {"idempotencyKey": "k", "kind": "bogus", "target": "pi_c1", "payload": {}},
                    {"idempotencyKey": "k", "kind": "approve", "payload": {}},
                    {"idempotencyKey": "k", "kind": "approve", "target": "pi_c1", "payload": {"x": 1}},
                    {"idempotencyKey": "k", "kind": "result", "target": "pi_c1", "payload": {"output": "x"}},
                    {
                        "idempotencyKey": "k",
                        "kind": "result",
                        "target": "pi_c1",
                        "payload": {"output": "x", "artifacts": [{"uri": "s3://b/x", "extra": True}]},
                    },
                ]
                for body in invalid_bodies:
                    with self.subTest(body=body):
                        response = self.request("POST", f"/submissions/{submission_id}/input", body=body)
                        self.assertEqual(response.status, 400, response.text)
                        self.assertIsInstance(response.json()["error"], str)

                unknown_target = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "k-unknown",
                        "kind": "approve",
                        "target": "missing",
                        "payload": {},
                    },
                )
                self.assertEqual(unknown_target.status, 404)

                too_large_payload = {
                    "idempotencyKey": "k-large",
                    "kind": "custom",
                    "target": "pi_c1",
                    "payload": {"blob": "a" * (256 * 1024)},
                }
                payload_response = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body=too_large_payload,
                )
                self.assertEqual(payload_response.status, 413, payload_response.text)
                self.assertIn("256 KiB", payload_response.json()["error"])

                still_pending = self.request("GET", f"/submissions/{submission_id}").json()
                self.assertEqual(still_pending["pendingInputs"][0]["id"], "pi_c1")

                approve_body = {
                    "idempotencyKey": "approve-key",
                    "kind": "approve",
                    "target": "pi_c1",
                    "payload": {"arguments": {"command": "echo modified"}},
                }
                accepted = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body=approve_body,
                )
                self.assertEqual(accepted.status, 202, accepted.text)
                accepted_body = accepted.json()
                self.assertEqual(accepted_body["submissionId"], submission_id)
                self.assertEqual(accepted_body["inputId"], "in_pi_c1")
                self.assertTrue(accepted_body["accepted"])

                replay = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body=approve_body,
                )
                self.assertEqual(replay.status, 202)
                self.assertEqual(replay.json(), accepted_body)

                conflict = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "approve-key",
                        "kind": "reject",
                        "target": "pi_c1",
                        "payload": {"reason": "changed"},
                    },
                )
                self.assertEqual(conflict.status, 409)
                self.assertEqual(conflict.json(), {"error": "idempotency key conflict"})

                done = self.wait_terminal(submission_id)
                self.assertEqual(done["status"], "done")
                self.assertEqual(done["answer"], "approved-answer")
                self.assertNotIn("state", done)
                self.assertNotIn("pendingInputs", done)

                tools = self.request("GET", f"/submissions/{submission_id}/tools").json()
                self.assertEqual(len(tools["tools"]), 1)
                self.assertEqual(tools["tools"][0]["arguments"], {"command": "echo modified"})
                self.assertEqual(tools["tools"][0]["status"], "done")

                late = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "late-key",
                        "kind": "approve",
                        "target": "pi_c1",
                        "payload": {},
                    },
                )
                self.assertEqual(late.status, 409)
                self.assertIn("already resolved", late.json()["error"])

                terminal_message = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    body={
                        "idempotencyKey": "terminal-msg",
                        "kind": "message",
                        "payload": {"text": "late"},
                    },
                )
                self.assertEqual(terminal_message.status, 409)
                self.assertIn("terminal", terminal_message.json()["error"])

                # Raw body over the 320 KiB request cap answers 413 before parsing.
                huge = self.request(
                    "POST",
                    f"/submissions/{submission_id}/input",
                    raw=json.dumps({"blob": "a" * (330 * 1024)}),
                )
                self.assertEqual(huge.status, 413, huge.text)
                self.assertIn("320 KiB", huge.json()["error"])
            finally:
                self.server, self.adapter, self.port = old_server, old_adapter, old_port
        finally:
            server.stop()


if __name__ == "__main__":
    unittest.main()
