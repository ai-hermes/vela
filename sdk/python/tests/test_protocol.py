from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import json
import unittest

from vela_runtime_sdk.errors import (
    AdapterBusyError,
    AdapterNotFoundError,
    AdapterUnsupportedError,
    HttpError,
    map_adapter_error,
)
from vela_runtime_sdk.protocol import (
    ARTIFACTS_MAX_ITEMS,
    INPUT_PAYLOAD_MAX_BYTES,
    PendingInput,
    ProgressSnapshot,
    SubmissionRecord,
    ToolCallRecord,
    build_capabilities,
    decode_tool_cursor,
    encode_tool_cursor,
    input_digest,
    is_valid_aggregate_id,
    normalize_call_agent_arguments,
    paginate_tool_records,
    parse_cancel_request,
    parse_config_ref,
    parse_input_request,
    parse_submit_request,
    validate_artifacts,
)


class ProtocolValidationTests(unittest.TestCase):
    def test_build_capabilities_has_every_v1_key(self) -> None:
        caps = build_capabilities("demo", {"cancel": "cooperative", "approvals": "live+decisions"})
        data = caps.to_dict()
        self.assertEqual(data["protocolVersion"], "2")
        self.assertEqual(data["harness"], "demo")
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
        self.assertEqual(data["features"]["approvals"], "live+decisions")

    def test_aggregate_id_validation(self) -> None:
        for value in ("default", "a", "a-b", "a1", "x" * 63):
            self.assertTrue(is_valid_aggregate_id(value), value)
        for value in ("UPPER", "", "-bad", "a_b", "a" * 64, 123, None):
            self.assertFalse(is_valid_aggregate_id(value), value)

    def test_submit_request_validation_and_unknown_fields(self) -> None:
        request = parse_submit_request(
            {
                "requestId": "req-1",
                "prompt": "hello",
                "futureV2Field": {"optional": True},
            }
        )
        self.assertEqual(request.requestId, "req-1")
        self.assertEqual(request.aggregateId, "default")
        self.assertIsNone(request.config)

        with self.assertRaises(HttpError) as ctx:
            parse_submit_request({"prompt": "x"})
        self.assertEqual(ctx.exception.status, 400)
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r", "prompt": "   "})
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r" * 201, "prompt": "x"})
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r", "prompt": "x", "aggregateId": "UPPER"})

    def test_config_ref_validation(self) -> None:
        config = parse_config_ref({"revisionId": "rev_1", "digest": "sha256:abc"})
        self.assertEqual(config.to_dict(), {"revisionId": "rev_1", "digest": "sha256:abc"})
        for bad in (
            None,
            [],
            {"revisionId": "rev_1"},
            {"revisionId": "", "digest": "d"},
            {"revisionId": "rev", "digest": "d", "extra": True},
            {"revisionId": "x" * 257, "digest": "d"},
        ):
            with self.assertRaises(HttpError, msg=repr(bad)) as ctx:
                parse_config_ref(bad)
            self.assertEqual(ctx.exception.status, 400)

    def test_cancel_body_validation(self) -> None:
        self.assertIsNone(parse_cancel_request("").reason)
        self.assertEqual(parse_cancel_request("{}").reason, None)
        self.assertEqual(parse_cancel_request('{"reason":"stop"}').reason, "stop")
        self.assertEqual(parse_cancel_request(json.dumps({"reason": "😀" * 200})).reason, "😀" * 200)
        for raw in (
            "{",
            "[]",
            '{"unknown":true}',
            '{"reason":7}',
            json.dumps({"reason": "r" * 201}),
        ):
            with self.assertRaises(HttpError) as ctx:
                parse_cancel_request(raw)
            self.assertEqual(ctx.exception.status, 400)

    def test_input_message_mode_normalization_and_digest(self) -> None:
        implicit = parse_input_request(
            {
                "idempotencyKey": "k1",
                "kind": "message",
                "payload": {"text": "hello"},
            }
        )
        explicit = parse_input_request(
            {
                "idempotencyKey": "k1",
                "kind": "message",
                "payload": {"text": "hello", "mode": "followUp"},
            }
        )
        self.assertEqual(implicit.payload["mode"], "followUp")
        self.assertEqual(implicit.digest(), explicit.digest())
        self.assertEqual(
            input_digest(None, "message", {"text": "hello", "mode": "followUp"}),
            implicit.digest(),
        )
        changed = parse_input_request(
            {
                "idempotencyKey": "k1",
                "kind": "message",
                "payload": {"text": "hello", "mode": "steer"},
            }
        )
        self.assertNotEqual(implicit.digest(), changed.digest())

    def test_input_request_strict_validation(self) -> None:
        valid_cases = [
            {"idempotencyKey": "k", "kind": "message", "payload": {"text": "hi"}},
            {"idempotencyKey": "k", "kind": "approve", "target": "p", "payload": {}},
            {
                "idempotencyKey": "k",
                "kind": "approve",
                "target": "p",
                "payload": {"arguments": {"x": 1}},
            },
            {"idempotencyKey": "k", "kind": "reject", "target": "p", "payload": {"reason": "no"}},
            {"idempotencyKey": "k", "kind": "custom", "target": "p", "payload": None},
            {"idempotencyKey": "k", "kind": "custom", "target": "p", "payload": [1, 2]},
            {
                "idempotencyKey": "k",
                "kind": "result",
                "target": "p",
                "payload": {
                    "output": {"answer": "x"},
                    "usage": [{"model": "m", "inputTokens": 1, "outputTokens": 2}],
                    "artifacts": [{"uri": "s3://b/x", "size": 1}],
                },
            },
            {
                "idempotencyKey": "k",
                "kind": "error",
                "target": "p",
                "payload": {"code": "expired", "message": "deadline"},
            },
        ]
        for body in valid_cases:
            request = parse_input_request(body)
            self.assertEqual(request.kind, body["kind"])

        invalid_cases = [
            [],
            {"idempotencyKey": "k", "kind": "bogus", "payload": {}},
            {"idempotencyKey": " ", "kind": "custom", "target": "p", "payload": None},
            {"idempotencyKey": "k" * 201, "kind": "custom", "target": "p", "payload": None},
            {"idempotencyKey": "k", "kind": "custom", "payload": None},
            {"idempotencyKey": "k", "kind": "approve", "target": "p"},
            {"idempotencyKey": "k", "kind": "approve", "target": "", "payload": {}},
            {"idempotencyKey": "k", "kind": "approve", "target": "p", "payload": [], "extra": 1},
            {"idempotencyKey": "k", "kind": "approve", "target": "p", "payload": {"x": 1}},
            {"idempotencyKey": "k", "kind": "approve", "target": "p", "payload": {"arguments": []}},
            {"idempotencyKey": "k", "kind": "reject", "target": "p", "payload": {"reason": 1}},
            {"idempotencyKey": "k", "kind": "message", "payload": {"text": ""}},
            {"idempotencyKey": "k", "kind": "message", "payload": {"text": "x", "mode": "bad"}},
            {"idempotencyKey": "k", "kind": "result", "target": "p", "payload": {}},
            {
                "idempotencyKey": "k",
                "kind": "result",
                "target": "p",
                "payload": {"output": "x", "usage": "bad"},
            },
            {
                "idempotencyKey": "k",
                "kind": "result",
                "target": "p",
                "payload": {"output": "x", "usage": [{"model": "m"}]},
            },
            {
                "idempotencyKey": "k",
                "kind": "result",
                "target": "p",
                "payload": {"output": "x", "artifacts": [{}]},
            },
            {
                "idempotencyKey": "k",
                "kind": "error",
                "target": "p",
                "payload": {"code": "", "message": "x"},
            },
            {
                "idempotencyKey": "k",
                "kind": "error",
                "target": "p",
                "payload": {"code": "x", "message": 1},
            },
        ]
        for body in invalid_cases:
            with self.assertRaises(HttpError, msg=repr(body)) as ctx:
                parse_input_request(body)
            self.assertEqual(ctx.exception.status, 400, repr(body))

    def test_input_payload_size_limit_413(self) -> None:
        # A custom payload above 256 KiB but below the 320 KiB raw body limit.
        body = {
            "idempotencyKey": "k",
            "kind": "custom",
            "target": "p",
            "payload": {"blob": "a" * (INPUT_PAYLOAD_MAX_BYTES + 1024)},
        }
        self.assertLess(len(json.dumps(body)), 320 * 1024)
        with self.assertRaises(HttpError) as ctx:
            parse_input_request(body)
        self.assertEqual(ctx.exception.status, 413)
        self.assertIn("256 KiB", str(ctx.exception))

    def test_artifacts_validation(self) -> None:
        refs, error = validate_artifacts([{"uri": "s3://b/x", "mediaType": "text/plain"}])
        self.assertIsNone(error)
        self.assertEqual(refs, [{"uri": "s3://b/x", "mediaType": "text/plain"}])

        for value, fragment in (
            ("not-a-list", "must be an array"),
            ([{"uri": "s3://b/x"}] * (ARTIFACTS_MAX_ITEMS + 1), "at most 64"),
            ([{}], "uri"),
            ([{"uri": "s3://b/x", "extra": True}], "Unknown"),
            ([{"uri": "s3://b/x", "size": -1}], "size"),
            ([{"uri": "s3://b/" + "a" * 2200}], "exceeds"),
        ):
            _, error = validate_artifacts(value, "payload.artifacts")
            self.assertIsNotNone(error, value)
            self.assertIn(fragment, error or "")

        normalized, error = normalize_call_agent_arguments(
            {
                "agent": "analyst",
                "prompt": "work",
                "artifacts": [{"uri": "s3://b/x", "extra": "dropped", "nested": {"n": 1}}],
            }
        )
        self.assertIsNone(error)
        self.assertEqual(normalized["artifacts"], [{"uri": "s3://b/x"}])
        _, error = normalize_call_agent_arguments(
            {"artifacts": [{"uri": "s3://b/" + "a" * 2200}]}
        )
        self.assertIsNotNone(error)

    def test_tool_cursor_and_pagination(self) -> None:
        records = [
            {"callId": "b", "startedAt": 200},
            {"callId": "none", "startedAt": None},
            {"callId": "a", "startedAt": 100},
            {"callId": "c", "startedAt": 300},
        ]
        first = paginate_tool_records(records, 2)
        self.assertEqual([r["callId"] for r in first.tools], ["a", "b"])
        self.assertIsNotNone(first.nextCursor)
        second = paginate_tool_records(records, 2, first.nextCursor)
        self.assertEqual([r["callId"] for r in second.tools], ["c", "none"])
        self.assertIsNone(second.nextCursor)

        # Appending a newer record between pages must not repeat or skip older rows.
        records.append({"callId": "d", "startedAt": 400})
        second_after_append = paginate_tool_records(records, 2, first.nextCursor)
        self.assertEqual([r["callId"] for r in second_after_append.tools], ["c", "d"])
        third = paginate_tool_records(records, 2, second_after_append.nextCursor)
        self.assertEqual([r["callId"] for r in third.tools], ["none"])

        cursor = encode_tool_cursor(100, "a")
        self.assertEqual(decode_tool_cursor(cursor), {"startedAt": 100, "callId": "a"})
        for bad in ("", "not-a-valid-cursor", "e30", cursor + "!!"):
            self.assertIsNone(decode_tool_cursor(bad), bad)
        with self.assertRaises(HttpError) as ctx:
            paginate_tool_records(records, 1, "not-a-valid-cursor")
        self.assertEqual(ctx.exception.status, 400)
        for bad_limit in (0, 201, -1, True):
            with self.assertRaises(HttpError):
                paginate_tool_records(records, bad_limit)  # type: ignore[arg-type]

    def test_wire_dataclasses_omit_optional_fields(self) -> None:
        pending = PendingInput(
            id="pi_1",
            kind="tool_approval",
            callId="call_1",
            name="bash",
            arguments={"command": "ls"},
            createdAt=1700000000000,
            expiresAt=None,
        )
        self.assertNotIn("summary", pending.to_dict())
        self.assertEqual(pending.to_dict()["expiresAt"], None)

        terminal = SubmissionRecord(
            submissionId=1,
            status="done",
            answer="ok",
            state="running",
            pendingInputs=[{"id": "x"}],
        )
        data = terminal.to_dict()
        self.assertNotIn("state", data)
        self.assertNotIn("pendingInputs", data)

        snapshot = ProgressSnapshot(
            seq=1,
            submissionId=1,
            state="running",
            thinking="",
            text="",
            tools=[],
            updatedAt="2026-01-01T00:00:00.000Z",
            pendingInputs=[],
        )
        self.assertNotIn("pendingInputs", snapshot.to_dict())

        record = ToolCallRecord(
            callId="c1",
            name="bash",
            startedAt=1,
            endedAt=2,
            durationMs=1,
            output=[{"type": "text", "text": "ok"}],
        ).to_dict()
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
            self.assertIn(key, record)

    def test_error_mapping(self) -> None:
        self.assertEqual(map_adapter_error(HttpError(409, "conflict")).status, 409)
        self.assertEqual(map_adapter_error(AdapterBusyError("busy")).status, 409)
        self.assertEqual(map_adapter_error(AdapterNotFoundError()).status, 404)
        self.assertEqual(map_adapter_error(AdapterUnsupportedError()).status, 501)
        unknown = map_adapter_error(RuntimeError("secret detail"))
        self.assertEqual(unknown.status, 503)
        self.assertFalse(unknown.known)
        self.assertNotIn("secret", unknown.message)

        class NamedBusy(Exception):
            name = "BusyError"
            status = 409

        mapped = map_adapter_error(NamedBusy("busy"))
        self.assertEqual(mapped.status, 409)
        self.assertTrue(mapped.known)


if __name__ == "__main__":
    unittest.main()
