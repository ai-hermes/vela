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
    MAX_TOOL_ARGUMENTS_BYTES,
    MAX_TOOL_DIAGNOSTICS,
    MAX_TOOL_DIAGNOSTIC_CHARS,
    MAX_TOOL_DETAILS_BYTES,
    MAX_TOOL_ERROR_CHARS,
    MAX_TOOL_OUTPUT_BYTES,
    MAX_TOOL_RECORD_BYTES,
    MAX_TOOL_STRUCTURED_BYTES,
    MAX_TOOL_USAGE_BYTES,
    ModelRef,
    PendingInput,
    ProgressSnapshot,
    SubmissionRecord,
    ToolCallDiagnostic,
    ToolCallRecord,
    bound_pending_summary,
    bound_tool_record,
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
    parse_model_ref,
    parse_submit_request,
    validate_artifacts,
    validate_submission_identity,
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
        self.assertIsNone(request.validated_model())

        with self.assertRaises(HttpError) as ctx:
            parse_submit_request({"prompt": "x"})
        self.assertEqual(ctx.exception.status, 400)
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r", "prompt": "   "})
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r" * 201, "prompt": "x"})
        # requestId length uses JS UTF-16 code units like the TS envelope.
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "😀" * 101, "prompt": "x"})
        self.assertEqual(
            parse_submit_request({"requestId": "😀" * 100, "prompt": "x"}).requestId,
            "😀" * 100,
        )
        with self.assertRaises(HttpError):
            parse_submit_request({"requestId": "r", "prompt": "x", "aggregateId": "UPPER"})

    def test_model_ref_validation_is_deferred_and_exact(self) -> None:
        request = parse_submit_request({
            "requestId": "model", "prompt": "p",
            "model": {"provider": " openai ", "id": "gpt-x"},
        })
        # Parsing the envelope preserves the raw value; admission validates after dedup.
        self.assertEqual(
            request.validated_model(),
            ModelRef(provider=" openai ", id="gpt-x"),
        )
        self.assertEqual(
            parse_model_ref({"provider": "openai", "id": "gpt-x"}).to_dict(),
            {"provider": "openai", "id": "gpt-x"},
        )
        invalid = (
            None, [], "openai/gpt-x", {},
            {"provider": "openai"},
            {"provider": "openai", "id": "gpt-x", "extra": True},
            {"provider": " ", "id": "gpt-x"},
            {"provider": "openai", "id": 1},
            {"provider": "x" * 129, "id": "gpt-x"},
            {"provider": "openai", "id": "😀" * 33},
            {"provider": "\ud800", "id": "gpt-x"},
        )
        for value in invalid:
            with self.subTest(value=repr(value)):
                deferred = parse_submit_request({"requestId": "r", "prompt": "p", "model": value})
                with self.assertRaises(HttpError) as ctx:
                    deferred.validated_model()
                self.assertEqual((ctx.exception.status, str(ctx.exception)), (400, "invalid model"))

    def test_submit_identity_validation_matches_pi(self) -> None:
        agent_id = "bD0F0698-fc0e-49f6-8920-bACc5eA23cBf"
        body = {"requestId": "r", "prompt": "p"}
        self.assertIsNone(validate_submission_identity(parse_submit_request(body)))
        for tenant_id in (" tenant ", "😀" * 32, "\ufeff", "\x1c", "\ud800" + "x" * 125):
            with self.subTest(tenant_id=tenant_id):
                request = parse_submit_request({**body, "tenantId": tenant_id, "agentId": agent_id})
                self.assertEqual(validate_submission_identity(request), (tenant_id, agent_id))
        for fields, message in (
            ({"tenantId": None}, "tenantId and agentId must be provided together"),
            ({"agentId": agent_id}, "tenantId and agentId must be provided together"),
            *(
                ({"tenantId": tenant_id, "agentId": agent_id},
                 "tenantId must be a non-blank string of at most 128 UTF-8 bytes")
                for tenant_id in (None, 1, {}, "", "\t\u0085\u3000", "😀" * 32 + "x", "\ud800" * 43)
            ),
            *(
                ({"tenantId": "t", "agentId": invalid}, "agentId must be a UUID string")
                for invalid in (None, [], 1, agent_id + "\n", agent_id.replace("-", ""))
            ),
        ):
            with self.subTest(fields=fields):
                request = parse_submit_request({**body, **fields})
                with self.assertRaises(HttpError) as ctx:
                    validate_submission_identity(request)
                self.assertEqual((ctx.exception.status, str(ctx.exception)), (400, message))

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
            {
                "idempotencyKey": "k",
                "kind": "result",
                "target": "p",
                "payload": {"output": "x", "budgetSettlement": {"chargedTokens": 1}},
            },
            {
                "idempotencyKey": "k",
                "kind": "error",
                "target": "p",
                "payload": {"code": "x", "message": "m", "budgetSettlement": {"chargedTokens": 1}},
            },
        ]
        for body in invalid_cases:
            with self.assertRaises(HttpError, msg=repr(body)) as ctx:
                parse_input_request(body)
            self.assertEqual(ctx.exception.status, 400, repr(body))

        for kind, extra in (
            ("result", {"output": "x"}),
            ("error", {"code": "x", "message": "m"}),
        ):
            body = {
                "idempotencyKey": "k",
                "kind": kind,
                "target": "p",
                "payload": {**extra, "budgetSettlement": {"chargedTokens": 3}},
            }
            request = parse_input_request(body, allow_budget_settlement=True)
            self.assertEqual(request.payload["budgetSettlement"], {"chargedTokens": 3})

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

        # Missing startedAt sorts last by write order (not callId); duplicate
        # (startedAt, callId) keys are paginated by write-order tie-breaker.
        tricky = [
            {"callId": "dup", "startedAt": 100, "marker": "d1"},
            {"callId": "dup", "startedAt": 100, "marker": "d2"},
            {"callId": "z", "startedAt": None, "marker": "m1"},
            {"callId": "a", "startedAt": None, "marker": "m2"},
            {"callId": "dup", "startedAt": 100, "marker": "d3"},
        ]
        collected = []
        page_cursor = None
        while True:
            page = paginate_tool_records(
                tricky, 1, page_cursor
            )
            collected.extend(item["marker"] for item in page.tools)
            if page.nextCursor is None:
                break
            page_cursor = page.nextCursor
        self.assertEqual(collected, ["d1", "d2", "d3", "m1", "m2"])

        cursor = encode_tool_cursor(100, "a")
        self.assertEqual(decode_tool_cursor(cursor), {"startedAt": 100, "callId": "a"})
        indexed_cursor = encode_tool_cursor(100, "a", 2)
        self.assertEqual(
            decode_tool_cursor(indexed_cursor),
            {"startedAt": 100, "callId": "a", "index": 2},
        )
        for bad in ("", "not-a-valid-cursor", "e30", cursor + "!!"):
            self.assertIsNone(decode_tool_cursor(bad), bad)
        with self.assertRaises(HttpError) as ctx:
            paginate_tool_records(records, 1, "not-a-valid-cursor")
        self.assertEqual(ctx.exception.status, 400)
        for bad_limit in (0, 201, -1, True):
            with self.assertRaises(HttpError):
                paginate_tool_records(records, bad_limit)  # type: ignore[arg-type]

    def test_bound_tool_record_budgets_and_truncation(self) -> None:
        small = ToolCallRecord(
            callId="c1",
            name="bash",
            arguments={"command": "ls"},
            output=[{"type": "text", "text": "ok"}],
            diagnostics=[{"severity": "info", "message": "fine"}],
            startedAt=1,
        )
        bounded_small = bound_tool_record(small)
        self.assertIsInstance(bounded_small, ToolCallRecord)
        self.assertFalse(bounded_small.truncated)
        self.assertIsNone(bounded_small.originalBytes)

        huge = ToolCallRecord(
            callId="big",
            name="bash",
            status="done",
            error="line\n" + "e" * 2000,
            arguments={"blob": "a" * (40 * 1024)},
            output=[{"type": "text", "text": "o" * (80 * 1024)}],
            details={"blob": "d" * (80 * 1024)},
            structuredOutput={"blob": "s" * (40 * 1024)},
            usage={"model": "m", "inputTokens": 1, "outputTokens": 2, "extra": "u" * 8000},
            diagnostics=[
                ToolCallDiagnostic(
                    severity="warn",
                    message="m" * 5000,
                    code="c" * 3000,
                )
                for _ in range(MAX_TOOL_DIAGNOSTICS + 10)
            ],
            startedAt=1,
            endedAt=2,
            durationMs=1,
        )
        original_bytes = len(
            json.dumps(huge.to_dict(), ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        )
        bounded = bound_tool_record(huge)
        self.assertIsInstance(bounded, ToolCallRecord)
        wire = bounded.to_dict()
        total = len(json.dumps(wire, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        self.assertLessEqual(total, MAX_TOOL_RECORD_BYTES)
        self.assertTrue(bounded.truncated)
        self.assertEqual(bounded.originalBytes, original_bytes)
        self.assertGreaterEqual(bounded.originalBytes or 0, total)

        def encoded_len(value: object) -> int:
            return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

        self.assertLessEqual(encoded_len(wire["arguments"]), MAX_TOOL_ARGUMENTS_BYTES)
        self.assertLessEqual(encoded_len(wire["output"]), MAX_TOOL_OUTPUT_BYTES)
        if "details" in wire:
            self.assertLessEqual(encoded_len(wire["details"]), MAX_TOOL_DETAILS_BYTES)
        if "structuredOutput" in wire:
            self.assertLessEqual(encoded_len(wire["structuredOutput"]), MAX_TOOL_STRUCTURED_BYTES)
        if "usage" in wire:
            self.assertLessEqual(encoded_len(wire["usage"]), MAX_TOOL_USAGE_BYTES)
        self.assertLessEqual(len(wire["diagnostics"]), MAX_TOOL_DIAGNOSTICS)
        for diagnostic in wire["diagnostics"]:
            self.assertLessEqual(
                len(diagnostic["message"].encode("utf-8")),
                MAX_TOOL_DIAGNOSTIC_CHARS,
            )
            if "code" in diagnostic:
                self.assertLessEqual(
                    len(diagnostic["code"].encode("utf-8")),
                    MAX_TOOL_DIAGNOSTIC_CHARS,
                )
        self.assertLessEqual(len(wire["error"]), MAX_TOOL_ERROR_CHARS)
        self.assertNotIn("\n", wire["error"])

        # Dict input returns a dict and is bounded the same way.
        as_dict = bound_tool_record(huge.to_dict())
        self.assertIsInstance(as_dict, dict)
        self.assertTrue(as_dict["truncated"])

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
        long_pending = PendingInput(
            id="pi_2",
            kind="custom",
            callId=None,
            name="custom",
            arguments={},
            createdAt=1,
            expiresAt=None,
            summary="s" * 600,
        )
        self.assertEqual(len(long_pending.to_dict()["summary"]), 512)
        self.assertEqual(len(bound_pending_summary("s" * 600) or ""), 512)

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
