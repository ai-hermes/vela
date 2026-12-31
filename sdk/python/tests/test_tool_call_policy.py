from __future__ import annotations

import json
import unittest

from vela_runtime_sdk.errors import HttpError
from vela_runtime_sdk.protocol import parse_input_request
from vela_runtime_sdk.tool_call_policy import (
    ToolCallGate,
    ToolCallPolicy,
    inherit_tool_call_policy,
    parse_tool_call_policy,
)

PIN = {"hookId": "40972f8b-89f0-48d1-99dd-375e436371ef", "generation": 3}


class ToolCallPolicyTests(unittest.TestCase):
    def test_admission_and_inheritance(self):
        self.assertIsNone(parse_tool_call_policy({"requestId": "legacy"}))
        parent = {"toolCallPolicy": {"selectors": ["write", "mcp:memory/*"]}}
        policy = parse_tool_call_policy(parent)
        self.assertEqual(policy.to_dict(), parent["toolCallPolicy"])
        restored = ToolCallPolicy.from_dict(json.loads(json.dumps(policy.to_dict())))
        self.assertEqual(restored, policy)

        child = {"requestId": "child", "toolCallPolicy": {"matchAll": True}}
        inherit_tool_call_policy(parent, child)
        self.assertEqual(parse_tool_call_policy(child), policy)
        child["toolCallPolicy"]["selectors"].clear()
        self.assertEqual(parent["toolCallPolicy"], policy.to_dict())
        parent["toolCallPolicy"]["selectors"].clear()
        self.assertTrue(policy.matches("write", "write"))
        inherit_tool_call_policy({}, child)
        self.assertEqual(child, {"requestId": "child"})

    def test_restores_legacy_pins_but_rejects_them_at_admission(self):
        for instruction in ({"selectors": ["write"]}, {"matchAll": True}):
            snapshot = {**PIN, **instruction}
            restored = ToolCallPolicy.from_dict(json.loads(json.dumps(snapshot)))
            self.assertEqual((restored.hook_id, restored.generation), (PIN["hookId"], 3))
            self.assertEqual(restored.to_dict(), snapshot)
            self.assertEqual(restored.selectors, ToolCallPolicy.from_dict(instruction).selectors)
            child = {}
            inherit_tool_call_policy({"toolCallPolicy": snapshot}, child)
            self.assertEqual(ToolCallPolicy.from_dict(child["toolCallPolicy"]), restored)
            with self.assertRaises(HttpError) as error:
                parse_tool_call_policy({"toolCallPolicy": snapshot})
            self.assertEqual(error.exception.status, 400)

    def test_rejects_invalid_legacy_pins(self):
        malformed = [
            {**PIN, "hookId": "", "matchAll": True},
            {**PIN, "hookId": 1, "matchAll": True},
            {**PIN, "hookId": "invalid", "matchAll": True},
        ]
        malformed += [{**PIN, "generation": value, "matchAll": True}
                      for value in (None, False, True, 0, -1, "1", 1.0)]
        for snapshot in malformed:
            with self.subTest(snapshot=snapshot), self.assertRaises(HttpError) as error:
                ToolCallPolicy.from_dict(snapshot)
            self.assertEqual(error.exception.status, 400)

    def test_rejects_invalid_instructions(self):
        malformed = [None, True, [], {}, {"matchAll": True, "unknown": False},
                     {"matchAll": True, "selectors": ["write"]}]
        malformed += [{"matchAll": value} for value in (None, False, 1, "true")]
        malformed += [{"selectors": value} for value in (
            None, "write", [], ["write", "write"], [1], [""], ["*"], ["mcp:*/*"],
            ["mcp:memory"], ["mcp:memory/a*"], ["mcp:memory/a/b"], ["mcp:Memory/*"],
            ["mcp:memory-/*"], ["mcp:" + "m" * 64 + "/*"], [" write"], ["write\n"],
            ["é"], ["a" * 129], [f"tool{i}" for i in range(65)],
        )]
        for instruction in malformed:
            with self.subTest(instruction=instruction), self.assertRaises(HttpError) as error:
                parse_tool_call_policy({"toolCallPolicy": instruction})
            self.assertEqual(error.exception.status, 400)

    def test_selectors_match_registered_names(self):
        names = ("mcp_memory_read", "mcp:memory/read")
        for selector in (*names, "mcp:memory/*"):
            with self.subTest(selector=selector):
                policy = parse_tool_call_policy({"toolCallPolicy": {"selectors": [selector]}})
                self.assertTrue(policy.matches(*names))
                self.assertFalse(policy.matches("memory2_read", "mcp:memory2/read"))
                self.assertFalse(policy.matches("mcp_memory_write", "custom"))
        match_all = parse_tool_call_policy({"toolCallPolicy": {"matchAll": True}})
        self.assertTrue(match_all.matches("write", "write"))
        self.assertEqual(match_all.to_dict(), {"matchAll": True})


class ToolCallGateTests(unittest.TestCase):
    def start(self, *, hook=False, manual=False, arguments=None, identity="execution_1"):
        return ToolCallGate.start(
            call_id="call_1",
            call_identity=identity,
            tool_name="mcp_memory_read",
            canonical_name="mcp:memory/read",
            arguments={"query": {"text": "original"}} if arguments is None else arguments,
            policy=ToolCallPolicy.from_dict({**PIN, "selectors": ["mcp:memory/*"]}) if hook else None,
            approval_tools={"mcp:memory/read"} if manual else set(),
            created_at=100,
        )

    def request(self, target, *, kind="approve", payload=None, key="decision"):
        return parse_input_request({
            "target": target, "kind": kind, "payload": {} if payload is None else payload,
            "idempotencyKey": key,
        })

    def restore(self, gate):
        return ToolCallGate.from_dict(json.loads(json.dumps(gate.to_dict())))

    def assert_input_error(self, gate, request, status):
        snapshot = gate.to_dict()
        with self.assertRaises(HttpError) as error:
            gate.apply_input(request, now=101)
        self.assertEqual(error.exception.status, status)
        self.assertEqual(gate.to_dict(), snapshot)

    def test_without_approval_is_ready(self):
        gate = self.start()
        self.assertEqual(gate.status, "ready")
        self.assertIsNone(gate.pending_input)
        self.assertIsNone(gate.error_result)

    def test_hook_only_approval(self):
        gate = self.start(hook=True)
        pending = gate.pending_input
        self.assertEqual(pending["kind"], "approval")
        self.assertEqual(pending["name"], "mcp_memory_read")
        self.assertEqual(pending["createdAt"], 100)
        self.assertEqual(pending["arguments"], gate.arguments)
        self.assertNotEqual(pending["id"], self.start(hook=True, identity="execution_2").pending_input["id"])
        self.assert_input_error(gate, self.request(pending["id"], payload={"arguments": {}}), 400)
        gate.apply_input(self.request(pending["id"]), now=101)
        self.assertEqual(gate.status, "ready")
        self.assertIsNone(gate.pending_input)
        self.assertEqual(gate.arguments, {"query": {"text": "original"}})

    def test_hook_reject_or_error_has_fixed_result_and_skips_manual(self):
        for kind, payload in (
            ("reject", {"reason": "untrusted"}),
            ("error", {"code": "expired", "message": "untrusted"}),
            ("error", {"code": "policy_unavailable", "message": "untrusted"}),
        ):
            with self.subTest(kind=kind, payload=payload):
                gate = self.start(hook=True, manual=True)
                request = self.request(gate.pending_input["id"], kind=kind, payload=payload)
                receipt = gate.apply_input(request, now=101)
                gate = self.restore(gate)
                self.assertIsNone(gate.pending_input)
                self.assertEqual(gate.status, "denied")
                self.assertEqual(gate.error_result, {
                    "error": {"code": "tool_denied", "message": "Tool call denied by policy."},
                })
                self.assertEqual(gate.apply_input(request, now=200), receipt)
                self.assert_input_error(gate, self.request(request.target, key="late-allow"), 409)

    def test_manual_only_preserves_argument_overrides(self):
        gate = self.start(manual=True)
        pending = gate.pending_input
        self.assertEqual(pending["kind"], "tool_approval")
        override = {"query": {"text": "edited"}}
        request = self.request(pending["id"], payload={"arguments": override})
        receipt = gate.apply_input(request, now=101)
        gate = self.restore(gate)
        self.assertEqual(gate.status, "ready")
        self.assertEqual(gate.arguments, override)
        self.assertEqual(gate.apply_input(request, now=200), receipt)

    def test_hook_and_manual_resume_in_order_with_independent_receipts(self):
        original = self.start(hook=True, manual=True)
        gate = self.restore(original)
        hook = gate.pending_input
        self.assertEqual(hook, original.pending_input)
        self.assertEqual(hook["kind"], "approval")
        self.assert_input_error(gate, self.request("unknown"), 404)
        self.assert_input_error(gate, self.request(hook["id"], kind="result", payload={"output": {}}), 400)

        hook_approval = self.request(hook["id"])
        hook_receipt = gate.apply_input(hook_approval, now=101)
        gate = self.restore(gate)
        manual = gate.pending_input
        self.assertEqual(gate.status, "waiting")
        self.assertEqual(manual["kind"], "tool_approval")
        self.assertEqual(manual["createdAt"], 101)
        self.assertNotEqual(manual["id"], hook["id"])
        for field in ("callId", "callIdentity", "name", "arguments"):
            self.assertEqual(manual[field], hook[field])
        self.assertEqual(gate.apply_input(hook_approval, now=200), hook_receipt)
        self.assertEqual(gate.pending_input, manual)
        self.assert_input_error(gate, self.request(hook["id"], key="different"), 409)
        self.assert_input_error(gate, self.request(hook["id"], kind="reject"), 409)
        self.assert_input_error(gate, self.request(manual["id"]), 409)

        for arguments in ({}, manual["arguments"], {"query": "changed"}):
            with self.subTest(override=arguments):
                override = self.request(manual["id"], key="human", payload={"arguments": arguments})
                self.assert_input_error(gate, override, 400)
        human_approval = self.request(manual["id"], key="human")
        human_receipt = gate.apply_input(human_approval, now=102)
        gate = self.restore(gate)
        self.assertEqual(gate.status, "ready")
        self.assertIsNone(gate.pending_input)
        self.assertEqual(gate.arguments, hook["arguments"])
        self.assertNotEqual(human_receipt.inputId, hook_receipt.inputId)
        self.assertEqual(gate.apply_input(hook_approval, now=200), hook_receipt)
        self.assertEqual(gate.apply_input(human_approval, now=200), human_receipt)

    def test_manual_can_reject_after_hook_allows(self):
        gate = self.start(hook=True, manual=True)
        gate.apply_input(self.request(gate.pending_input["id"]), now=101)
        gate.apply_input(self.request(gate.pending_input["id"], key="human", kind="reject"), now=102)
        self.assertEqual(gate.status, "denied")
        self.assertEqual(gate.error_result["error"]["code"], "rejected")

    def test_pending_bounds_and_snapshot_isolation(self):
        arguments = {"q": "é" * 4092}  # 8 bytes of JSON syntax plus 8184 UTF-8 bytes.
        gate = self.start(hook=True, arguments=arguments)
        self.assertEqual(gate.status, "waiting")
        arguments["q"] += "é"
        self.assertEqual(self.start(hook=True, arguments=arguments).error_result["error"]["code"],
                         "arguments_too_large")
        self.assertEqual(self.start(manual=True, arguments=arguments).status, "denied")
        self.assertEqual(self.start(arguments=arguments).status, "ready")

        saved = gate.to_dict()
        restored = ToolCallGate.from_dict(saved)
        saved["arguments"].clear()
        restored.pending_input["arguments"].clear()
        self.assertEqual(restored.pending_input, gate.pending_input)
        self.assertNotEqual(restored.arguments, arguments)
