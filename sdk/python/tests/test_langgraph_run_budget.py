from __future__ import annotations

import json
import unittest
from dataclasses import replace
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import Mock

try:
    import httpx
    from langchain_openai import ChatOpenAI
except ModuleNotFoundError as error:
    raise unittest.SkipTest("pinned LangGraph dependencies are optional") from error

from vela_langgraph_adapter.run_budget_gate import (
    ModelCallBlocked,
    PreparedModelCall,
    RunBudgetGate,
)
from vela_runtime_sdk.errors import HttpError
from vela_runtime_sdk.pricing import PricingRef

EMPTY_TABLE = b'{"providers":{},"schemaVersion":1}'
PRICES = (
    b'{"providers":{"openai":{"text":{"cachedInputNanoUsdPerMillion":1000000,'
    b'"inputNanoUsdPerMillion":2000000,"outputNanoUsdPerMillion":3000000}}},"schemaVersion":1}'
)
CALL = PreparedModelCall("attempt-1", "openai", "text", ("é", "{}"), 1, 10, "max_tokens")


class WorkerLost(BaseException):
    pass


def pricing_ref(data: bytes, version: str = "p-1") -> PricingRef:
    return {"version": version, "digest": f"sha256:{sha256(data).hexdigest()}"}


def response(inputs=3, outputs=2, *, finish="stop", **details):
    return SimpleNamespace(
        usage_metadata={"input_tokens": inputs, "output_tokens": outputs, **details},
        response_metadata={"finish_reason": finish},
    )


class LangGraphRunBudgetTests(unittest.TestCase):
    def setUp(self):
        self.records = []

    def persist(self, snapshot):
        self.records.append(json.loads(json.dumps(snapshot)))

    def admit(self, *, table=PRICES, **limits):
        ref = pricing_ref(table)
        return RunBudgetGate.admit({"pricing": ref, **limits}, (ref, table), self.persist)

    def assert_blocked(self, reason, gate, call, send):
        with self.assertRaises(ModelCallBlocked) as caught:
            gate.invoke(call, send)
        self.assertEqual(caught.exception.status, reason)

    def test_admission_rejects_missing_mismatched_or_tampered_snapshot(self):
        ref = pricing_ref(PRICES)
        admission = {"maxTokens": 10, "pricing": ref}
        for snapshot in (None, (pricing_ref(PRICES, "p-2"), PRICES), (ref, EMPTY_TABLE)):
            with self.subTest(snapshot=snapshot), self.assertRaises(HttpError) as caught:
                RunBudgetGate.admit(admission, snapshot, self.persist)
            self.assertEqual(caught.exception.status, 400)
            self.assertEqual(str(caught.exception), "budget pricing snapshot unavailable")
        self.assertEqual(self.records, [])

    def test_reservation_is_durable_and_actual_cache_and_reasoning_settle_once(self):
        gate = self.admit(maxTokens=13, maxCostNanoUsd=22)
        reply = response(input_token_details={"cache_read": 1}, output_token_details={"reasoning": 1})

        def send(**cap):
            self.assertEqual(cap, {"max_tokens": 4})
            self.assertEqual(self.records[-1]["budget"]["models"]["attempt-1"]["amounts"],
                             {"maxTokens": 9, "maxCostNanoUsd": 22})
            return reply

        self.assertIs(gate.invoke(CALL, send), reply)
        saved = self.records[-1]
        restarted = RunBudgetGate.restore(saved, self.persist)
        self.assertEqual(saved["pricing"], pricing_ref(PRICES))
        self.assertEqual(saved["budget"]["own"], {"maxTokens": 5, "maxCostNanoUsd": 11})
        self.assertEqual(len(self.records), 3)
        send_again = Mock(return_value=response(inputs=2))
        with self.assertRaisesRegex(ValueError, "already used"):
            restarted.invoke(CALL, send_again)
        send_again.assert_not_called()
        followup = replace(CALL, call_id="attempt-2", input_items=("x",), output_parameter="max_output_tokens")
        restarted.invoke(followup, send_again)
        send_again.assert_called_once_with(max_output_tokens=2)
        self.assertEqual(self.records[-1]["budget"]["own"], {"maxTokens": 9, "maxCostNanoUsd": 21})

    def test_missing_price_with_tokens_warns_and_keeps_cost_unknown(self):
        gate = self.admit(table=EMPTY_TABLE, maxTokens=8, maxCostNanoUsd=1)
        send = Mock(return_value=response())
        with self.assertLogs("vela_langgraph_adapter.run_budget_gate", "WARNING") as logs:
            gate.invoke(CALL, send)
        send.assert_called_once_with(max_tokens=3)
        self.assertIn("openai/text", logs.output[0])
        restarted = RunBudgetGate.restore(self.records[-1], self.persist)
        self.assertTrue(restarted.cost_coverage_incomplete)
        blocked = Mock()
        self.assert_blocked("budget_exhausted", restarted, replace(CALL, call_id="next"), blocked)
        blocked.assert_not_called()
        self.assertEqual(restarted.projection()["budgetCharge"], {"chargedTokens": 5})

    def test_cost_only_missing_price_is_terminal_across_recovery(self):
        gate = self.admit(table=EMPTY_TABLE, maxCostNanoUsd=10)
        send = Mock()
        self.assert_blocked("pricing_unavailable", gate, CALL, send)
        restarted = RunBudgetGate.restore(self.records[-1], self.persist)
        self.assert_blocked("pricing_unavailable", restarted, replace(CALL, call_id="next"), send)
        send.assert_not_called()
        self.assertEqual(restarted.projection(), {
            "status": "unanswered", "reason": "pricing_unavailable", "answer": None,
            "budgetCharge": {"chargedTokens": 0},
        })

    def test_exact_use_succeeds_but_budget_clipped_length_is_terminal(self):
        for mode in ("fail", "pending"):
            for finish, limit, fails in (("stop", 7, False), ("length", 20, False), ("length", 7, True)):
                with self.subTest(mode=mode, finish=finish, limit=limit):
                    gate = self.admit(maxTokens=limit, ceiling={"maxTokens": 20}, onExhausted=mode)
                    reply = response(inputs=5, outputs=2, finish=finish)
                    send = Mock(return_value=reply)
                    if fails:
                        self.assert_blocked("budget_exhausted", gate, CALL, send)
                        self.assertIsNone(gate.projection()["answer"])
                        self.assertEqual(gate.projection()["status"], "unanswered")
                        self.assertNotIn("pendingInputs", gate.projection())
                    else:
                        self.assertIs(gate.invoke(CALL, send), reply)
                        self.assertEqual(gate.projection(), {})
                    send.assert_called_once_with(max_tokens=2 if limit == 7 else 10)

    def test_usage_overrun_records_actual_usage_and_stops(self):
        gate = self.admit(maxTokens=20, onExhausted="pending")
        self.assert_blocked("budget_exhausted", gate, CALL, Mock(return_value=response(inputs=6)))
        self.assertEqual(gate.projection()["budgetCharge"], {"chargedTokens": 8, "chargedCostNanoUsd": 18})
        self.assertIn(CALL.call_id, self.records[-1]["budget"]["overruns"])
        send = Mock()
        self.assert_blocked("budget_exhausted", gate, replace(CALL, call_id="next"), send)
        send.assert_not_called()

    def test_provider_error_or_lost_worker_charges_the_reservation_once(self):
        for error in (TimeoutError, WorkerLost):
            with self.subTest(error=error):
                gate = self.admit(maxTokens=20)
                with self.assertRaises(error):
                    gate.invoke(CALL, Mock(side_effect=error))
                if error is WorkerLost:
                    self.assertIsNotNone(self.records[-1]["budget"]["models"][CALL.call_id])
                restarted = RunBudgetGate.restore(self.records[-1], self.persist)
                self.assertIsNone(self.records[-1]["budget"]["models"][CALL.call_id])
                self.assertEqual(self.records[-1]["budget"]["own"], {"maxTokens": 15, "maxCostNanoUsd": 40})
                count = len(self.records)
                RunBudgetGate.restore(self.records[-1], self.persist)
                self.assertEqual(len(self.records), count)
                self.assert_blocked("budget_exhausted", restarted, replace(CALL, call_id="retry"), Mock())

    def test_persistence_failure_blocks_send_and_leaves_attempt_retryable(self):
        persist = Mock(side_effect=[None, OSError("store offline"), None, None])
        ref = pricing_ref(PRICES)
        gate = RunBudgetGate.admit({"pricing": ref, "maxTokens": 20}, (ref, PRICES), persist)
        send = Mock(return_value=response())
        with self.assertRaisesRegex(OSError, "store offline"):
            gate.invoke(CALL, send)
        send.assert_not_called()
        gate.invoke(CALL, send)
        send.assert_called_once_with(max_tokens=10)

    def test_pending_survives_restart_and_approval_keeps_prior_charges(self):
        gate = self.admit(maxTokens=10, ceiling={"maxTokens": 20}, onExhausted="pending")
        gate.invoke(CALL, Mock(return_value=response()))
        second = replace(CALL, call_id="second")
        send = Mock(return_value=response())
        self.assert_blocked("budget_pending", gate, second, send)
        pending = gate.projection()["pendingInputs"][0]
        self.assertEqual(pending["kind"], "budget")
        self.assertEqual(pending["arguments"], {
            "current": {"maxTokens": 10}, "ceiling": {"maxTokens": 20}, "minimum": {"maxTokens": 11},
        })
        self.assertEqual(gate.projection(tools_running=True)["state"], "running")
        gate = RunBudgetGate.restore(self.records[-1], self.persist)
        self.assertEqual(gate.projection(), {"state": "interrupted", "pendingInputs": [pending]})
        self.assert_blocked("budget_pending", gate, second, send)
        send.assert_not_called()
        commit = Mock(side_effect=lambda snapshot, _: self.persist(snapshot))
        with self.assertRaises(ValueError):
            gate.resolve(pending["id"], "approve", arguments={"maxTokens": 21}, persist_and_resume=commit)
        commit.assert_not_called()
        gate.resolve(pending["id"], "approve", arguments={"maxTokens": 15}, persist_and_resume=commit)
        self.assertIsNone(commit.call_args.args[1])
        gate = RunBudgetGate.restore(self.records[-1], self.persist)
        self.assertEqual(gate.projection(), {})
        gate.invoke(second, send)
        send.assert_called_once_with(max_tokens=5)
        self.assert_blocked("budget_pending", gate, replace(second, call_id="third"), Mock())
        self.assertNotEqual(gate.projection()["pendingInputs"][0]["id"], pending["id"])

    def test_rejected_or_expired_budget_does_not_open_another_wait(self):
        for decision, code, message in (
            ("reject", None, "Budget approval was rejected."),
            ("error", "expired", "Budget approval expired."),
            ("error", "delivery_failed", "Budget approval failed."),
        ):
            with self.subTest(decision=decision, code=code):
                gate = self.admit(maxTokens=5, ceiling={"maxTokens": 99}, onExhausted="pending")
                send = Mock()
                self.assert_blocked("budget_pending", gate, CALL, send)
                pending_id = gate.projection()["pendingInputs"][0]["id"]
                commit = Mock(side_effect=lambda snapshot, _: self.persist(snapshot))
                gate.resolve(pending_id, decision, persist_and_resume=commit, error_code=code)
                self.assertEqual(commit.call_args.args[1], message)
                self.assert_blocked(
                    "budget_exhausted", gate, replace(CALL, input_items=(*CALL.input_items, message)), send,
                )
                send.assert_not_called()

    def test_chat_openai_receives_clipped_cap(self):
        def provider(request):
            payload = json.loads(request.content)
            self.assertEqual(payload["max_completion_tokens"], 2)
            self.assertEqual(payload["messages"], [{"content": "é", "role": "user"}])
            return httpx.Response(200, json={
                "id": "reply", "model": "text", "choices": [{
                    "index": 0, "message": {"role": "assistant", "content": "OK"}, "finish_reason": "stop",
                }], "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
            })

        with httpx.Client(transport=httpx.MockTransport(provider)) as client:
            chat = ChatOpenAI(model="text", api_key=lambda: "test", http_client=client, max_retries=0)
            gate = self.admit(maxTokens=5)
            gate.invoke(replace(CALL, input_items=("é",)), lambda **cap: chat.invoke("é", **cap))
        self.assertEqual(self.records[-1]["budget"]["own"]["maxTokens"], 5)

    def test_unverified_bounds_or_cap_below_minimum_never_dispatch(self):
        for call in (replace(CALL, framing_tokens=None), replace(CALL, output_parameter=None),
                     replace(CALL, provider_output_limit=1), replace(CALL, input_items=("\ud800",))):
            with self.subTest(call=call):
                gate = self.admit(maxTokens=20, minOutputTokens=2, onExhausted="pending")
                send = Mock()
                self.assert_blocked("budget_exhausted", gate, call, send)
                send.assert_not_called()
