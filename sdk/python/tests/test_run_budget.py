import json
import unittest
from concurrent.futures import ThreadPoolExecutor

from vela_runtime_sdk.protocol import RunUsage
from vela_runtime_sdk.run_budget import ModelDecision, RunBudget


EMPTY_PRICING = {"schemaVersion": 1, "providers": {}}


def reserve(budget, call_id="attempt", **options):
    request = dict(input_items=["x"], framing_tokens=0, provider_output_limit=100, enforces_output_cap=True)
    request.update(options)
    return budget.reserve_model(call_id, "provider", "model", **request)


def restore(budget):
    snapshot = json.loads(json.dumps(budget.to_dict()))
    restored = RunBudget.from_dict(snapshot)
    assert restored.to_dict() == snapshot
    return restored


class RunBudgetTests(unittest.TestCase):
    def test_utf8_framing_minimum_and_exact_exhaustion(self):
        budget = RunBudget({"maxTokens": 15}, EMPTY_PRICING, min_output_tokens=3)
        request = dict(input_items=["界", "{}"], framing_tokens=2)
        self.assertEqual(reserve(budget, **request), ModelDecision("ready", 8))
        self.assertIsNone(budget.settle_model("attempt", RunUsage("model", 3, 2)))
        self.assertEqual(reserve(budget, "next", **request), ModelDecision("ready", 3))
        self.assertIsNone(budget.settle_model("next", RunUsage("model", 7, 3)))
        self.assertEqual(budget.known_charges["chargedTokens"], 15)
        self.assertEqual(reserve(budget, "more", **request).status, "budget_exhausted")

    def test_cost_ceiling_cache_and_reasoning_with_pinned_prices(self):
        rates = {"inputNanoUsdPerMillion": 9_007_199_254_740_991,
                 "outputNanoUsdPerMillion": 500_001, "cachedInputNanoUsdPerMillion": 100_001}
        pricing = {"schemaVersion": 1, "providers": {"provider": {"model": rates}}}
        budget = RunBudget({"maxCostNanoUsd": 18_014_398_511}, pricing)
        rates["inputNanoUsdPerMillion"] = 0
        budget = restore(budget)
        self.assertEqual(reserve(budget, input_items=["ab"]), ModelDecision("ready", 3))
        self.assertIsNone(budget.settle_model("attempt", RunUsage("model", 2, 2, 1, 1)))
        self.assertEqual(budget.own_charges, {"chargedTokens": 4, "chargedCostNanoUsd": 9_007_199_256})

    def test_reservation_uses_highest_input_rate_and_rounds_total_once(self):
        rates = {"inputNanoUsdPerMillion": 1, "outputNanoUsdPerMillion": 333_333,
                 "cachedInputNanoUsdPerMillion": 333_334}
        pricing = {"schemaVersion": 1, "providers": {"provider": {"model": rates}}}
        budget = RunBudget({"maxCostNanoUsd": 1}, pricing)
        self.assertEqual(reserve(budget), ModelDecision("ready", 2))
        budget.settle_model("attempt", RunUsage("model", 1, 2, cachedInputTokens=1))
        self.assertEqual(budget.own_charges["chargedCostNanoUsd"], 1)

    def test_missing_prices_fall_back_to_tokens_and_keep_unknown_cost(self):
        budget = RunBudget({"maxTokens": 5, "maxCostNanoUsd": 1}, EMPTY_PRICING)
        self.assertEqual(reserve(budget), ModelDecision("ready", 4))
        budget.settle_model("attempt", RunUsage("model", 1, 1))
        budget = restore(budget)
        self.assertTrue(budget.cost_coverage_incomplete)
        self.assertEqual(budget.known_charges, {"chargedTokens": 2})
        self.assertEqual(reserve(budget, "next"), ModelDecision("ready", 2))
        cost_only = RunBudget({"maxCostNanoUsd": 1}, EMPTY_PRICING)
        self.assertEqual(reserve(cost_only).status, "budget_exhausted")

    def test_ineligible_routes_and_minimum_exhaust_without_approval(self):
        for options in ({"enforces_output_cap": False}, {"framing_tokens": None},
                        {"provider_output_limit": 1}, {"input_items": ["\ud800"]}):
            with self.subTest(options=options):
                budget = RunBudget({"maxTokens": 2}, EMPTY_PRICING, ceiling={"maxTokens": 100},
                                   min_output_tokens=2, on_exhausted="pending")
                self.assertEqual(reserve(budget, **options), ModelDecision("budget_exhausted"))
        budget = RunBudget({"maxTokens": 2}, EMPTY_PRICING, min_output_tokens=2)
        self.assertEqual(reserve(budget), ModelDecision("budget_exhausted"))

    def test_length_stops_only_if_budget_clipped(self):
        for mode in ("fail", "pending"):
            for cap, outcome in ((4, None), (5, "budget_exhausted")):
                with self.subTest(mode=mode, cap=cap):
                    budget = RunBudget({"maxTokens": 5}, EMPTY_PRICING, on_exhausted=mode,
                                       ceiling={"maxTokens": 100})
                    self.assertEqual(reserve(budget, provider_output_limit=cap).max_output_tokens, 4)
                    self.assertEqual(budget.settle_model("attempt", RunUsage("model", 1, 4), length=True), outcome)
                    self.assertEqual(budget.known_charges["chargedTokens"], 5)
                    if outcome:
                        self.assertEqual(reserve(restore(budget), "next"), ModelDecision("budget_exhausted"))

    def test_unknown_usage_consumes_persisted_reservation_once(self):
        rates = {"inputNanoUsdPerMillion": 1_000_000, "outputNanoUsdPerMillion": 2_000_000}
        pricing = {"schemaVersion": 1, "providers": {"provider": {"model": rates}}}
        budget = RunBudget({"maxTokens": 8, "maxCostNanoUsd": 20}, pricing)
        self.assertEqual(reserve(budget, provider_output_limit=3).status, "ready")
        budget = restore(budget)
        budget.settle_model("attempt", None)
        budget.settle_model("attempt", RunUsage("model", 0, 0))
        self.assertEqual(budget.known_charges, {"chargedTokens": 4, "chargedCostNanoUsd": 7})
        with self.assertRaises(ValueError):
            reserve(budget)
        self.assertEqual(reserve(budget, "retry"), ModelDecision("ready", 3))

    def test_overrun_persists_actual_usage_and_blocks_later_calls(self):
        budget = RunBudget({"maxTokens": 100}, EMPTY_PRICING)
        reserve(budget, provider_output_limit=3)
        budget.settle_model("attempt", RunUsage("model", 2, 1))
        self.assertEqual(budget.to_dict()["overruns"]["attempt"]["inputTokens"], 2)
        self.assertEqual(budget.known_charges["chargedTokens"], 3)
        self.assertEqual(reserve(restore(budget), "next").status, "budget_exhausted")

    def test_approval_increases_absolute_limit_and_advances_generation(self):
        budget = RunBudget({"maxTokens": 2}, EMPTY_PRICING, ceiling={"maxTokens": 15},
                           min_output_tokens=2, on_exhausted="pending")
        waiting = reserve(budget)
        self.assertEqual(waiting.status, "budget_pending")
        self.assertEqual(waiting.pending["minimum"], {"maxTokens": 3})
        budget = restore(budget)
        self.assertEqual(reserve(budget, "next"), waiting)
        target = waiting.pending["id"]
        for invalid in ({}, {"maxTokens": 1}, {"maxTokens": 2}, {"maxTokens": 16},
                        {"maxTokens": 3, "maxCostNanoUsd": 1}):
            with self.assertRaises(ValueError):
                budget.resolve_budget(target, "approve", arguments=invalid)
        budget.resolve_budget(target, "approve", arguments={"maxTokens": 3})
        with self.assertRaises(ValueError):
            restore(budget).resolve_budget(target, "approve", arguments={"maxTokens": 4})
        self.assertEqual(reserve(budget), ModelDecision("ready", 2))
        budget.settle_model("attempt", RunUsage("model", 1, 2))
        next_wait = reserve(restore(budget), "later")
        self.assertEqual(next_wait.status, "budget_pending")
        self.assertNotEqual(next_wait.pending["id"], target)
        self.assertEqual(next_wait.pending["minimum"], {"maxTokens": 6})

    def test_rejection_and_errors_recheck_with_context_without_reopening_pending(self):
        for decision, code, message in (("reject", None, "Budget approval was rejected."),
                                        ("error", "expired", "Budget approval expired."),
                                        ("error", "failed", "Budget approval failed.")):
            with self.subTest(decision=decision, code=code):
                budget = RunBudget({"maxTokens": 32}, EMPTY_PRICING,
                                   ceiling={"maxTokens": 200}, on_exhausted="pending")
                waiting = reserve(budget, input_items=["x" * 32])
                context = budget.resolve_budget(waiting.pending["id"], decision, error_code=code)
                self.assertEqual(context, message)
                budget = restore(budget)
                self.assertEqual(reserve(budget, input_items=[context]).status, "ready")
                budget.settle_model("attempt", RunUsage("model", 0, 0))
                self.assertEqual(reserve(budget, "next", input_items=["x" * 32, context]).status,
                                 "budget_exhausted")

    def test_parallel_subtree_vector_wait_and_settlement_replay(self):
        budget = RunBudget({"maxTokens": 100}, EMPTY_PRICING, max_parallel=2)
        reserve(budget, provider_output_limit=24)
        budget.settle_model("attempt", RunUsage("model", 1, 24))
        self.assertEqual(budget.reserve_child("first"), {"maxTokens": 25})
        self.assertEqual(budget.reserve_child("second"), {"maxTokens": 25})
        self.assertEqual(budget.reserve_child("third"), "budget_exceeded")
        self.assertEqual(reserve(budget, "next", input_items=["x" * 25]).status, "wait_for_settlement")
        budget = restore(budget)
        budget.settle_child("first", {"chargedTokens": 20})
        budget.settle_child("second", None)
        budget = restore(budget)
        budget.settle_child("first", {"chargedTokens": 20})
        self.assertEqual(budget.reserve_child("first"), "budget_exceeded")
        self.assertEqual(budget.known_charges, {"chargedTokens": 70})
        self.assertEqual(budget.own_charges, {"chargedTokens": 25})
        self.assertEqual(reserve(budget, "next", input_items=[]), ModelDecision("ready", 30))

    def test_child_allocation_is_atomic_across_dimensions(self):
        budget = RunBudget({"maxTokens": 100, "maxCostNanoUsd": 3}, EMPTY_PRICING, max_parallel=1)
        pending_ids = ["a", "b", "c", "d"]
        with ThreadPoolExecutor(max_workers=4) as pool:
            shares = list(pool.map(budget.reserve_child, pending_ids))
        self.assertEqual(shares.count({"maxTokens": 50, "maxCostNanoUsd": 1}), 1)
        self.assertEqual(shares.count("budget_exceeded"), 3)
        budget.settle_child(pending_ids[shares.index({"maxTokens": 50, "maxCostNanoUsd": 1})],
                            {"chargedTokens": 2, "chargedCostNanoUsd": 0})
        self.assertEqual(budget.known_charges, {"chargedTokens": 2, "chargedCostNanoUsd": 0})
        tiny = RunBudget({"maxTokens": 100, "maxCostNanoUsd": 1}, EMPTY_PRICING, max_parallel=1)
        self.assertEqual(tiny.reserve_child("first"), "budget_exceeded")
