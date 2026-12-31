import assert from "node:assert/strict";
import { test } from "node:test";
import { RunBudget, type ModelBudgetRequest, type RunBudgetConfig } from "../src/run-budget.js";
import type { PricingRates } from "../src/run-budget-pricing.js";

const ref = { version: "p-1", digest: `sha256:${"0".repeat(64)}` };
const unitPrice = { inputNanoUsdPerMillion: 1_000_000, outputNanoUsdPerMillion: 1_000_000 };
function budget(config: RunBudgetConfig, price: PricingRates = unitPrice) {
  return RunBudget.create(config, { ref, table: { schemaVersion: 1, providers: { p: { m: price } } } });
}
function request(callId: string, text = "", cap = 100): ModelBudgetRequest {
  return { callId, pendingId: `pending-${callId}`, provider: "p", model: "m", messages: [text], toolSchemas: [],
    bounds: { messageFramingTokens: 0, toolSchemaOverheadTokens: 0, maxOutputTokens: cap } };
}
const allowed = (maxOutputTokens: number, missingPriceWarning = false) =>
  ({ status: "allowed", maxOutputTokens, missingPriceWarning });
const exhausted = (firstExhaustion = true) => ({ status: "budget_exhausted", firstExhaustion });
const reserved = (amount: number) => ({ status: "reserved", reservation: { maxTokens: amount, maxCostNanoUsd: amount } });

test("UTF-8 and framing reserve at the highest input rate, then actual cache and reasoning settle once", () => {
  const run = budget({ maxCostNanoUsd: 8 }, {
    inputNanoUsdPerMillion: 333_333, cachedInputNanoUsdPerMillion: 700_001, outputNanoUsdPerMillion: 666_667,
  });
  assert.deepEqual(run.reserveModel({ ...request("a", "你"), toolSchemas: ["{}"],
    bounds: { messageFramingTokens: 2, toolSchemaOverheadTokens: 1, maxOutputTokens: 100 } }), allowed(3));
  assert.deepEqual(run.settleModel("a", { kind: "usage", finishReason: "stop",
    usage: { inputTokens: 3, cachedInputTokens: 2, outputTokens: 3, reasoningTokens: 2 } }), { status: "settled" });
  assert.deepEqual(run.charged, { tokens: 6n, knownCostNanoUsd: 4n, costCoverageIncomplete: false });
  assert.deepEqual(run.reserveModel(request("b")), allowed(5));
});

test("missing price gates on tokens, warns once across restore, and rejects cost-only", () => {
  const missing = (id: string) => ({ ...request(id), model: "missing" });
  const run = budget({ maxTokens: 7, maxCostNanoUsd: 1 });
  assert.deepEqual(run.reserveModel(missing("a")), allowed(7, true));
  const restored = RunBudget.restore(run.serialize());
  restored.settleModel("a", { kind: "usage", usage: { inputTokens: 0, outputTokens: 2 } });
  assert.deepEqual(restored.charged, { tokens: 2n, knownCostNanoUsd: 0n, costCoverageIncomplete: true });
  assert.deepEqual(restored.reserveModel(missing("b")), allowed(5));
  assert.deepEqual(budget({ maxCostNanoUsd: 1 }).reserveModel(missing("a")), exhausted());
});

test("minimum output, unverifiable routes and a fixed ceiling can all block the first request", () => {
  assert.deepEqual(budget({ maxTokens: 5, minOutputTokens: 2 }).reserveModel(request("a", "abcd")), exhausted());
  const config = { maxTokens: 1, ceiling: { maxTokens: 2 }, onExhausted: "pending" } as const;
  assert.deepEqual(budget(config).reserveModel(request("a", "你好")), exhausted());
  assert.deepEqual(budget(config).reserveModel({ ...request("a"), bounds: undefined }), exhausted());
});

test("only budget clipping turns length into exhausted and authoritative overruns are charged", () => {
  for (const onExhausted of ["fail", "pending"] as const) {
    const run = budget({ maxTokens: 4, ceiling: { maxTokens: 10 }, onExhausted });
    const outcome = { kind: "usage", finishReason: "length", usage: { inputTokens: 1, outputTokens: 3 } } as const;
    assert.deepEqual(run.reserveModel(request("a", "x", 3)), allowed(3));
    assert.deepEqual(run.settleModel("a", { kind: "not_executed" }), { status: "settled" });
    assert.deepEqual(run.reserveModel(request("b", "x", 3)), allowed(3));
    assert.deepEqual(run.settleModel("b", { ...outcome, usage: { inputTokens: 1, outputTokens: 1 } }), { status: "settled" });
    assert.deepEqual(run.reserveModel(request("c", "x")), allowed(1));
    assert.deepEqual(run.settleModel("c", { ...outcome, usage: { inputTokens: 1, outputTokens: 1 } }),
      { ...exhausted(), exceededBounds: false });
    assert.equal(run.pending, undefined);
    assert.deepEqual(run.reserveModel(request("d")), exhausted(false));
  }
  const run = budget({ maxTokens: 100 });
  run.reserveModel(request("a", "x", 5));
  assert.deepEqual(run.settleModel("a", { kind: "usage", usage: { inputTokens: 2, outputTokens: 1 } }),
    { ...exhausted(), exceededBounds: true });
  assert.equal(run.charged.tokens, 3n);
  const restored = RunBudget.restore(run.serialize());
  assert.deepEqual(restored.boundViolation, { callId: "a", usage: { inputTokens: 2, outputTokens: 1 } });
  assert.deepEqual(restored.reserveModel(request("b")), exhausted(false));
});

test("cost clipping stays exact when the price product exceeds the safe integer range", () => {
  const rate = Number.MAX_SAFE_INTEGER;
  const run = budget({ maxCostNanoUsd: rate - 1 }, { ...unitPrice, outputNanoUsdPerMillion: rate });
  assert.deepEqual(run.reserveModel(request("a", "", 1_000_000)), allowed(999_999));
});

test("recovery charges unknown model usage in full and retry identities cannot be reused", () => {
  const run = budget({ maxTokens: 10, maxCostNanoUsd: 10 });
  assert.deepEqual(run.reserveModel(request("a", "ab", 3)), allowed(3));
  const restored = RunBudget.restore(run.serialize());
  assert.deepEqual(restored.pricingRef, ref);
  assert.deepEqual(restored.reserveModel(request("a")), { status: "duplicate_call" });
  restored.settleModel("a", { kind: "unknown" });
  assert.deepEqual(restored.settleModel("a", { kind: "unknown" }), { status: "ignored" });
  assert.deepEqual(restored.charged, { tokens: 5n, knownCostNanoUsd: 5n, costCoverageIncomplete: false });
  assert.deepEqual(restored.reserveModel(request("retry", "ab")), allowed(3));
});

test("absolute approvals advance generation once and preserve the pending across restore", () => {
  const run = budget({ maxTokens: 4, maxCostNanoUsd: 5, ceiling: { maxTokens: 15, maxCostNanoUsd: 20 }, onExhausted: "pending" });
  const first = run.reserveModel(request("a", "hello"));
  assert.deepEqual(first, { status: "budget_pending", firstExhaustion: true, pending: {
    id: "pending-a", current: { maxTokens: 4, maxCostNanoUsd: 5 }, ceiling: { maxTokens: 15, maxCostNanoUsd: 20 },
    minimum: { maxTokens: 6, maxCostNanoUsd: 6 },
  } });
  const restored = RunBudget.restore(run.serialize());
  assert.deepEqual(restored.reserveModel(request("b")), { ...first, firstExhaustion: false });
  for (const args of [{}, { maxTokens: 6 }, { maxTokens: 16, maxCostNanoUsd: 6 }, { maxTokens: 5, maxCostNanoUsd: 7 }]) {
    assert.equal(restored.resolvePending("pending-a", { kind: "approve", arguments: args }), false);
  }
  const approval = { kind: "approve", arguments: { maxTokens: 6, maxCostNanoUsd: 6 } } as const;
  assert.deepEqual(restored.resolvePending("pending-a", approval), {});
  assert.equal(restored.resolvePending("pending-a", approval), false);
  assert.equal(restored.generation, 1);
  assert.deepEqual(restored.reserveModel(request("a", "hello")), allowed(1));
  assert.deepEqual(restored.settleModel("a", { kind: "usage", usage: { inputTokens: 5, outputTokens: 1 } }), { status: "settled" });
  assert.equal(restored.reserveModel(request("b")).status, "budget_pending");
  assert.equal(restored.pending?.id, "pending-b");
});

test("reject, expiry and other errors resume once and a retry exhausts the same generation", () => {
  for (const [decision, message] of [
    [{ kind: "reject" }, "Budget approval was rejected."],
    [{ kind: "error", code: "expired" }, "Budget approval expired."],
    [{ kind: "error", code: "other" }, "Budget approval failed."],
  ] as const) {
    const run = budget({ maxTokens: 4, ceiling: { maxTokens: 20 }, onExhausted: "pending" });
    run.reserveModel(request("a", "hello"));
    assert.deepEqual(run.resolvePending("pending-a", decision), { message });
    const restored = RunBudget.restore(run.serialize());
    assert.equal(restored.generation, 0);
    assert.equal(restored.resolvePending("pending-a", decision), false);
    assert.deepEqual(restored.reserveModel(request("a", "hello")), exhausted(false));
  }
});

test("100/25 with two children waits for settlements and releases the returned difference once", () => {
  const run = budget({ maxTokens: 100, maxCostNanoUsd: 100, maxParallel: 2 });
  run.reserveModel(request("seed", "", 25));
  run.settleModel("seed", { kind: "unknown" });
  assert.deepEqual(run.reserveChild("first"), reserved(25));
  assert.deepEqual(run.reserveChild("__proto__"), reserved(25));
  assert.deepEqual(run.reserveChild("third"), { status: "budget_exceeded" });
  assert.deepEqual(run.reserveModel(request("a", "x".repeat(25))), { status: "wait_for_settlement" });
  const restored = RunBudget.restore(run.serialize());
  const settlement = { chargedTokens: 20, chargedCostNanoUsd: 20 };
  assert.equal(restored.settleChild("first", settlement), true);
  assert.equal(restored.settleChild("__proto__"), true);
  assert.equal(restored.settleChild("first", settlement), false);
  assert.equal(restored.ownCharge.tokens, 25n);
  assert.equal(restored.charged.tokens, 70n);
  assert.deepEqual(restored.reserveModel(request("a")), allowed(30));
  assert.deepEqual(budget({ maxTokens: 100, maxCostNanoUsd: 2, maxParallel: 2 }).reserveChild("zero"),
    { status: "budget_exceeded" });
});
