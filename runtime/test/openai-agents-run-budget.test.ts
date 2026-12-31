import type { ModelRequest } from "@openai/agents";
import assert from "node:assert/strict";
import { test } from "node:test";
import { OpenAIAgentsRunBudget } from "../src/openai-agents-run-budget.js";
import type { PricingTable } from "../src/run-budget-pricing.js";
import type { ModelBudgetRequest, ModelOutcome, RunBudgetConfig } from "../src/run-budget.js";

const terminal = { status: "unanswered", reason: "budget_exhausted" };
const request: ModelRequest = {
  input: "你",
  modelSettings: { maxTokens: 100, temperature: 0 },
  tools: [],
  handoffs: [],
  outputType: "text",
  tracing: false,
};

function turn(callId: string, input = "你"): ModelBudgetRequest {
  return {
    callId,
    pendingId: `pending-${callId}`,
    provider: "openai",
    model: "text",
    messages: [input],
    toolSchemas: ["{}"],
    bounds: { messageFramingTokens: 2, toolSchemaOverheadTokens: 1, maxOutputTokens: 50 },
  };
}

const usage: ModelOutcome = {
  kind: "usage",
  usage: { inputTokens: 4, cachedInputTokens: 2, outputTokens: 3, reasoningTokens: 2 },
};

function pricingFixture() {
  const ref = { version: "p-1", digest: `sha256:${"1".repeat(64)}` };
  const table: PricingTable = {
    schemaVersion: 1,
    providers: { openai: { text: {
      cachedInputNanoUsdPerMillion: 500_000, inputNanoUsdPerMillion: 1_000_000, outputNanoUsdPerMillion: 2_000_000,
    } } },
  };
  return { ref, table };
}

async function fixture(config: RunBudgetConfig) {
  const pricing = pricingFixture();
  let snapshot = "";
  let writes = 0;
  let failNextSave = false;
  const resolutions: { pendingId: string; message?: string }[] = [];
  const save = async (next: string, resolution?: (typeof resolutions)[number]) => {
    if (failNextSave) {
      failNextSave = false;
      throw new Error("save failed");
    }
    snapshot = next;
    writes++;
    if (resolution) resolutions.push(resolution);
  };
  const gate = await OpenAIAgentsRunBudget.admit(config, pricing, save);
  const restore = (outcomes?: ReadonlyMap<string, ModelOutcome>) =>
    OpenAIAgentsRunBudget.restore(snapshot, save, outcomes);
  return {
    gate, restore, pricing, resolutions,
    failNextSave: () => { failNextSave = true; },
    writes: () => writes,
  };
}

test("clips a copy of every SDK request to the verified route, request, token and cost caps", async () => {
  const { gate } = await fixture({ maxTokens: 30, maxCostNanoUsd: 18 });
  const first = await gate.prepare(request, turn("a"));
  assert.equal(first.status, "allowed");
  assert.equal(first.maxOutputTokens, 5); // 8 input at 1 nanoUSD and 5 output at 2 nanoUSD.
  assert.deepEqual(first.request, { ...request, modelSettings: { maxTokens: 5, temperature: 0 } });
  assert.equal(request.modelSettings.maxTokens, 100);
  assert.deepEqual(await gate.settle("a", usage), { status: "settled" });
  assert.deepEqual(gate.view.charged, { tokens: 7n, knownCostNanoUsd: 9n, costCoverageIncomplete: false });
  const second = await gate.prepare(request, turn("b"));
  assert.equal(second.status, "budget_exhausted"); // 9 left, minimum request costs 10.
  assert.deepEqual(gate.view.terminal, terminal);

  const tokenGate = (await fixture({ maxTokens: 21 })).gate;
  const limited = { ...request, modelSettings: { maxTokens: 2 } };
  const capped = await tokenGate.prepare(limited, turn("a"));
  assert.equal(capped.status, "allowed");
  assert.equal(capped.request.modelSettings.maxTokens, 2);
  await tokenGate.settle("a", { kind: "not_executed" });
  const remaining = await tokenGate.prepare(request, turn("b"));
  assert.equal(remaining.status, "allowed");
  assert.equal(remaining.request.modelSettings.maxTokens, 13);

  const routeGate = (await fixture({ maxTokens: 100 })).gate;
  const routeLimited = await routeGate.prepare({ ...request, modelSettings: {} }, turn("a"));
  assert.equal(routeLimited.status, "allowed");
  assert.equal(routeLimited.request.modelSettings.maxTokens, 50);
});

test("missing prices fall back to tokens even when a cost limit is configured", async () => {
  for (const config of [{ maxTokens: 26, maxCostNanoUsd: 18 }, { maxTokens: 26 }]) {
    const { gate, restore } = await fixture(config);
    assert.equal((await gate.prepare(request, turn("priced"))).status, "allowed");
    await gate.settle("priced", usage);
    assert.deepEqual(gate.view.charged, { tokens: 7n, knownCostNanoUsd: 9n, costCoverageIncomplete: false });

    const unpriced = (callId: string) => ({ ...turn(callId), model: "missing" });
    const prepared = await gate.prepare(request, unpriced("unpriced"));
    assert.equal(prepared.status, "allowed");
    assert.equal(prepared.request.modelSettings.maxTokens, 11);
    assert.equal(prepared.missingPriceWarning, true);
    assert.equal(gate.view.charged.costCoverageIncomplete, true);
    assert.deepEqual(await gate.settle("unpriced", usage), { status: "settled" });

    const restored = await restore();
    assert.deepEqual(restored.view.charged, { tokens: 14n, knownCostNanoUsd: 9n, costCoverageIncomplete: true });
    const next = await restored.prepare(request, unpriced("next"));
    assert.equal(next.status, "allowed");
    assert.equal(next.request.modelSettings.maxTokens, 4);
    assert.equal(next.missingPriceWarning, false);
  }
});

test("missing prices block a cost-only run before any upstream request", async (t) => {
  const { gate, restore } = await fixture({ maxCostNanoUsd: 40 });
  const upstream = t.mock.fn((_request: ModelRequest) => {});
  const prepared = await gate.prepare(request, { ...turn("a"), model: "missing" });
  if (prepared.status === "allowed") upstream(prepared.request);
  const failure = { status: "failed", reason: "pricing_unavailable" };
  assert.deepEqual(prepared, failure);
  assert.equal(upstream.mock.callCount(), 0);
  const restored = await restore();
  assert.deepEqual(restored.view.terminal, failure);
  assert.deepEqual(await restored.prepare(request, turn("b")), failure);
});

test("admission pins the budget and pricing against changes to their source objects", async () => {
  const config = { maxTokens: 60, maxCostNanoUsd: 18 };
  const { gate, pricing, restore } = await fixture(config);
  const ref = { ...pricing.ref };
  config.maxCostNanoUsd = 100;
  pricing.ref.version = "p-2";
  pricing.table.providers.openai.text.outputNanoUsdPerMillion = 1_000_000;
  assert.deepEqual(gate.view.limits, { maxTokens: 60, maxCostNanoUsd: 18 });
  const resumed = await restore();
  assert.deepEqual(resumed.view.pricing, ref);
  const allowed = await resumed.prepare(request, turn("a"));
  assert.equal(allowed.status, "allowed");
  assert.equal(allowed.maxOutputTokens, 5);
});

test("a persisted budget wait accepts one absolute increase and resumes with prior usage charged", async () => {
  const { gate, restore, resolutions } = await fixture({
    maxTokens: 15, ceiling: { maxTokens: 50 }, minOutputTokens: 2, onExhausted: "pending",
  });
  assert.equal((await gate.prepare(request, turn("a"))).status, "allowed");
  await gate.settle("a", usage);
  const pending = await gate.prepare(request, turn("b"));
  assert.equal(pending.status, "budget_pending");
  assert.equal(pending.firstExhaustion, true);
  assert.deepEqual(pending.pending, {
    id: "pending-b", current: { maxTokens: 15 },
    ceiling: { maxTokens: 50 }, minimum: { maxTokens: 17 },
  });
  const restored = await restore();
  assert.deepEqual(await restored.prepare(request, turn("b")), { ...pending, firstExhaustion: false });
  assert.equal(await restored.resolvePending("pending-b", { kind: "approve", arguments: { maxTokens: 16 } }), false);
  const approval = { kind: "approve", arguments: { maxTokens: 25 } } as const;
  assert.deepEqual(await restored.resolvePending("pending-b", approval), { pendingId: "pending-b" });
  assert.equal(await restored.resolvePending("pending-b", approval), false);
  assert.deepEqual(resolutions, [{ pendingId: "pending-b" }]);
  const resumed = await restore();
  const allowed = await resumed.prepare(request, turn("b"));
  assert.equal(allowed.status, "allowed");
  assert.equal(allowed.request.modelSettings.maxTokens, 10);
  assert.equal(resumed.view.generation, 1);
});

test("rejection persists the synthetic message and a retry exhausts the same generation", async () => {
  const { gate, restore, resolutions } = await fixture({
    maxTokens: 8, ceiling: { maxTokens: 100 }, onExhausted: "pending",
  });
  assert.equal((await gate.prepare(request, turn("a"))).status, "budget_pending");
  const resolution = await gate.resolvePending("pending-a", { kind: "reject" });
  assert.deepEqual(resolution, { pendingId: "pending-a", message: "Budget approval was rejected." });
  assert.deepEqual(resolutions, [resolution]);
  const resumed = await restore();
  const next = { ...turn("a"), messages: ["你", resolution.message!] };
  assert.deepEqual(await resumed.prepare(request, next), { status: "budget_exhausted", firstExhaustion: false });
  assert.deepEqual(resumed.view.terminal, terminal);
  assert.equal(resumed.view.pending, undefined);
  assert.equal(resumed.view.generation, 0);
});

test("clipped length ends the run while a complete answer can use the last token", async () => {
  for (const finishReason of ["length", "stop"]) {
    const { gate } = await fixture({ maxTokens: 10, ceiling: { maxTokens: 30 }, onExhausted: "pending" });
    const allowed = await gate.prepare(request, turn("a"));
    assert.equal(allowed.status, "allowed");
    assert.equal(allowed.maxOutputTokens, 2);
    const settled = await gate.settle("a", { kind: "usage", usage: { inputTokens: 8, outputTokens: 2 }, finishReason });
    assert.equal(settled.status, finishReason === "length" ? "budget_exhausted" : "settled");
    assert.deepEqual(gate.view.terminal, finishReason === "length" ? terminal : undefined);
    assert.equal(gate.view.pending, undefined);
    assert.equal(gate.view.charged.tokens, 10n);
  }
});

test("recovery charges only unresolved calls and uses pricing from the persisted snapshot", async () => {
  const { gate, restore, pricing, writes } = await fixture({ maxTokens: 100, maxCostNanoUsd: 100 });
  const limited = { ...request, modelSettings: { maxTokens: 3 } };
  assert.equal((await gate.prepare(limited, turn("settled"))).status, "allowed");
  await gate.settle("settled", usage);
  assert.equal((await gate.prepare(limited, turn("unknown"))).status, "allowed");
  assert.equal((await gate.prepare(limited, turn("recorded"))).status, "allowed");
  pricing.table.providers = {};
  const outcomes = new Map([["settled", usage], ["recorded", usage]]);
  const restored = await restore(outcomes);
  assert.deepEqual(restored.view.pricing, pricing.ref);
  // Actual 7/9 twice, plus 8 input and 3 output reserved at a cost of 14.
  assert.deepEqual(restored.view.charged, { tokens: 25n, knownCostNanoUsd: 32n, costCoverageIncomplete: false });
  const before = writes();
  const again = await restore(outcomes);
  assert.deepEqual(await again.settle("settled", usage), { status: "ignored" });
  for (const id of ["settled", "unknown", "recorded"]) {
    assert.deepEqual(await again.prepare(limited, turn(id)), { status: "duplicate_call" });
  }
  assert.equal(writes(), before);
  assert.deepEqual(again.view.charged, restored.view.charged);
});

test("an unsupported route or a failed reservation save cannot release a request for dispatch", async () => {
  const { gate, failNextSave, writes } = await fixture({ maxTokens: 20 });
  failNextSave();
  await assert.rejects(gate.prepare(request, turn("a")), /save failed/);
  assert.equal(writes(), 1);
  const [first, duplicate] = await Promise.all([
    gate.prepare(request, turn("a")), gate.prepare(request, turn("a")),
  ]);
  assert.equal(first.status, "allowed");
  assert.equal(duplicate.status, "duplicate_call");
  assert.equal(writes(), 2);
  await gate.settle("a", { kind: "not_executed" });
  assert.equal((await gate.prepare(request, { ...turn("b"), bounds: undefined })).status, "budget_exhausted");
});
