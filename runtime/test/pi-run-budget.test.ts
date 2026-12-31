import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { createAssistantMessageEventStream, type AssistantMessage, type Context, type Model } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { createRegistry, Harness, MemoryStorage } from "@earendil-works/pi-durable";
import { PiRunBudget, type PiRunBudgetSnapshot, type PiRunBudgetStore } from "../src/pi-run-budget.js";
import { loadPricingSnapshot, type PricingRef } from "../src/run-budget-pricing.js";
import type { RunBudgetConfig } from "../src/run-budget.js";

class Checkpoints implements PiRunBudgetStore {
  private tail = Promise.resolve();
  failCommit = false;

  constructor(public bytes?: string) {}

  transact<T>(update: (state: PiRunBudgetSnapshot | undefined) =>
    { snapshot: PiRunBudgetSnapshot; result: T } | Promise<{ snapshot: PiRunBudgetSnapshot; result: T }>): Promise<T> {
    const commit = this.tail.then(async () => {
      const { snapshot, result } = await update(this.bytes ? JSON.parse(this.bytes) : undefined);
      if (this.failCommit) throw new Error("checkpoint write failed");
      this.bytes = JSON.stringify(snapshot);
      return result;
    });
    this.tail = commit.then(() => {}, () => {});
    return commit;
  }
}

const model: Model<"openai-completions"> = {
  id: "m", name: "m", provider: "p", api: "openai-completions", baseUrl: "http://unused.invalid",
  input: ["text"], reasoning: true, contextWindow: 1000, maxTokens: 100,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
};

function answer(stopReason: AssistantMessage["stopReason"] = "stop", usage?: Partial<AssistantMessage["usage"]>): AssistantMessage {
  return {
    role: "assistant", content: [{ type: "text", text: "answer" }], timestamp: 1,
    provider: model.provider, api: model.api, model: model.id, stopReason,
    usage: { input: 2, output: 3, cacheRead: 0, cacheWrite: 0, totalTokens: 5,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 }, ...usage },
  };
}

async function admit(t: TestContext, config: RunBudgetConfig) {
  const dir = await mkdtemp(join(tmpdir(), "vela-pi-budget-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const bytes = '{"providers":{"p":{"m":{"cachedInputNanoUsdPerMillion":1000000,"inputNanoUsdPerMillion":2000000,"outputNanoUsdPerMillion":3000000}}},"schemaVersion":1}';
  const hash = createHash("sha256").update(bytes).digest("hex");
  const pricing = { version: "p-1", digest: `sha256:${hash}` };
  const path = join(dir, "pricing", pricing.version, `sha256-${hash}`);
  await mkdir(path, { recursive: true });
  await writeFile(join(path, "table.json"), bytes);
  const store = new Checkpoints();
  const gate = new PiRunBudget(store);
  const load = async (ref: PricingRef) => {
    const snapshot = await loadPricingSnapshot(ref, { configDir: dir });
    return snapshot.ok ? snapshot.table : undefined;
  };
  assert.deepEqual(await gate.admit({ ...config, pricing }, load), { replayed: false, pricing });
  return { gate, store, pricing, dir, load };
}

type Turn = Parameters<PiRunBudget["runTurn"]>[0];
type Prepared = NonNullable<ReturnType<Turn["prepare"]>>;

function turn(callId: string, text: string, invoke: Prepared["invoke"], toolSchemas: string[] = []): Turn {
  return {
    callId, model, context: { messages: [{ role: "user", content: text, timestamp: 0 }] },
    prepare: (context: Context) => ({
      messages: context.messages.map(({ content }) => String(content)), toolSchemas,
      bounds: { maxOutputTokens: 100, messageFramingTokens: 2, toolSchemaOverheadTokens: toolSchemas.length },
      invoke,
    }),
  };
}

test("streams Pi events and settles cached input, cache writes and reasoning before replay", async (t) => {
  const { gate, store, dir, pricing, load } = await admit(t, { maxTokens: 36, maxCostNanoUsd: 100 });
  let calls = 0;
  const partials: string[] = [];
  const schema = '{"type":"object"}';
  const request = turn("a", "你", (options) => {
    calls++;
    assert.equal(JSON.parse(store.bytes!).active.id, "a");
    assert.deepEqual(options, { maxTokens: 36 - 3 - 2 - 1 - Buffer.byteLength(schema), maxRetries: 0 });
    const stream = createAssistantMessageEventStream();
    const message = answer("stop", { input: 3, cacheRead: 2, cacheWrite: 1, output: 4, reasoning: 2, totalTokens: 10 });
    stream.push({ type: "start", partial: message });
    stream.push({ type: "done", reason: "stop", message });
    return stream;
  }, [schema]);
  request.onEvent = ({ type }) => partials.push(type);
  const result = await gate.runTurn(request);
  assert.equal(result.status, "completed");
  assert.deepEqual(partials, ["start"]);
  await rm(dir, { recursive: true, force: true });
  const restarted = new PiRunBudget(new Checkpoints(store.bytes));
  assert.deepEqual(await restarted.admit({ maxTokens: 1, pricing: { ...pricing, version: "p-2" } }, load), { replayed: true, pricing });
  assert.deepEqual(await restarted.runTurn(request), result);
  const state = await restarted.inspect();
  assert.equal(state.limits.maxTokens, 36);
  assert.deepEqual(state.charged, { tokens: 10n, knownCostNanoUsd: 22n, costCoverageIncomplete: false });
  assert.equal(calls, 1);
  await assert.rejects(new PiRunBudget(new Checkpoints()).admit({ maxTokens: 36, pricing }, load), /budget pricing snapshot unavailable/);
});

test("Pi Harness commits a submission-scoped budget document", async (t) => {
  const { pricing, load } = await admit(t, { maxTokens: 10 });
  const harness = await Harness.open(new MemoryStorage(), { models: createModels(), registry: createRegistry() }, ctx);
  t.after(() => harness.close(ctx));
  const gate = PiRunBudget.forSubmission(harness, 1, ctx);
  await gate.admit({ maxTokens: 10, pricing }, load);
  await gate.runTurn(turn("a", "hi", () => answer()));
  assert.equal((await PiRunBudget.forSubmission(harness, 1, ctx).inspect()).charged.tokens, 5n);
  await assert.rejects(PiRunBudget.forSubmission(harness, 2, ctx).inspect(), /has not been admitted/);
});

test("D5 blocks missing quotes in cost-only mode and warns once in dual-limit mode", async (t) => {
  const costOnly = await admit(t, { maxCostNanoUsd: 100 });
  const dual = await admit(t, { maxCostNanoUsd: 100, maxTokens: 12 });
  const warn = t.mock.method(console, "warn", () => {});
  const invoke = t.mock.fn(() => answer());
  const request = { ...turn("a", "hi", invoke), model: { ...model, id: "unpriced" } };
  assert.deepEqual(await costOnly.gate.runTurn(request), { status: "unanswered", reason: "pricing_unavailable", firstExhaustion: false });
  assert.equal(invoke.mock.callCount(), 0);
  assert.equal((await dual.gate.runTurn(request)).status, "completed");
  assert.equal((await dual.gate.runTurn({ ...request, callId: "b" })).status, "completed");
  assert.equal(invoke.mock.callCount(), 2);
  assert.equal(warn.mock.callCount(), 1);
  assert.equal((await dual.gate.inspect()).charged.costCoverageIncomplete, true);
});

test("a durable wait resumes the same turn after absolute approval and opens a new generation", async (t) => {
  const { gate, store } = await admit(t, { maxTokens: 12, ceiling: { maxTokens: 24 }, onExhausted: "pending" });
  await gate.runTurn(turn("seed", "你好", () => answer()));
  const invoke = t.mock.fn(async ({ maxTokens }: { maxTokens: number }) => {
    assert.equal(maxTokens, 3);
    return answer();
  });
  const request = turn("resume", "123456", invoke);
  const wait = await gate.runTurn(request);
  assert.equal(wait.status, "budget_pending");
  assert.equal(wait.firstExhaustion, true);
  assert.equal(invoke.mock.callCount(), 0);
  const restarted = new PiRunBudget(new Checkpoints(store.bytes));
  assert.deepEqual((await restarted.inspect()).pending, wait.pending);
  assert.deepEqual(await restarted.runTurn(request), { ...wait, firstExhaustion: false });
  assert.deepEqual(wait.pending.arguments, {
    dimensions: ["tokens"], limit: { maxTokens: 12 }, ceiling: { maxTokens: 24 }, minimum: { maxTokens: 14 },
  });
  const approval = { kind: "approve", target: wait.pending.id, idempotencyKey: "key", payload: { arguments: { maxTokens: 16 } } } as const;
  assert.deepEqual(await restarted.resolveInput({ ...approval, payload: { arguments: { maxTokens: 13 } } }), { status: 400 });
  const receipt = await restarted.resolveInput(approval);
  assert.equal(receipt.status, 202);
  assert.equal(receipt.resumeCallId, request.callId);
  assert.deepEqual(await restarted.resolveInput(approval), receipt);
  assert.deepEqual(await restarted.resolveInput({ ...approval, idempotencyKey: "other" }), { status: 409 });
  assert.deepEqual(await restarted.resolveInput({ ...approval, payload: { arguments: { maxTokens: 17 } } }), { status: 409 });
  assert.equal((await restarted.runTurn(request)).status, "completed");
  assert.equal((await restarted.inspect()).charged.tokens, 10n);
  const next = await restarted.runTurn({ ...request, callId: "next" });
  assert.equal(next.status, "budget_pending");
  assert.notEqual(next.pending.id, wait.pending.id);
});

test("reject and error resume with neutral messages included in the next preflight", async (t) => {
  for (const [decision, message] of [
    [{ kind: "reject", payload: { reason: "private" } }, "Budget approval was rejected."],
    [{ kind: "error", payload: { code: "expired", message: "private" } }, "Budget approval expired."],
    [{ kind: "error", payload: { code: "other", message: "private" } }, "Budget approval failed."],
  ] as const) {
    const { gate, store } = await admit(t, { maxTokens: 4, ceiling: { maxTokens: 50 }, onExhausted: "pending" });
    const invoke = t.mock.fn(() => answer());
    const request = turn("a", "hi", invoke);
    const wait = await gate.runTurn(request);
    assert.equal(wait.status, "budget_pending");
    assert.equal((await gate.resolveInput({ ...decision, target: wait.pending.id, idempotencyKey: "decision" })).status, 202);
    const prepare = request.prepare;
    request.prepare = (context) => {
      assert.equal(context.messages.at(-1)?.content, message);
      return prepare(context);
    };
    const restarted = new PiRunBudget(new Checkpoints(store.bytes));
    assert.deepEqual(await restarted.runTurn(request), { status: "unanswered", reason: "budget_exhausted", firstExhaustion: false });
    assert.equal(invoke.mock.callCount(), 0);
  }
});

test("interrupted usage is charged and an uncommitted outcome recovers once at full reservation", async (t) => {
  const { gate, store } = await admit(t, { maxTokens: 18 });
  const cut = turn("cut", "hi", () => {
    const stream = createAssistantMessageEventStream();
    stream.push({ type: "error", reason: "aborted", error: answer("aborted") });
    return stream;
  });
  assert.equal((await gate.runTurn(cut)).status, "interrupted");
  assert.equal((await gate.inspect()).charged.tokens, 5n);
  const broken = turn("lost", "hi", () => {
    store.failCommit = true;
    throw new Error("provider connection closed");
  });
  await assert.rejects(gate.runTurn(broken), /checkpoint write failed/);
  const restarted = new PiRunBudget(new Checkpoints(store.bytes));
  assert.deepEqual(await restarted.runTurn(broken), { status: "in_flight" });
  assert.equal((await restarted.recoverTurn("lost"))?.status, "interrupted");
  assert.equal((await restarted.recoverTurn("lost"))?.status, "interrupted");
  assert.equal((await restarted.runTurn(broken)).status, "interrupted");
  assert.equal((await restarted.inspect()).charged.tokens, 18n);
});

test("budget clipping followed by length ends the run, while an unverified route sends nothing", async (t) => {
  const clipped = await admit(t, { maxTokens: 7, onExhausted: "pending", ceiling: { maxTokens: 20 } });
  const request = turn("clipped", "hi", () => answer("length"));
  assert.deepEqual(await clipped.gate.runTurn(request), { status: "unanswered", reason: "budget_exhausted", firstExhaustion: true });
  assert.equal((await clipped.gate.inspect()).pending, undefined);
  assert.deepEqual(await clipped.gate.runTurn(request), { status: "unanswered", reason: "budget_exhausted", firstExhaustion: false });
  const unverified = await admit(t, { maxTokens: 100 });
  const invoke = t.mock.fn(() => answer());
  assert.equal((await unverified.gate.runTurn({ ...turn("unverified", "hi", invoke), prepare: () => undefined })).status, "unanswered");
  assert.equal(invoke.mock.callCount(), 0);
});

test("reservation must commit before invocation and a normal answer can spend the last token", async (t) => {
  const { gate, store } = await admit(t, { maxTokens: 7 });
  const invoke = t.mock.fn(() => answer("stop", { input: 4, totalTokens: 7 }));
  const request = turn("a", "hi", invoke);
  store.failCommit = true;
  await assert.rejects(gate.runTurn(request), /checkpoint write failed/);
  assert.equal(invoke.mock.callCount(), 0);
  store.failCommit = false;
  assert.equal((await gate.runTurn(request)).status, "completed");
  assert.equal((await gate.inspect()).charged.tokens, 7n);
  assert.deepEqual(await gate.runTurn({ ...request, callId: "b" }),
    { status: "unanswered", reason: "budget_exhausted", firstExhaustion: true });
  assert.equal(invoke.mock.callCount(), 1);
});
