import assert from "node:assert/strict";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { test } from "node:test";
import { assertAnswerContains, assertRunUsage, extractAnswerText } from "../lib/checks.mjs";
import { newAggregate, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import { answer, inputBound, pricing, prompt, provider, reference } from "../lib/run-budget-helper.mjs";
import { startRunBudgetAdapterFixture } from "../lib/run-budget-adapter.mjs";

const tokenLimit = (maxTokens) => ({ maxTokens });
const submitBody = (runBudget) => ({ requestId: unique("budget"), aggregateId: newAggregate("budget"), prompt,
  ...(runBudget ? { runBudget } : {}) });
const tool = (id, name, args) => ({ id, type: "function", function: { name, arguments: JSON.stringify(args) } });
const bash = (suffix) => ({ toolCalls: [tool("bash-" + suffix, "bash", { command: "printf ok" })] });
const children = { toolCalls: ["child-a", "child-b"].map((id) => tool(id, "call_agent", { agent: "analyst", prompt: id })) };
const shortUsage = { prompt_tokens: 8, completion_tokens: 2, total_tokens: 10 };
const approve = (maxTokens) => ({ arguments: tokenLimit(maxTokens) });
function expect(response, status) {
  assert.equal(response.status, status, response.text);
  return response.body;
}

async function budgetCases(t, target, features, testMode = false) {
  const { mock, profile } = target;
  const pendingMode = testMode || features.runBudget === "fail+pending";
  const P = profile.defaultCap;
  const original = pricing("p-1", 1, profile);
  const empty = pricing("p-2", 0, profile);
  const removeOriginal = await target.install(original);
  await target.install(empty);
  let start, submitted;
  const calls = () => mock.calls.slice(start);
  const launch = async (turns, limits, options = {}) => {
    start = mock.calls.length;
    mock.setScript(turns);
    submitted = submitBody(limits && { ...limits, ceiling: limits, minOutputTokens: 2, pricing: original.ref, ...options });
    return expect(await target.client.submit(submitted), 202).submissionId;
  };
  const done = async (id) => {
    const result = await target.client.waitForTerminal(id);
    assert.equal(result.status, "done", JSON.stringify(result));
    assertAnswerContains(result, answer);
    return result;
  };
  const exhaust = async (id) => {
    const result = await target.client.waitForTerminal(id);
    assert.partialDeepStrictEqual(result, { status: "unanswered", reason: "budget_exhausted" });
    assert.equal(extractAnswerText(result), "");
    const stream = await target.client.stream(id);
    assert.ok(stream.status === 200 && stream.ended);
    assert.partialDeepStrictEqual(stream.events.at(-1), { event: "progress", data: { submissionId: id, reason: "budget_exhausted" } });
    assert.ok(stream.events.every(({ data }) => !data.pendingInputs?.some(({ kind }) => kind === "budget")));
    return result;
  };
  const cap = (index, tokens = Infinity, cost = Infinity) => {
    const call = calls()[index];
    assert.ok(call, `missing provider call ${index + 1}`);
    const input = inputBound(call);
    const actual = call[profile.capField];
    assert.ok(Number.isSafeInteger(actual) && actual > 0);
    assert.equal(actual, Math.min(P, tokens - input, Math.floor((cost - 2 * input) / 3.5)));
    return input;
  };
  const waitBudget = async (id) => {
    const { pendingInputs, state } = await target.client.waitForPending(id);
    assert.ok(state === "interrupted" && pendingInputs.length === 1);
    const [pending] = pendingInputs;
    assert.equal(pending.kind, "budget");
    const frame = await target.client.waitForProgress(id, (event) => event.state === "interrupted" &&
      event.pendingInputs?.some((p) => p.id === pending.id));
    assert.deepEqual(frame.pendingInputs, pendingInputs);
    return pending;
  };
  const input = (id, body) => target.client.raw("POST", `/submissions/${id}/input`, { body });
  const decision = (target, kind, payload) => ({ idempotencyKey: unique("input"), target, kind, payload });
  let I1, I2;
  const loop = [bash("one"), {}];
  await t.test("tool loop, exact exhaustion, length and minimum output", async () => {
    await done(await launch(loop, tokenLimit(100_000)));
    assert.equal(calls().length, 2);
    [I1, I2] = [cap(0), cap(1)];
    const L = I2 + 17;
    await done(await launch(loop, tokenLimit(L)));
    assert.deepEqual([cap(0, L), cap(1, L - 12), calls().length], [I1, I2, 2]);
    const exact = { prompt_tokens: I1, completion_tokens: 6, total_tokens: I1 + 6 };
    await done(await launch([{ usage: exact }], tokenLimit(I1 + 6)));
    assert.equal(cap(0, I1 + 6), I1);
    await exhaust(await launch([{ ...bash("one"), usage: exact }], tokenLimit(I1 + 6)));
    assert.deepEqual([cap(0, I1 + 6), calls().length], [I1, 1]);
    const metric = await target.metric();
    for (const onExhausted of pendingMode ? ["fail", "pending"] : ["fail"]) {
      await exhaust(await launch([{ finish: "length", usage: exact }], tokenLimit(I1 + 6),
        { onExhausted, ceiling: tokenLimit(I1 + 100) }));
      assert.deepEqual([cap(0, I1 + 6), calls().length], [I1, 1]);
    }
    assert.equal(await target.metric(), metric + (pendingMode ? 2 : 1));
    await exhaust(await launch([], tokenLimit(I1 + 6), { minOutputTokens: 7 }));
    assert.equal(calls().length, 0);
  });
  await t.test("unenforceable route and disconnected attempt across restart", async () => {
    await target.route(false);
    try {
      assert.equal((await target.client.waitForTerminal(await launch([], tokenLimit(100_000)))).status, "unanswered");
      assert.equal(calls().length, 0);
    } finally { await target.route(true); }
    for (const extra of [0, 1]) {
      const L = 2 * I1 + P + 1 + extra;
      const disconnected = Promise.withResolvers();
      const id = await launch([() => { disconnected.resolve(); return { disconnect: true }; }, { usage: shortUsage }], tokenLimit(L));
      await disconnected.promise;
      await target.restart();
      await target.retry(id);
      const record = await (extra ? done(id) : exhaust(id));
      assert.equal(calls().length, 1 + extra);
      assert.equal(record.budgetCharge.chargedTokens, I1 + P + extra * 10);
      if (extra) cap(1, L - I1 - P);
    }
  });
  await t.test("cost boundary, pinned snapshot and missing pricing", async () => {
    const L = 26 + 2 * I2 + 18;
    await exhaust(await launch(loop, { maxCostNanoUsd: L - 1 }, { minOutputTokens: 5 }));
    assert.deepEqual([cap(0, Infinity, L - 1), calls().length], [I1, 1]);
    const received = Promise.withResolvers(), release = Promise.withResolvers();
    const id = await launch([async () => { received.resolve(); await release.promise; return bash("one"); }, {}],
      { maxCostNanoUsd: L }, { minOutputTokens: 5 });
    await received.promise;
    const replacement = pricing("p-3", 2, profile);
    try {
      if (pendingMode) assert.ok(["running", "waiting", "interrupted"].includes(expect(await target.client.status(id), 200).state));
      await target.install(replacement);
      await removeOriginal();
    } finally { release.resolve(); }
    const record = await done(id);
    assert.deepEqual([cap(0, Infinity, L), cap(1, Infinity, L - 26), calls().length], [I1, I2, 2]);
    assert.equal(record.budgetCharge.chargedCostNanoUsd, 52);
    assert.equal(expect(await target.client.submit(submitted), 202).submissionId, id);
    const fresh = { ...submitted, requestId: unique("budget"), aggregateId: newAggregate("budget") };
    assert.deepEqual(expect(await target.client.submit(fresh), 400), { error: "budget pricing snapshot unavailable" });
    assert.equal(calls().length, 2);
    mock.setScript([{}]);
    const readmitted = expect(await target.client.submit({ ...fresh, runBudget: {
      maxTokens: 100_000, ceiling: tokenLimit(100_000), pricing: replacement.ref,
    } }), 202);
    await done(readmitted.submissionId);
    assert.ok(readmitted.submissionId !== id && calls().length === 3);
    await target.install(original);
    const before = (await target.warnings()).length;
    const missing = await done(await launch([{}], { ...tokenLimit(I1 + 8), maxCostNanoUsd: 1 }, { pricing: empty.ref }));
    cap(0, I1 + 8);
    assert.deepEqual(missing.budgetCharge, { chargedTokens: 12, costCoverageIncomplete: true });
    assert.ok((await target.warnings()).slice(before).some((warning) => warning.event === "run_budget_pricing_unavailable" &&
      warning.provider === profile.provider && warning.model === profile.model));
    assert.equal((await target.client.waitForTerminal(await launch([], { maxCostNanoUsd: 1 },
      { pricing: empty.ref }))).status, "unanswered");
    assert.equal(calls().length, 0);
  });

  const ceiling = tokenLimit(100_000);
  const park = () => launch([bash("one"), { ...bash("two"), usage: shortUsage }], tokenLimit(12 + I2),
    { onExhausted: "pending", ceiling });
  await t.test("approval, restart, new generation, receipts and metrics", { skip: !pendingMode }, async (sub) => {
    const metric = await target.metric(), id = await park(), pending = await waitBudget(id), L = 12 + I2 + 2;
    assert.equal(await target.metric(), metric + 1);
    assert.deepEqual(pending.arguments, { current: tokenLimit(L - 2), ceiling, minimum: tokenLimit(L) });
    for (const amount of [L - 1, ceiling.maxTokens + 1]) {
      expect(await input(id, decision(pending.id, "approve", approve(amount))), 400);
      assert.deepEqual(await waitBudget(id), pending);
      assert.equal(calls().length, 1);
    }
    await sub.test("suspend and wake same durable run", { skip: features.suspend !== true }, async () => {
      assert.equal(expect(await target.client.raw("POST", "/prepare-sleep", { body: {} }), 200).state, "sleeping");
      await target.restart();
      assert.equal(expect(await target.client.raw("POST", "/wake", { body: {} }), 200).state, "ready");
      expect(await target.client.raw("GET", "/readyz"), 200);
      assert.deepEqual(await waitBudget(id), pending);
      assert.deepEqual([await target.metric(), calls().length], [metric + 1, 1]);
    });
    const body = decision(pending.id, "approve", approve(L));
    const receipt = expect(await input(id, body), 202);
    assert.ok(receipt.accepted && receipt.submissionId === id && receipt.inputId);
    const renewed = await waitBudget(id);
    assert.notEqual(renewed.id, pending.id);
    assert.deepEqual(renewed.arguments.current, tokenLimit(L));
    assert.ok(renewed.arguments.minimum.maxTokens > L);
    assert.equal(calls().length, 2);
    cap(1, L - 12);
    assert.equal(await target.metric(), metric + 2);
    assert.deepEqual(expect(await input(id, body), 202), receipt);
    expect(await input(id, { ...body, payload: approve(L + 1) }), 409);
    expect(await input(id, decision(pending.id, "approve", approve(L))), 409);
    expect(await input(id, decision("unknown", "approve", approve(L))), 404);
    expect(await input(id, decision(renewed.id, "result", { output: "ok" })), 400);
    assert.deepEqual(await waitBudget(id), renewed);
    assert.deepEqual([await target.metric(), calls().length], [metric + 2, 2]);
    expect(await input(id, decision(renewed.id, "reject", {})), 202);
    await exhaust(id);
  });
  await t.test("reject and both error classes keep one pending per generation", { skip: !pendingMode }, async () => {
    for (const [kind, payload] of [["reject", {}], ["error", { code: "expired", message: "expired" }],
      ["error", { code: "failed", message: "failed" }]]) {
      const metric = await target.metric(), id = await park(), pending = await waitBudget(id);
      const live = target.client.stream(id);
      expect(await input(id, decision(pending.id, kind, payload)), 202);
      const { events, ended } = await live;
      assert.ok(ended && events.at(-1).data.reason === "budget_exhausted");
      assert.ok(events.every(({ data }) => data.pendingInputs?.every((p) => p.kind !== "budget" || p.id === pending.id) ?? true));
      await exhaust(id);
      assert.deepEqual([calls().length, await target.metric()], [1, metric + 1]);
    }
  });
  await t.test("parallel reservations and idempotent result/error settlement", { skip: features.subagentCalls !== true }, async () => {
    async function settle(limit, expected) {
      const id = await launch([children, {}], limit, { maxParallel: 2 });
      const { pendingInputs } = await target.client.waitForPending(id, { count: 2 });
      const frame = await target.client.waitForProgress(id, (event) => event.pendingInputs?.length === 2);
      assert.deepEqual(frame.pendingInputs, pendingInputs);
      const [a, b] = children.toolCalls.map((call) => pendingInputs.find((p) => p.callId === call.id));
      assert.deepEqual([a.kind, b.kind], ["subagent_call", "subagent_call"]);
      if (limit) assert.deepEqual([a.budgetReservation, b.budgetReservation], [tokenLimit(expected), tokenLimit(expected)]);
      assert.equal(calls().length, 1);
      const result = decision(a.id, "result", { output: "child result", usage: [{
        model: profile.model, inputTokens: 60, outputTokens: 20,
      }], ...(limit ? { budgetSettlement: { chargedTokens: expected - 20 } } : {}) });
      const receipt = expect(await input(id, result), 202);
      assert.deepEqual(expect(await input(id, result), 202), receipt);
      expect(await input(id, { ...result, idempotencyKey: unique("duplicate") }), 409);
      expect(await input(id, decision(b.id, "error", { code: "cancelled", message: "child result",
        ...(limit ? { budgetSettlement: { chargedTokens: expected } } : {}) })), 202);
      return done(id);
    }
    await settle(undefined, 0);
    const I = inputBound(calls()[1]), q = I - 14;
    const record = await settle(tokenLimit(12 + 3 * q), q);
    cap(0, 12 + 3 * q);
    assert.deepEqual([cap(1, q + 20), calls().length], [I, 2]);
    assert.equal(record.budgetCharge.chargedTokens, 24);
  });
}

async function suite(t, target, fixture, testMode = false) {
  const { features } = expect(await target.client.raw("GET", "/capabilities"), 200);
  await t.test("unbudgeted answer and negotiated usage", async () => {
    target.mock.setScript([{ text: answer, usage: shortUsage }]);
    const id = expect(await target.client.submit(submitBody()), 202).submissionId;
    const record = await target.client.waitForTerminal(id);
    assert.equal(record.status, "done");
    if (target.external && !fixture) assert.ok(extractAnswerText(record));
    else assertAnswerContains(record, answer);
    if (features.runUsage === "final" || features.runUsage === "live+final") {
      assertRunUsage(record.usage);
      if (!target.external || fixture) assert.partialDeepStrictEqual(record.usage[0], { inputTokens: 8, outputTokens: 2 });
    }
  });
  assert.ok([undefined, false, "fail", "fail+pending"].includes(features.runBudget));
  if (testMode) assert.equal(features.runBudget, undefined);
  await t.test("budget capability", {
    skip: testMode || features.runBudget ? false : "target does not advertise runBudget",
  }, async (sub) => {
    assert.ok(fixture, "configure TCK_RUN_BUDGET_FIXTURE for a target that advertises runBudget");
    for (const method of ["install", "route", "retry", "restart", "warnings", "metric"]) {
      assert.equal(typeof target[method], "function", `missing fixture method ${method}`);
    }
    assert.ok(target.profile?.defaultCap > 6 && target.profile.capField && target.profile.provider && target.profile.model);
    await budgetCases(sub, target, features, testMode);
  });
}

test("run budget HTTP/SSE reference self-check", { timeout: 60_000 }, async (t) => {
  assert.equal(inputBound({ messages: [{ role: "user", content: prompt }] }), 39);
  await suite(t, await reference(t, await provider(t)), true);
});
for (const adapter of configuredTargets()) {
  test(`run budget — ${adapter}`, { timeout: 180_000 }, async (t) => {
    // A trusted fixture module supplies the profile, peer access and restart/telemetry controls.
    const modulePath = process.env.TCK_RUN_BUDGET_FIXTURE;
    if (modulePath) {
      const { start } = await import(pathToFileURL(resolve(modulePath)).href);
      const target = await start({ t, adapter, mock: await provider(t), startRuntime });
      t.after(() => target.stop());
      return suite(t, target, true);
    }
    if (!process.env.TCK_TARGET_URL?.trim() && process.env.TCK_RUN_BUDGET_VERIFY === "1") {
      const target = await startRunBudgetAdapterFixture({
        t, adapter, mock: await provider(t), startRuntime,
      });
      const caps = expect(await target.client.raw("GET", "/capabilities"), 200);
      assert.equal(caps.features.runBudget, undefined);
      const probeTable = pricing("probe", 1, target.profile);
      await target.install(probeTable);
      target.mock.setScript([{}]);
      const probe = await target.client.submit({
        requestId: unique("budget-probe"),
        aggregateId: newAggregate("budget-probe"),
        prompt,
        runBudget: { maxTokens: -1, pricing: probeTable.ref },
      });
      if (probe.status !== 400) {
        if (probe.status === 202) {
          await target.client.waitForTerminal(probe.body.submissionId).catch(() => {});
        }
        const required = (process.env.TCK_RUN_BUDGET_REQUIRED ?? "")
          .split(",").map((item) => item.trim()).filter(Boolean);
        if (required.includes(adapter)) {
          assert.fail(
            `adapter ${adapter} is listed in TCK_RUN_BUDGET_REQUIRED but test-mode run budget admission is unavailable (probe status ${probe.status})`,
          );
        }
        t.skip("target does not support test-mode run budget admission");
        return;
      }
      return suite(t, target, true, true);
    }
    const target = await startRuntime(adapter);
    t.after(() => target.stop());
    await suite(t, target, false);
  });
}
