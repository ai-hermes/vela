/**
 * TCK case group — per-request model selection (v2 §7.6 / #397).
 *
 * Capability-gated on `features.modelSelection`: when absent/false the group skips,
 * unless `TCK_MODEL_SELECTION_REQUIRED=1` is set, in which case absence fails.
 *
 * Cases: invalid shape 400, unavailable model 400, requestId dedup replays the original
 * submission without validating/comparing `model`, GET echoes the effective model, the
 * answer provider/model (when exposed) equals it, per-submission switching within one
 * conversation, `/input kind:"message"` created submissions inherit the target model,
 * and restart recovery keeps using the persisted model.
 *
 * Spawned targets use the mock OpenAI-compatible endpoint with one extra selectable model
 * configured for the runtime (`VELA_TEST_LLM_EXTRA_MODEL_ID` for the TS runtimes and
 * `VELA_LLM_AVAILABLE_MODELS` for the Python SDK); see tck/README.md for the env contract.
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
  assertPendingInputs,
} from "../lib/checks.mjs";
import { messagesText, newAggregate, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

const SUBTEST_OPTIONS = { timeout: 40000 };
const RESTART_OPTIONS = { timeout: 60000 };

function parseModelRef(value, label) {
  const separator = value.indexOf(":");
  if (separator <= 0 || separator === value.length - 1) {
    throw new Error(`${label} must be in provider:id form, got ${JSON.stringify(value)}`);
  }
  return { provider: value.slice(0, separator), id: value.slice(separator + 1) };
}

function envModelRef(name, fallback) {
  const raw = process.env[name]?.trim();
  if (!raw) return fallback === undefined ? undefined : parseModelRef(fallback, name);
  return parseModelRef(raw, name);
}

function assertModelError(response, expectedError, label) {
  assertErrorResponse(response, 400, label);
  assert.equal(
    response.body.error,
    expectedError,
    `${label}: expected error ${JSON.stringify(expectedError)}, got ${response.text.slice(0, 500)}`,
  );
  assert.equal(response.body.submissionId, undefined, `${label}: a rejected model must not create a submission`);
}

function answerModelCarriers(record) {
  const carriers = [];
  const entryModels = record?.answerEntry?.model;
  if (Array.isArray(entryModels)) {
    for (const message of entryModels) {
      if (message && typeof message === "object") {
        carriers.push({ provider: message.provider, model: message.model });
      }
    }
  }
  const answer = record?.answer;
  if (answer && typeof answer === "object" && !Array.isArray(answer)) {
    if (Object.hasOwn(answer, "provider") || Object.hasOwn(answer, "model")) {
      carriers.push({ provider: answer.provider, model: answer.model });
    }
  }
  return carriers;
}

function assertEffectiveModel(record, expected, label) {
  assert.deepEqual(record.model, expected, `${label}: GET model must equal the effective model`);
  for (const [index, carrier] of answerModelCarriers(record).entries()) {
    assert.equal(
      carrier.provider,
      expected.provider,
      `${label}: answer provider #${index} must equal the effective model provider`,
    );
    assert.equal(
      carrier.model,
      expected.id,
      `${label}: answer model #${index} must equal the effective model id`,
    );
  }
}

function assertModelCall(call, expected, label) {
  assert.ok(call, `${label}: missing mock model call`);
  assert.equal(
    call.body?.model,
    expected.id,
    `${label}: model request must use the effective model id`,
  );
}

function advertisesFollowUp(value) {
  return value === "followUp" || value === "steer+followUp";
}

async function runModelSelection(t, adapter) {
  const external = Boolean(process.env.TCK_TARGET_URL?.trim());
  const selectableModel = envModelRef(
    "TCK_MODEL_SELECTION_MODEL",
    external ? undefined : "openai-compatible:mock-model-a",
  );
  const defaultModel = envModelRef(
    "TCK_MODEL_SELECTION_DEFAULT",
    external ? undefined : "openai-compatible:mock-model",
  );
  const unavailableModel = envModelRef(
    "TCK_MODEL_SELECTION_UNAVAILABLE",
    "tck-unconfigured:missing-model",
  );
  const runtime = await startRuntime(adapter, {
    env: {
      VELA_DURABLE_PENDING: "1",
      VELA_APPROVAL_TOOLS: "bash",
      VELA_LLM_PROVIDER: "openai-compatible",
      ...(selectableModel
        ? {
            VELA_TEST_LLM_EXTRA_MODEL_ID: selectableModel.id,
            VELA_LLM_AVAILABLE_MODELS: selectableModel.id,
          }
        : {}),
    },
  });
  const { mock } = runtime;
  let client = runtime.client;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn, options = SUBTEST_OPTIONS) => t.test(name, options, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;

    if (features.modelSelection !== true) {
      if (process.env.TCK_MODEL_SELECTION_REQUIRED === "1") {
        assert.fail(
          `TCK_MODEL_SELECTION_REQUIRED=1 but ${expectedHarness} does not advertise features.modelSelection`,
        );
      }
      t.skip(
        `adapter does not advertise modelSelection (${JSON.stringify(features.modelSelection)})`,
      );
      return;
    }

    if (external && (!selectableModel || !defaultModel)) {
      const message =
        "external target requires TCK_MODEL_SELECTION_MODEL and TCK_MODEL_SELECTION_DEFAULT";
      if (process.env.TCK_MODEL_SELECTION_REQUIRED === "1") assert.fail(message);
      t.skip(message);
      return;
    }

    await sub("invalid model shape returns 400 invalid model", async () => {
      const invalidModels = [
        null,
        "openai-compatible:mock-model-a",
        7,
        [],
        {},
        { provider: "openai-compatible" },
        { id: "mock-model-a" },
        { provider: "", id: "mock-model-a" },
        { provider: "   ", id: "mock-model-a" },
        { provider: "openai-compatible", id: "" },
        { provider: "openai-compatible", id: "   " },
        { provider: "openai-compatible", id: "mock-model-a", extra: true },
        { provider: 1, id: "mock-model-a" },
        { provider: "openai-compatible", id: 1 },
        { provider: "openai-compatible", id: "x".repeat(129) },
        { provider: "p".repeat(129), id: "mock-model-a" },
        { provider: "openai-compatible", id: "é".repeat(65) },
      ];
      const before = mock.calls.length;
      for (const [index, model] of invalidModels.entries()) {
        const response = await client.submit({
          requestId: unique(`model-invalid-${index}`),
          aggregateId: newAggregate("invalid"),
          prompt: "invalid model shape",
          model,
        });
        assertModelError(
          response,
          "invalid model",
          `invalid model shape #${index} (${JSON.stringify(model)})`,
        );
      }
      if (!runtime.external) {
        assert.equal(mock.calls.length, before, "invalid model submissions must not reach the model");
      }
    });

    await sub("unavailable model returns 400 model not available", async () => {
      const before = mock.calls.length;
      const response = await client.submit({
        requestId: unique("model-unavailable"),
        aggregateId: newAggregate("unavailable"),
        prompt: "unavailable model",
        model: unavailableModel,
      });
      assertModelError(response, "model not available", "unavailable model");
      if (!runtime.external) {
        assert.equal(mock.calls.length, before, "unavailable model submissions must not reach the model");
      }
    });

    await sub("dedup replay ignores model and does not validate it", async () => {
      const marker = unique("dedup");
      const before = mock.calls.length;
      if (!runtime.external) mock.setScript([{ text: `dedup-${marker}` }]);
      const requestId = unique("model-dedup");
      const aggregateId = newAggregate("dedup");
      const prompt = runtime.external ? "Reply with ok" : "model dedup";
      const first = await client.submit({ requestId, aggregateId, prompt, model: selectableModel });
      assert.equal(first.status, 202, first.text);
      const id = first.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, first.text);
      const done = await client.waitForTerminal(id);
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      if (!runtime.external) {
        assertAnswerContains(done, `dedup-${marker}`, "dedup first answer");
        await mock.waitForCalls(before + 1);
        assertModelCall(mock.calls[before], selectableModel, "dedup first");
      }
      assertEffectiveModel(done, selectableModel, "dedup first");

      const replayOther = await client.submit({
        requestId,
        aggregateId,
        prompt,
        model: defaultModel,
      });
      assert.equal(replayOther.status, 202, replayOther.text);
      assert.equal(replayOther.body?.submissionId, id, "replay with another model must reuse the submission");
      const replayUnavailable = await client.submit({
        requestId,
        aggregateId,
        prompt,
        model: unavailableModel,
      });
      assert.equal(replayUnavailable.status, 202, replayUnavailable.text);
      assert.equal(
        replayUnavailable.body?.submissionId,
        id,
        "replay must win over availability validation",
      );
      const replayInvalid = await client.submit({
        requestId,
        aggregateId,
        prompt,
        model: { provider: "", id: "" },
      });
      assert.equal(replayInvalid.status, 202, replayInvalid.text);
      assert.equal(
        replayInvalid.body?.submissionId,
        id,
        "replay must win over invalid model validation",
      );

      const after = await client.status(id);
      assert.equal(after.status, 200, after.text);
      assertEffectiveModel(after.body, selectableModel, "dedup replay");
      if (!runtime.external) {
        assert.equal(mock.calls.length, before + 1, "dedup replay must not call the model again");
      }
    });

    await sub("GET echoes the effective model and answer matches it", async () => {
      const cases = [
        ["explicit selectable model", selectableModel, selectableModel],
        ["omitted model uses deployment default", undefined, defaultModel],
      ];
      for (const [label, selected, expected] of cases) {
        const marker = unique("echo");
        const before = mock.calls.length;
        if (!runtime.external) mock.setScript([{ text: `echo-${marker}` }]);
        const submitted = await client.submit({
          requestId: unique("model-echo"),
          aggregateId: newAggregate("echo"),
          prompt: runtime.external ? "Reply with ok" : `echo ${label}`,
          ...(selected === undefined ? {} : { model: selected }),
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
        const immediate = await client.status(id);
        assert.equal(immediate.status, 200, immediate.text);
        assert.deepEqual(immediate.body.model, expected, `${label}: immediate GET model`);
        const done = await client.waitForTerminal(id);
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        if (!runtime.external) {
          assertAnswerContains(done, `echo-${marker}`, label);
          await mock.waitForCalls(before + 1);
          assertModelCall(mock.calls[before], expected, label);
        }
        assertEffectiveModel(done, expected, label);
      }
    });

    await sub("per-submission switching works within one conversation", async () => {
      const aggregateId = newAggregate("switch");
      const sequence = [
        { selected: selectableModel, expected: selectableModel, marker: unique("switch-a") },
        { selected: undefined, expected: defaultModel, marker: unique("switch-default") },
        { selected: selectableModel, expected: selectableModel, marker: unique("switch-a2") },
        { selected: undefined, expected: defaultModel, marker: unique("switch-default2") },
      ];
      const before = mock.calls.length;
      if (!runtime.external) mock.setScript(sequence.map(({ marker }) => ({ text: `answer-${marker}` })));
      for (const [index, step] of sequence.entries()) {
        const submitted = await client.submit({
          requestId: unique(`model-switch-${index}`),
          aggregateId,
          prompt: runtime.external ? "Reply with ok" : `turn ${index}`,
          ...(step.selected === undefined ? {} : { model: step.selected }),
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
        const done = await client.waitForTerminal(id);
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        if (!runtime.external) {
          assertAnswerContains(done, `answer-${step.marker}`, `switch turn ${index}`);
          await mock.waitForCalls(before + index + 1);
          assertModelCall(mock.calls[before + index], step.expected, `switch turn ${index}`);
        }
        assertEffectiveModel(done, step.expected, `switch turn ${index}`);
      }
      if (!runtime.external) {
        assert.equal(mock.calls.length, before + sequence.length, "each turn must make exactly one model call");
      }
    });

    await sub("/input message created submission inherits target model", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model to hold a run busy");
        return;
      }
      if (!advertisesFollowUp(features.inputInjection)) {
        subT.skip(
          `adapter does not advertise followUp input injection (${JSON.stringify(features.inputInjection)})`,
        );
        return;
      }
      const marker = unique("inherit");
      const firstAnswer = unique("inherit-first");
      const before = mock.calls.length;
      mock.setScript([
        { text: firstAnswer, delayMs: 900 },
        { text: `inherit-${marker}` },
      ]);
      const submitted = await client.submit({
        requestId: unique("model-inherit"),
        aggregateId: newAggregate("inherit"),
        prompt: "slow target run",
        model: selectableModel,
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      await mock.waitForCalls(before + 1);
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("inherit-key"),
          kind: "message",
          payload: { text: marker },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      const createdId = accepted.body?.createdSubmissionId;
      assert.ok(
        Number.isSafeInteger(createdId) && createdId > 0 && createdId !== id,
        `followUp must return createdSubmissionId: ${accepted.text}`,
      );
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      const created = await client.waitForTerminal(createdId, { timeoutMs: 25000 });
      await mock.waitForCalls(before + 2);
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, firstAnswer, "target answer");
      assertEffectiveModel(done, selectableModel, "target submission");
      assert.equal(created.status, "done", JSON.stringify(created).slice(0, 500));
      assertAnswerContains(created, `inherit-${marker}`, "created followUp answer");
      assertEffectiveModel(created, selectableModel, "inherited model");
      assertModelCall(mock.calls[before], selectableModel, "target model call");
      assertModelCall(mock.calls[before + 1], selectableModel, "inherited followUp model call");
    });

    await sub("restart recovery uses the persisted model", async (subT) => {
      if (runtime.external) {
        subT.skip("process restart requires a TCK-spawned runtime");
        return;
      }
      const approvals =
        features.approvals === "live+decisions"
        || features.approvals === "live"
        || features.approvals === true;
      if (!approvals) {
        subT.skip("requires tool approvals to park a submission across restart");
        return;
      }
      const marker = unique("restart");
      const callId = `call_model_restart_${marker}`;
      const command = `printf '%s' restart-${marker}`;
      const before = mock.calls.length;
      mock.setScript([
        { toolCalls: [{ id: callId, name: "bash", arguments: { command } }] },
        (call) => ({
          text: messagesText(call).includes(`restart-${marker}`)
            ? `restart-seen-${marker}`
            : `restart-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("model-restart"),
        aggregateId: newAggregate("restart"),
        prompt: "park with selected model",
        model: selectableModel,
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      assertPendingInputs(pendingRecord.pendingInputs);
      assertEffectiveModel(pendingRecord, selectableModel, "before restart");
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "tool_approval");
      await mock.waitForCalls(before + 1);
      assertModelCall(mock.calls[before], selectableModel, "pre-restart model call");

      if (features.suspend === true) {
        const slept = await client.raw("POST", "/prepare-sleep", { body: {} });
        assert.equal(slept.status, 200, slept.text);
        assert.equal(slept.body?.state, "sleeping");
      }
      await runtime.restart();
      client = runtime.client;
      if (features.suspend === true) {
        const woken = await client.raw("POST", "/wake", { body: {} });
        assert.equal(woken.status, 200, woken.text);
        assert.equal(woken.body?.state, "ready");
      }
      const reopened = await client.waitForRecord(
        id,
        (record) => Array.isArray(record.pendingInputs) && record.pendingInputs.length >= 1,
        { timeoutMs: 20000, label: "pending after restart" },
      );
      assertEffectiveModel(reopened, selectableModel, "after restart");
      assert.deepEqual(
        reopened.pendingInputs,
        pendingRecord.pendingInputs,
        "pendingInputs must survive restart identically",
      );
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("restart-input"),
          kind: "approve",
          target: pending.id,
          payload: {},
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `restart-seen-${marker}`, "post-restart answer");
      assertEffectiveModel(done, selectableModel, "terminal after restart");
      await mock.waitForCalls(before + 2);
      assertModelCall(mock.calls[before + 1], selectableModel, "post-restart model call");
    }, RESTART_OPTIONS);
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`model selection — ${adapter}`, { timeout: 180_000 }, async (t) => {
    await runModelSelection(t, adapter);
  });
}
