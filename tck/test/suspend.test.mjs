/**
 * TCK case group 5 — suspended-state sleep/wake, run black-box against both adapters.
 *
 * Covers §4.7/§10.3 group 5: `prepare-sleep` returns 409 while a run is running; a submission with
 * pending inputs (`interrupted`) can `prepare-sleep` → process restart / `wake` → `GET` returns the
 * exact same durable `pendingInputs` → `/input` resolves and the run completes; `wake` also
 * preserves pending on the same process, and `prepare-sleep` succeeds again after pending cleanup.
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
  assertPendingInputs,
  toolOutputText,
} from "../lib/checks.mjs";
import {
  fetchTools,
  hasPendingInputs,
  messagesText,
  newAggregate,
  unique,
} from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 35000 };

/** Script one pending turn; returns the expected wire shape + resolution input. */
function pendingScript(mode, mock, marker) {
  if (mode === "tool_approval") {
    const callId = `call_sleep_bash_${marker}`;
    const outputMarker = `sleep-output-${marker}`;
    const command = `printf '%s-%s' sleep-output ${marker}`;
    mock.setScript([
      { toolCalls: [{ id: callId, name: "bash", arguments: { command } }] },
      (call) => ({
        text: messagesText(call).includes(outputMarker)
          ? `sleep-seen-${marker}`
          : `sleep-missing-${marker}`,
      }),
    ]);
    return {
      callId,
      pendingKind: "tool_approval",
      pendingName: "bash",
      arguments: { command },
      inputKind: "approve",
      inputPayload: {},
      successMarker: `sleep-seen-${marker}`,
      toolOutputMarker: outputMarker,
    };
  }
  const callId = `call_sleep_event_${marker}`;
  const outputMarker = `sleep-event-output-${marker}`;
  const args = { source: "webhook", key: `sleep:${marker}` };
  mock.setScript([
    { toolCalls: [{ id: callId, name: "wait_for_event", arguments: args }] },
    (call) => ({
      text: messagesText(call).includes(outputMarker)
        ? `sleep-event-seen-${marker}`
        : `sleep-event-missing-${marker}`,
    }),
  ]);
  return {
    callId,
    pendingKind: "event",
    pendingName: "wait_for_event",
    arguments: args,
    inputKind: "result",
    inputPayload: { output: outputMarker },
    successMarker: `sleep-event-seen-${marker}`,
    toolOutputMarker: outputMarker,
  };
}

async function runGroup5(t, adapter) {
  const runtime = await startRuntime(adapter, {
    env: { VELA_DURABLE_PENDING: "1", VELA_APPROVAL_TOOLS: "bash" },
  });
  const mock = runtime.mock;
  let client = runtime.client;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;
    if (!runtime.external) {
      assert.equal(features.approvals, "live+decisions", "enabled runtime must declare approvals");
      assert.equal(features.subagentCalls, true, "enabled runtime must declare subagentCalls");
      assert.equal(features.eventWaits, true, "enabled runtime must declare eventWaits");
    }
    const approvalsEnabled = features.approvals === "live+decisions" || features.approvals === "live" || features.approvals === true;
    const eventEnabled = features.eventWaits === true;
    const pendingMode = approvalsEnabled ? "tool_approval" : eventEnabled ? "event" : null;
    if (features.suspend !== true) {
      t.skip("adapter does not advertise suspend");
      return;
    }

    await sub("running submission makes prepare-sleep return 409", async () => {
      if (runtime.external) {
        t.skip("requires TCK scripted mock model to hold a run in flight");
        return;
      }
      const marker = unique("running");
      const before = mock.calls.length;
      mock.setScript([{ text: `late-${marker}`, delayMs: 900 }]);
      const submitted = await client.submit({
        requestId: unique("sleep-running"),
        aggregateId: newAggregate("running"),
        prompt: "hold a run in flight",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      await mock.waitForCalls(before + 1);
      const sleep = await client.raw("POST", "/prepare-sleep", { body: {} });
      assertErrorResponse(sleep, 409, "prepare-sleep while running");
      const done = await client.waitForTerminal(id, { timeoutMs: 15000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `late-${marker}`, "running submission answer");
      assert.equal(Object.hasOwn(done, "state"), false, "terminal GET must omit state");
    });

    await sub("pending survives prepare-sleep, process restart and /input completes", async (subT) => {
      if (!pendingMode) {
        subT.skip("adapter advertises no pending capability to suspend");
        return;
      }
      if (runtime.external) {
        subT.skip("process restart requires a TCK-spawned runtime");
        return;
      }
      const marker = unique("restart");
      const expected = pendingScript(pendingMode, mock, marker);
      const submitted = await client.submit({
        requestId: unique("sleep-restart"),
        aggregateId: newAggregate("restart"),
        prompt: "park then sleep and restart",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      assert.ok(!["done", "unanswered"].includes(pendingRecord.status), JSON.stringify(pendingRecord).slice(0, 500));
      assertPendingInputs(pendingRecord.pendingInputs);
      assert.equal(pendingRecord.state, "interrupted", JSON.stringify(pendingRecord).slice(0, 500));
      const before = pendingRecord.pendingInputs;
      assert.equal(before.length, 1);
      assert.equal(before[0].kind, expected.pendingKind);
      assert.equal(before[0].name, expected.pendingName);
      assert.equal(before[0].callId, expected.callId);
      assert.deepEqual(before[0].arguments, expected.arguments);
      assert.equal(before[0].expiresAt, null);

      const pendingSnapshot = await client.waitForProgress(
        id,
        (snapshot) => snapshot.state === "interrupted"
          && Array.isArray(snapshot.pendingInputs)
          && snapshot.pendingInputs.length === before.length,
        { timeoutMs: 10000 },
      );
      assert.equal(pendingSnapshot.state, pendingRecord.state, "GET state matches progress snapshot");

      const slept = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(slept.status, 200, slept.text);
      assert.equal(slept.body?.state, "sleeping");

      // Stop the process and start a brand new one on the same schema / state dir / workspace.
      await runtime.restart();
      client = runtime.client;

      const woken = await client.raw("POST", "/wake", { body: {} });
      assert.equal(woken.status, 200, woken.text);
      assert.equal(woken.body?.state, "ready");

      const reopened = await client.waitForRecord(
        id,
        (record) => Array.isArray(record.pendingInputs) && record.pendingInputs.length === before.length,
        { timeoutMs: 20000, label: "durable pending after restart" },
      );
      assert.ok(!["done", "unanswered"].includes(reopened.status), JSON.stringify(reopened).slice(0, 500));
      assert.equal(reopened.state, "interrupted", "GET state stays interrupted after restart/wake");
      assert.deepEqual(reopened.pendingInputs, before, "pendingInputs must survive restart identically");

      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("restart-input-key"),
          kind: expected.inputKind,
          target: before[0].id,
          payload: expected.inputPayload,
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, expected.successMarker, "post-restart answer");
      assert.equal(hasPendingInputs(done), false);
      assert.equal(Object.hasOwn(done, "state"), false, "terminal GET must omit state");

      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === expected.callId);
      assert.ok(record, "resolved tool call must be retained after restart");
      assert.equal(record.status, "done");
      assert.equal(record.isError, false);
      assert.ok(toolOutputText(record).includes(expected.toolOutputMarker), toolOutputText(record));

      // Pending cleanup: once resolved the runtime is idle again and can sleep/wake.
      const sleptAgain = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(sleptAgain.status, 200, sleptAgain.text);
      assert.equal(sleptAgain.body?.state, "sleeping");
      const wokeAgain = await client.raw("POST", "/wake", { body: {} });
      assert.equal(wokeAgain.status, 200, wokeAgain.text);
      assert.equal(wokeAgain.body?.state, "ready");
    });

    await sub("prepare-sleep and /wake preserve event pending on the same process", async (subT) => {
      if (!eventEnabled || runtime.external) {
        subT.skip("requires eventWaits and a TCK-spawned runtime");
        return;
      }
      const marker = unique("eventwake");
      const expected = pendingScript("event", mock, marker);
      const submitted = await client.submit({
        requestId: unique("sleep-event-wake"),
        aggregateId: newAggregate("eventwake"),
        prompt: "park on event then sleep and wake",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      assertPendingInputs(pendingRecord.pendingInputs);
      const before = pendingRecord.pendingInputs;
      assert.equal(before[0].kind, "event");
      assert.equal(before[0].callId, expected.callId);

      const slept = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(slept.status, 200, slept.text);
      assert.equal(slept.body?.state, "sleeping");
      const woken = await client.raw("POST", "/wake", { body: {} });
      assert.equal(woken.status, 200, woken.text);
      assert.equal(woken.body?.state, "ready");

      const afterWake = await client.waitForRecord(
        id,
        (record) => Array.isArray(record.pendingInputs) && record.pendingInputs.length === before.length,
        { timeoutMs: 20000, label: "pending after wake" },
      );
      assert.equal(afterWake.state, "interrupted", "GET state stays interrupted after wake");
      assert.deepEqual(afterWake.pendingInputs, before);

      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("event-wake-key"),
          kind: expected.inputKind,
          target: before[0].id,
          payload: expected.inputPayload,
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, expected.successMarker, "event wake answer");
      assert.equal(Object.hasOwn(done, "state"), false, "terminal GET must omit state");
      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === expected.callId);
      assert.ok(record, "event record must be retained");
      assert.equal(record.status, "done");
      assert.ok(toolOutputText(record).includes(expected.toolOutputMarker), toolOutputText(record));
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 5 suspend/sleep/wake — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup5(t, adapter);
  });
}
