/**
 * TCK case group 4 — subagent_call / event, run black-box against both adapters and gated on
 * `features.subagentCalls` / `features.eventWaits`.
 *
 * Covers §4.5/§4.6: call_agent and wait_for_event pending shapes; result/error injection and model
 * continuation; parallel pending decided independently while the run stays interrupted; and
 * oversized arguments failing as a tool error without exposing a pending input.
 */
import assert from "node:assert/strict";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertPendingInputs,
  toolOutputText,
} from "../lib/checks.mjs";
import {
  fetchTools,
  hasPendingInputs,
  messagesText,
  newAggregate,
  toolMessagesText,
  unique,
} from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 30000 };

async function offeredToolNames(client, mock) {
  const before = mock.calls.length;
  mock.setScript([{ text: `tool-list-${unique("ok")}` }]);
  const submitted = await client.submit({
    requestId: unique("tool-list"),
    aggregateId: newAggregate("list"),
    prompt: "list tools",
  });
  assert.equal(submitted.status, 202, submitted.text);
  const done = await client.waitForTerminal(submitted.body.submissionId, { timeoutMs: 20000 });
  assert.equal(done.status, "done");
  await mock.waitForCalls(before + 1);
  return ((mock.calls.at(-1)?.body?.tools ?? []))
    .map((tool) => tool?.function?.name ?? tool?.name)
    .filter((name) => typeof name === "string");
}

async function runGroup4(t, adapter) {
  const runtime = await startRuntime(adapter, { env: { VELA_DURABLE_PENDING: "1" } });
  const { client, mock } = runtime;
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
    const subagentEnabled = features.subagentCalls === true;
    const eventEnabled = features.eventWaits === true;

    if (!subagentEnabled && !eventEnabled) {
      if (!runtime.external) {
        const names = await offeredToolNames(client, mock);
        assert.equal(names.includes("call_agent"), false, "call_agent must not be registered");
        assert.equal(names.includes("wait_for_event"), false, "wait_for_event must not be registered");
      }
      t.skip("adapter does not advertise subagentCalls or eventWaits");
      return;
    }
    if (runtime.external) {
      t.skip("subagent and event scenarios require the TCK scripted mock model to trigger pending tool calls");
      return;
    }
    if (!subagentEnabled || !eventEnabled) {
      const names = await offeredToolNames(client, mock);
      if (!subagentEnabled) assert.equal(names.includes("call_agent"), false);
      if (!eventEnabled) assert.equal(names.includes("wait_for_event"), false);
    }

    await sub("call_agent pending and result injection reach the model", async (subT) => {
      if (!subagentEnabled) {
        subT.skip("adapter does not advertise subagentCalls");
        return;
      }
      const marker = unique("subagent");
      const callId = `call_agent_${marker}`;
      const args = { agent: "analyst", prompt: `summarize ${marker}` };
      const outputMarker = `child-output-${marker}`;
      mock.setScript([
        { toolCalls: [{ id: callId, name: "call_agent", arguments: args }] },
        (call) => ({
          text: messagesText(call).includes(outputMarker)
            ? `subagent-seen-${marker}`
            : `subagent-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("subagent-result"),
        aggregateId: newAggregate("subagent"),
        prompt: "delegate to a subagent",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      assert.ok(!["done", "unanswered"].includes(pendingRecord.status), JSON.stringify(pendingRecord).slice(0, 500));
      assertPendingInputs(pendingRecord.pendingInputs);
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "subagent_call");
      assert.equal(pending.name, "call_agent");
      assert.equal(pending.callId, callId);
      assert.deepEqual(pending.arguments, args);
      assert.equal(pending.expiresAt, null);
      assert.equal(typeof pending.createdAt, "number");

      const snapshot = await client.waitForProgress(
        id,
        (frame) => frame.state === "interrupted"
          && Array.isArray(frame.pendingInputs)
          && frame.pendingInputs.some((entry) => entry.id === pending.id),
        { timeoutMs: 15000 },
      );
      assert.equal(snapshot.state, "interrupted");

      const key = unique("result-key");
      const body = {
        idempotencyKey: key,
        kind: "result",
        target: pending.id,
        payload: { output: { answer: outputMarker } },
      };
      const accepted = await client.raw("POST", `/submissions/${id}/input`, { body });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);
      assert.ok(typeof accepted.body?.inputId === "string" && accepted.body.inputId.length > 0);
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `subagent-seen-${marker}`, "subagent result answer");
      assert.equal(hasPendingInputs(done), false);
      assert.match(messagesText(mock.calls.at(-1)), new RegExp(outputMarker));

      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      assert.ok(record, "call_agent record must be retained");
      assert.equal(record.name, "call_agent");
      assert.equal(record.status, "done");
      assert.equal(record.isError, false);
      assert.ok(toolOutputText(record).includes(outputMarker), toolOutputText(record));
    });

    await sub("call_agent error injection lets the model continue", async (subT) => {
      if (!subagentEnabled) {
        subT.skip("adapter does not advertise subagentCalls");
        return;
      }
      const marker = unique("suberr");
      const callId = `call_agent_err_${marker}`;
      const args = { agent: "analyst", prompt: `fail ${marker}` };
      mock.setScript([
        { toolCalls: [{ id: callId, name: "call_agent", arguments: args }] },
        (call) => {
          const text = messagesText(call);
          return {
            text: text.includes("forbidden") && text.includes(`not-allowed-${marker}`)
              ? `suberr-seen-${marker}`
              : `suberr-missing-${marker}`,
          };
        },
      ]);
      const submitted = await client.submit({
        requestId: unique("subagent-error"),
        aggregateId: newAggregate("suberr"),
        prompt: "delegate and fail",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pending = (await client.waitForPending(id, { count: 1 })).pendingInputs[0];
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("error-key"),
          kind: "error",
          target: pending.id,
          payload: { code: "forbidden", message: `not-allowed-${marker}` },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `suberr-seen-${marker}`, "subagent error answer");
      assert.match(messagesText(mock.calls.at(-1)), /forbidden/);
      assert.match(messagesText(mock.calls.at(-1)), new RegExp(`not-allowed-${marker}`));

      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      assert.ok(record, "errored call_agent record must be retained");
      assert.equal(record.isError, true);
      assert.ok(["error"].includes(record.status), `unexpected status ${record.status}`);
      assert.match(toolOutputText(record), /forbidden/);
    });

    await sub("wait_for_event webhook result and timer error", async (subT) => {
      if (!eventEnabled) {
        subT.skip("adapter does not advertise eventWaits");
        return;
      }
      {
        const marker = unique("event");
        const callId = `call_event_${marker}`;
        const args = { source: "webhook", key: `ci:run:${marker}` };
        const outputMarker = `event-payload-${marker}`;
        mock.setScript([
          { toolCalls: [{ id: callId, name: "wait_for_event", arguments: args }] },
          (call) => ({
            text: messagesText(call).includes(outputMarker)
              ? `event-seen-${marker}`
              : `event-missing-${marker}`,
          }),
        ]);
        const submitted = await client.submit({
          requestId: unique("event-webhook"),
          aggregateId: newAggregate("event"),
          prompt: "wait for webhook event",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
        assertPendingInputs(pendingRecord.pendingInputs);
        const pending = pendingRecord.pendingInputs[0];
        assert.equal(pending.kind, "event");
        assert.equal(pending.name, "wait_for_event");
        assert.equal(pending.callId, callId);
        assert.deepEqual(pending.arguments, args);
        assert.equal(pending.expiresAt, null);

        const accepted = await client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique("event-result-key"),
            kind: "result",
            target: pending.id,
            payload: { output: outputMarker },
          },
        });
        assert.equal(accepted.status, 202, accepted.text);
        const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `event-seen-${marker}`, "event result answer");
        const tools = await fetchTools(client, id);
        const record = tools.find((entry) => entry.callId === callId);
        assert.ok(record, "wait_for_event record must be retained");
        assert.equal(record.status, "done");
        assert.equal(record.isError, false);
        assert.ok(toolOutputText(record).includes(outputMarker), toolOutputText(record));
      }
      {
        const marker = unique("timer");
        const callId = `call_timer_${marker}`;
        const args = { source: "timer", at: 1700000000000 };
        mock.setScript([
          { toolCalls: [{ id: callId, name: "wait_for_event", arguments: args }] },
          (call) => {
            const text = messagesText(call);
            return {
              text: text.includes("cancelled") && text.includes(`timer-cancelled-${marker}`)
                ? `timer-error-seen-${marker}`
                : `timer-error-missing-${marker}`,
            };
          },
        ]);
        const submitted = await client.submit({
          requestId: unique("event-timer"),
          aggregateId: newAggregate("timer"),
          prompt: "wait for timer event",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const pending = (await client.waitForPending(id, { count: 1 })).pendingInputs[0];
        assert.equal(pending.kind, "event");
        assert.deepEqual(pending.arguments, args);
        const accepted = await client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique("timer-error-key"),
            kind: "error",
            target: pending.id,
            payload: { code: "cancelled", message: `timer-cancelled-${marker}` },
          },
        });
        assert.equal(accepted.status, 202, accepted.text);
        const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `timer-error-seen-${marker}`, "timer error answer");
        const tools = await fetchTools(client, id);
        const record = tools.find((entry) => entry.callId === callId);
        assert.ok(record, "timer wait_for_event record must be retained");
        assert.equal(record.isError, true);
        assert.equal(record.status, "error");
        assert.match(toolOutputText(record), /cancelled/);
      }
    });

    await sub("parallel pending inputs are decided independently and stay interrupted", async (subT) => {
      if (!subagentEnabled || !eventEnabled) {
        subT.skip("parallel pending requires both subagentCalls and eventWaits");
        return;
      }
      const marker = unique("parallel");
      const subCallId = `call_par_sub_${marker}`;
      const evtCallId = `call_par_evt_${marker}`;
      const childMarker = `parallel-child-${marker}`;
      const eventErrorMarker = `parallel-cancelled-${marker}`;
      mock.setScript([
        {
          toolCalls: [
            {
              id: subCallId,
              name: "call_agent",
              arguments: { agent: "analyst", prompt: `parallel ${marker}` },
            },
            {
              id: evtCallId,
              name: "wait_for_event",
              arguments: { source: "webhook", key: `parallel:${marker}` },
            },
          ],
        },
        (call) => {
          const text = messagesText(call);
          return {
            text: text.includes(childMarker) && text.includes(eventErrorMarker)
              ? `parallel-seen-${marker}`
              : `parallel-missing-${marker}`,
          };
        },
      ]);
      const callsBefore = mock.calls.length;
      const submitted = await client.submit({
        requestId: unique("parallel-pending"),
        aggregateId: newAggregate("parallel"),
        prompt: "start two pending tool calls",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pendingRecord = await client.waitForPending(id, { count: 2, timeoutMs: 20000 });
      assertPendingInputs(pendingRecord.pendingInputs);
      assert.equal(pendingRecord.pendingInputs.length, 2);
      const subagent = pendingRecord.pendingInputs.find((entry) => entry.kind === "subagent_call");
      const event = pendingRecord.pendingInputs.find((entry) => entry.kind === "event");
      assert.ok(subagent && event, JSON.stringify(pendingRecord.pendingInputs));
      assert.equal(subagent.callId, subCallId);
      assert.equal(event.callId, evtCallId);

      const firstAccepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("par-result-key"),
          kind: "result",
          target: subagent.id,
          payload: { output: { answer: childMarker } },
        },
      });
      assert.equal(firstAccepted.status, 202, firstAccepted.text);

      const partial = await client.waitForRecord(
        id,
        (record) => Array.isArray(record.pendingInputs) && record.pendingInputs.length === 1,
        { timeoutMs: 10000, label: "one pending input left" },
      );
      assert.ok(!["done", "unanswered"].includes(partial.status), JSON.stringify(partial).slice(0, 500));
      assert.equal(partial.pendingInputs[0].id, event.id);
      assert.equal(mock.calls.length, callsBefore + 1, "run must not resume before every pending is resolved");
      const partialProgress = await client.waitForProgress(
        id,
        (frame) => frame.state === "interrupted"
          && Array.isArray(frame.pendingInputs)
          && frame.pendingInputs.length === 1
          && frame.pendingInputs[0].id === event.id,
        { timeoutMs: 15000 },
      );
      assert.equal(partialProgress.state, "interrupted");

      const secondAccepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("par-error-key"),
          kind: "error",
          target: event.id,
          payload: { code: "cancelled", message: eventErrorMarker },
        },
      });
      assert.equal(secondAccepted.status, 202, secondAccepted.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `parallel-seen-${marker}`, "parallel pending answer");
      assert.equal(hasPendingInputs(done), false);
      assert.equal(mock.calls.length, callsBefore + 2);

      const tools = await fetchTools(client, id);
      const subRecord = tools.find((entry) => entry.callId === subCallId);
      const evtRecord = tools.find((entry) => entry.callId === evtCallId);
      assert.ok(subRecord && evtRecord, "both parallel tool records must be retained");
      assert.equal(subRecord.status, "done");
      assert.equal(subRecord.isError, false);
      assert.ok(toolOutputText(subRecord).includes(childMarker), toolOutputText(subRecord));
      assert.equal(evtRecord.status, "error");
      assert.equal(evtRecord.isError, true);
      assert.ok(toolOutputText(evtRecord).includes(eventErrorMarker), toolOutputText(evtRecord));
    });

    await sub("oversized call_agent / wait_for_event arguments fail without exposing pending", async (subT) => {
      if (!subagentEnabled && !eventEnabled) {
        subT.skip("adapter advertises neither park tool");
        return;
      }
      const cases = [];
      if (subagentEnabled) {
        cases.push({
          label: "call_agent",
          name: "call_agent",
          callIdPrefix: "call_huge_sub",
          // 32768 code points satisfies the protocol schema maxLength but exceeds the 64 KiB UTF-8 cap.
          arguments: { agent: "analyst", prompt: "😀".repeat(32768) },
          expectedError: /arguments_too_large/,
        });
      }
      if (eventEnabled) {
        cases.push({
          label: "wait_for_event",
          name: "wait_for_event",
          callIdPrefix: "call_huge_evt",
          arguments: { source: "webhook", key: "k".repeat(9000) },
          expectedError: /arguments_too_large|Validation failed|arguments/i,
        });
      }
      for (const testCase of cases) {
        const marker = unique(`huge-${testCase.label}`);
        const callId = `${testCase.callIdPrefix}_${marker}`;
        mock.setScript([
          { toolCalls: [{ id: callId, name: testCase.name, arguments: testCase.arguments }], delayMs: 50 },
          (call) => ({
            text: toolMessagesText(call).length > 0
              ? `large-seen-${marker}`
              : `large-missing-${marker}`,
          }),
        ]);
        const submitted = await client.submit({
          requestId: unique("oversized-args"),
          aggregateId: newAggregate("huge"),
          prompt: `oversized ${testCase.label}`,
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const streamPromise = client.stream(id, { timeoutMs: 20000 });
        const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
        const stream = await streamPromise;
        assert.equal(stream.status, 200, stream.raw.slice(0, 500));
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `large-seen-${marker}`, `${testCase.label} oversized answer`);
        assert.equal(hasPendingInputs(done), false, "oversized args must not expose pending");
        for (const event of stream.events) {
          const pending = event.data?.pendingInputs;
          assert.equal(
            Array.isArray(pending) && pending.some((entry) => entry.callId === callId || entry.id.includes(callId)),
            false,
            `oversized call leaked into progress: ${JSON.stringify(event.data).slice(0, 300)}`,
          );
        }
        assert.match(messagesText(mock.calls.at(-1)), testCase.expectedError);
        const tools = await fetchTools(client, id);
        const record = tools.find((entry) => entry.callId === callId);
        assert.ok(record, `${testCase.label} oversized record must be retained`);
        assert.equal(record.isError, true);
        assert.equal(record.status, "error");
        assert.match(
          `${record.error ?? ""}\n${toolOutputText(record)}\n${JSON.stringify(record.diagnostics ?? [])}`,
          testCase.expectedError,
        );
      }
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 4 subagent_call/event — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup4(t, adapter);
  });
}
