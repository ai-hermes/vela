/**
 * TCK case group 3 — approval, run black-box against both adapters and capability-gated on
 * `features.approvals`.
 *
 * Covers §4.1/§4.2: approval-required tool pending shape & interrupted progress; approve / modified
 * arguments / reject / expired error (fail-closed); idempotency replay/conflict, already-resolved,
 * unknown target, kind mismatch and malformed/unsupported input bodies. When approvals are not
 * advertised, verifies the approval-required tool fails closed without parking.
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
  toolMessagesText,
  unique,
} from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 30000 };

async function runGroup3(t, adapter) {
  const runtime = await startRuntime(adapter, {
    env: { VELA_DURABLE_PENDING: "1", VELA_APPROVAL_TOOLS: "bash" },
  });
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
    if (features.approvals === false || features.approvals === undefined) {
      if (!runtime.external) {
        await sub("approval tool fails closed when approvals are not advertised", async () => {
          const marker = unique("closed");
          const callId = `call_closed_${marker}`;
          mock.setScript([
            { toolCalls: [{ id: callId, name: "bash", arguments: { command: `printf '%s' ${marker} > denied.txt` } }] },
            { text: `closed-answer-${marker}` },
          ]);
          const submitted = await client.submit({
            requestId: unique("approval-closed"),
            aggregateId: newAggregate("closed"),
            prompt: "run approval tool without approvals capability",
          });
          assert.equal(submitted.status, 202, submitted.text);
          const id = submitted.body?.submissionId;
          assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
          const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
          assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
          assertAnswerContains(done, `closed-answer-${marker}`, "fail-closed answer");
          assert.equal(hasPendingInputs(done), false, "fail-closed approval must not expose pending");
          assert.match(messagesText(mock.calls.at(-1)), /approval_required/);
          const tools = await fetchTools(client, id);
          const record = tools.find((entry) => entry.callId === callId);
          assert.ok(record, "expected a retained blocked tool record");
          assert.equal(record.isError, true);
          assert.equal(record.status, "error");
          assert.match(`${record.error ?? ""}\n${toolOutputText(record)}`, /approval/i);
        });
      }
      t.skip("adapter does not advertise approvals");
      return;
    }

    await sub("approval pending shape, interrupted progress and approve executes", async () => {
      const marker = unique("approve");
      const callId = `call_approve_${marker}`;
      const command = `printf '%s-%s' approve ${marker}`;
      const requestId = unique("approval-approve");
      const aggregateId = newAggregate("approve");
      mock.setScript([
        { toolCalls: [{ id: callId, name: "bash", arguments: { command } }] },
        (call) => ({
          text: messagesText(call).includes(`approve-${marker}`)
            ? `approve-seen-${marker}`
            : `approve-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({ requestId, aggregateId, prompt: "call approved tool" });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      assert.ok(
        !["done", "unanswered"].includes(pendingRecord.status),
        `pending submission must be non-terminal: ${JSON.stringify(pendingRecord).slice(0, 500)}`,
      );
      assertPendingInputs(pendingRecord.pendingInputs, "approval pendingInputs");
      assert.equal(pendingRecord.pendingInputs.length, 1);
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "tool_approval");
      assert.equal(pending.name, "bash");
      assert.equal(pending.callId, callId);
      assert.deepEqual(pending.arguments, { command });
      assert.equal(pending.expiresAt, null);
      assert.equal(typeof pending.createdAt, "number");

      // Stable pending across repeated GETs.
      const again = await client.status(id);
      assert.equal(again.status, 200, again.text);
      assert.deepEqual(again.body.pendingInputs, pendingRecord.pendingInputs);

      const snapshot = await client.waitForProgress(
        id,
        (frame) => frame.state === "interrupted"
          && Array.isArray(frame.pendingInputs)
          && frame.pendingInputs.some((entry) => entry.id === pending.id),
        { timeoutMs: 15000 },
      );
      assert.equal(snapshot.state, "interrupted");
      assert.deepEqual(snapshot.pendingInputs, pendingRecord.pendingInputs);

      // Validation order and malformed bodies.
      const unknownTarget = await client.raw("POST", `/submissions/${id}/input`, {
        body: { idempotencyKey: unique("unknown-target"), kind: "approve", target: "pi_does_not_exist", payload: {} },
      });
      assertErrorResponse(unknownTarget, 404, "unknown pending target");
      const kindMismatch = await client.raw("POST", `/submissions/${id}/input`, {
        body: { idempotencyKey: unique("kind-mismatch"), kind: "result", target: pending.id, payload: { output: null } },
      });
      assertErrorResponse(kindMismatch, 400, "kind mismatch");
      for (const [label, body] of [
        ["custom", { idempotencyKey: unique("custom"), kind: "custom", target: pending.id, payload: null }],
        ["unknown kind", { idempotencyKey: unique("bad-kind"), kind: "bogus", target: pending.id, payload: {} }],
        ["unknown field", { idempotencyKey: unique("extra"), kind: "approve", target: pending.id, payload: {}, extra: true }],
        ["missing payload", { idempotencyKey: unique("missing"), kind: "approve", target: pending.id }],
      ]) {
        const response = await client.raw("POST", `/submissions/${id}/input`, { body });
        assertErrorResponse(response, 400, `input ${label}`);
      }
      const messageWithTarget = await client.raw("POST", `/submissions/${id}/input`, {
        body: { idempotencyKey: unique("msg"), kind: "message", target: pending.id, payload: { text: "hi" } },
      });
      // Adapters that advertise inputInjection validate the pending kind (400); adapters that do
      // not advertise it may reject message input at the capability gate (501) or kind check (400).
      assertErrorResponse(
        messageWithTarget,
        features.inputInjection ? 400 : [400, 501],
        "input message with target",
      );
      const malformed = await client.raw("POST", `/submissions/${id}/input`, {
        rawBody: "{",
        headers: { "content-type": "application/json" },
      });
      assertErrorResponse(malformed, 400, "input invalid JSON");

      const key = unique("approve-key");
      const approveBody = { idempotencyKey: key, kind: "approve", target: pending.id, payload: {} };
      const accepted = await client.raw("POST", `/submissions/${id}/input`, { body: approveBody });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);
      assert.ok(typeof accepted.body?.inputId === "string" && accepted.body.inputId.length > 0);

      // Same key + same payload replays the original 202/inputId; different payload conflicts.
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body: approveBody });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);
      const conflict = await client.raw("POST", `/submissions/${id}/input`, {
        body: { ...approveBody, kind: "reject", payload: { reason: "changed payload" } },
      });
      assertErrorResponse(conflict, 409, "idempotency key conflict");

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `approve-seen-${marker}`, "approve answer");
      assert.equal(hasPendingInputs(done), false);

      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      assert.ok(record, "approved tool call must be retained");
      assert.equal(record.name, "bash");
      assert.equal(record.status, "done");
      assert.equal(record.isError, false);
      assert.deepEqual(record.arguments, { command });
      assert.ok(toolOutputText(record).includes(`approve-${marker}`), toolOutputText(record));

      // New key on a resolved target conflicts; replaying the old key still replays after terminal.
      const late = await client.raw("POST", `/submissions/${id}/input`, {
        body: { idempotencyKey: unique("late-key"), kind: "approve", target: pending.id, payload: {} },
      });
      assertErrorResponse(late, 409, "new key on resolved target");
      const lateReplay = await client.raw("POST", `/submissions/${id}/input`, { body: approveBody });
      assert.equal(lateReplay.status, 202, lateReplay.text);
      assert.deepEqual(lateReplay.body, accepted.body);
    });

    await sub("approve with modified arguments executes and records the override", async () => {
      const marker = unique("modify");
      const callId = `call_modify_${marker}`;
      const originalCommand = `printf '%s-%s' original ${marker}`;
      const modifiedCommand = `printf '%s-%s' modified ${marker}`;
      mock.setScript([
        { toolCalls: [{ id: callId, name: "bash", arguments: { command: originalCommand } }] },
        (call) => ({
          text: messagesText(call).includes(`modified-${marker}`)
            ? `modified-seen-${marker}`
            : `modified-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("approval-modify"),
        aggregateId: newAggregate("modify"),
        prompt: "call tool with editable args",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pending = (await client.waitForPending(id, { count: 1 })).pendingInputs[0];
      assert.deepEqual(pending.arguments, { command: originalCommand });

      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("modify-key"),
          kind: "approve",
          target: pending.id,
          payload: { arguments: { command: modifiedCommand } },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `modified-seen-${marker}`, "modified arguments answer");

      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      assert.ok(record, "modified tool call must be retained");
      assert.equal(record.status, "done");
      assert.deepEqual(record.arguments, { command: modifiedCommand });
      assert.ok(toolOutputText(record).includes(`modified-${marker}`), toolOutputText(record));
    });

    await sub("reject returns an error to the model and never executes the tool", async () => {
      const marker = unique("reject");
      const callId = `call_reject_${marker}`;
      const readCallId = `call_read_${marker}`;
      const reason = `rejected-by-tck-${marker}`;
      mock.setScript([
        {
          toolCalls: [{
            id: callId,
            name: "bash",
            arguments: { command: "printf '%s' reject-side-effect > reject-probe.txt" },
          }],
        },
        { toolCalls: [{ id: readCallId, name: "read", arguments: { path: "reject-probe.txt" } }] },
        (call) => ({
          text: toolMessagesText(call).includes("reject-side-effect")
            ? `reject-executed-${marker}`
            : `reject-blocked-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("approval-reject"),
        aggregateId: newAggregate("reject"),
        prompt: "call tool that will be rejected",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pending = (await client.waitForPending(id, { count: 1 })).pendingInputs[0];
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: { idempotencyKey: unique("reject-key"), kind: "reject", target: pending.id, payload: { reason } },
      });
      assert.equal(accepted.status, 202, accepted.text);

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `reject-blocked-${marker}`, "reject answer");
      assert.match(messagesText(mock.calls.at(-1)), new RegExp(reason));
      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      if (record !== undefined) {
        assert.equal(record.isError, true);
        assert.ok(["error", "blocked"].includes(record.status), `unexpected status ${record.status}`);
        assert.match(`${record.error ?? ""}\n${toolOutputText(record)}`, new RegExp(reason));
      }
    });

    await sub("expired error resolves approval fail-closed and continues", async () => {
      const marker = unique("expire");
      const callId = `call_expire_${marker}`;
      const readCallId = `call_read_expire_${marker}`;
      mock.setScript([
        {
          toolCalls: [{
            id: callId,
            name: "bash",
            arguments: { command: "printf '%s' expired-side-effect > expired-probe.txt" },
          }],
        },
        { toolCalls: [{ id: readCallId, name: "read", arguments: { path: "expired-probe.txt" } }] },
        (call) => ({
          text: toolMessagesText(call).includes("expired-side-effect")
            ? `expired-executed-${marker}`
            : `expired-blocked-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("approval-expire"),
        aggregateId: newAggregate("expire"),
        prompt: "call tool that expires",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pending = (await client.waitForPending(id, { count: 1 })).pendingInputs[0];
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("expire-key"),
          kind: "error",
          target: pending.id,
          payload: { code: "expired", message: "deadline-passed-tck" },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `expired-blocked-${marker}`, "expired error answer");
      const messages = messagesText(mock.calls.at(-1));
      assert.match(messages, /expired/);
      assert.match(messages, /deadline-passed-tck/);
      const tools = await fetchTools(client, id);
      const record = tools.find((entry) => entry.callId === callId);
      if (record !== undefined) {
        assert.equal(record.isError, true);
        assert.ok(["error", "blocked"].includes(record.status), `unexpected status ${record.status}`);
      }
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 3 approval — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup3(t, adapter);
  });
}
