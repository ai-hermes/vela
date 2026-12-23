/**
 * TCK case group 6 — runtime input injection (`/input kind:"message"`), v2 §6.
 *
 * Capability-gated on `features.inputInjection`:
 * - When advertised (`"steer"`, `"followUp"`, `"steer+followUp"`): busy steer/followUp/reject,
 *   idle non-terminal new-run visibility via `createdSubmissionId`, terminal rejection (`409`),
 *   idempotency replay/conflict/mode normalization, target validation (unknown/non-clarification),
 *   no implicit pending resolution, and unchanged approval payloads.
 * - When absent/false: asserts the capability is honest and message injection fails cleanly
 *   (400/501) instead of silently succeeding.
 *
 * None of the adapters generate a `clarification` pending (no spec-defined tool does), so
 * clarification resolution is covered by runtime/SDK unit validation; this black-box group verifies
 * unknown-target 404, non-clarification-target 400/501 semantics and capability gating.
 */
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
} from "../lib/checks.mjs";
import { messagesText, newAggregate, unique } from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 35000 };

function advertisesSteer(value) {
  return value === "steer" || value === "steer+followUp";
}

function advertisesFollowUp(value) {
  return value === "followUp" || value === "steer+followUp";
}

async function runGroup6(t, adapter) {
  const runtime = await startRuntime(adapter, {
    env: { VELA_DURABLE_PENDING: "1" },
  });
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;
    const injection = features.inputInjection;
    const steer = advertisesSteer(injection);
    const followUp = advertisesFollowUp(injection);

    if (!steer && !followUp) {
      assert.ok(
        injection === undefined || injection === false,
        `unsupported inputInjection must be false/absent, got ${JSON.stringify(injection)}`,
      );
      await sub("message injection is not advertised and rejected cleanly", async (subT) => {
        if (runtime.external) {
          subT.skip("external target owns its model; capability absence already verified");
          return;
        }
        const marker = unique("unsupported");
        mock.setScript([{ text: `plain-${marker}` }]);
        const submitted = await client.submit({
          requestId: unique("msg-unsupported"),
          aggregateId: newAggregate("unsupported"),
          prompt: "plain run",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const done = await client.waitForTerminal(id, { timeoutMs: 20000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `plain-${marker}`, "plain run without message capability");
        const messageNoTarget = await client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique("msg-unsupported-key"),
            kind: "message",
            payload: { text: "should-not-inject" },
          },
        });
        assertErrorResponse(messageNoTarget, [400, 501], "message injection without capability");
      });
      t.skip("adapter does not advertise inputInjection");
      return;
    }

    if (!runtime.external && expectedHarness === "pi-durable") {
      assert.equal(
        injection,
        "steer+followUp",
        "pi-durable must declare measured steer+followUp input injection when enabled",
      );
    }

    await sub("busy steer injects into the current run", async (subT) => {
      if (!steer) {
        subT.skip("adapter does not advertise steer");
        return;
      }
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model to hold a run busy");
        return;
      }
      const marker = unique("steer");
      const callId = `call_steer_${marker}`;
      const before = mock.calls.length;
      mock.setScript([
        { toolCalls: [{ id: callId, name: "bash", arguments: { command: "sleep 1; printf steered > steer-probe.txt" } }] },
        (call) => ({
          text: messagesText(call).includes(marker)
            ? `steer-seen-${marker}`
            : `steer-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("msg-steer"),
        aggregateId: newAggregate("steer"),
        prompt: "start a busy run",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      await mock.waitForCalls(before + 1);
      await client.waitForProgress(
        id,
        (frame) => frame.state === "running"
          && Array.isArray(frame.tools)
          && frame.tools.some((tool) => tool.name === "bash"),
        { timeoutMs: 10000 },
      );
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("steer-key"),
          kind: "message",
          payload: { text: marker, mode: "steer" },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);
      assert.ok(typeof accepted.body?.inputId === "string" && accepted.body.inputId.length > 0);
      // Busy steer merges into the active run, so a separate submission may be omitted.
      if (accepted.body?.createdSubmissionId !== undefined) {
        assert.ok(
          Number.isSafeInteger(accepted.body.createdSubmissionId)
            && accepted.body.createdSubmissionId > 0
            && accepted.body.createdSubmissionId !== id,
          `createdSubmissionId must be a distinct submission id: ${accepted.text}`,
        );
        const created = await client.waitForTerminal(accepted.body.createdSubmissionId, { timeoutMs: 25000 });
        assert.equal(created.status, "done", JSON.stringify(created).slice(0, 500));
      }
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `steer-seen-${marker}`, "steer answer");
      await mock.waitForCalls(before + 2);
      assert.match(messagesText(mock.calls[before + 1]), new RegExp(marker));
    });

    await sub("busy followUp queues after the current run and exposes createdSubmissionId", async (subT) => {
      if (!followUp) {
        subT.skip("adapter does not advertise followUp");
        return;
      }
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model to hold a run busy");
        return;
      }
      const marker = unique("follow");
      const firstAnswer = unique("first");
      const before = mock.calls.length;
      mock.setScript([
        { text: firstAnswer, delayMs: 900 },
        (call) => ({
          text: messagesText(call).includes(marker)
            ? `follow-seen-${marker}`
            : `follow-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("msg-follow"),
        aggregateId: newAggregate("follow"),
        prompt: "slow first run",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      await mock.waitForCalls(before + 1);
      // Omitted mode defaults to followUp; explicit followUp with the same key is the same request.
      const key = unique("follow-key");
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: key,
          kind: "message",
          payload: { text: marker },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);
      const createdId = accepted.body?.createdSubmissionId;
      assert.ok(
        Number.isSafeInteger(createdId) && createdId > 0 && createdId !== id,
        `followUp must return createdSubmissionId: ${accepted.text}`,
      );
      const explicitBody = {
        idempotencyKey: key,
        kind: "message",
        payload: { text: marker, mode: "followUp" },
      };
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body: explicitBody });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);
      const conflict = await client.raw("POST", `/submissions/${id}/input`, {
        body: { ...explicitBody, payload: { text: `${marker}-changed`, mode: "followUp" } },
      });
      assertErrorResponse(conflict, 409, "followUp idempotency conflict");

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, firstAnswer, "first run answer");
      await mock.waitForCalls(before + 2);
      assert.equal(
        messagesText(mock.calls[before]).includes(marker),
        false,
        "followUp must not change the already-started first model call",
      );
      assert.match(messagesText(mock.calls[before + 1]), new RegExp(marker));
      const created = await client.waitForTerminal(createdId, { timeoutMs: 25000 });
      assert.equal(created.status, "done", JSON.stringify(created).slice(0, 500));
      assertAnswerContains(created, `follow-seen-${marker}`, "created followUp answer");
    });

    await sub("busy reject returns 409 and does not queue", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model to hold a run busy");
        return;
      }
      const marker = unique("reject");
      const answer = unique("slow");
      const before = mock.calls.length;
      mock.setScript([{ text: answer, delayMs: 1000 }]);
      const submitted = await client.submit({
        requestId: unique("msg-reject"),
        aggregateId: newAggregate("reject"),
        prompt: "slow run for reject",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      await mock.waitForCalls(before + 1);
      const rejected = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("reject-key"),
          kind: "message",
          payload: { text: marker, mode: "reject" },
        },
      });
      assertErrorResponse(rejected, 409, "reject while busy");
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, answer, "slow run answer");
      await delay(250);
      assert.equal(mock.calls.length, before + 1, "reject must not queue a follow-up run");
    });

    await sub("idle non-terminal submission starts a new tracked run (createdSubmissionId)", async (subT) => {
      if (!followUp) {
        subT.skip("adapter does not advertise followUp");
        return;
      }
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model");
        return;
      }
      if (features.cancel === false) {
        subT.skip("requires cancel to leave a non-terminal queued submission in an idle conversation");
        return;
      }
      const marker = unique("idle-default");
      const queuedAnswer = unique("queued-base");
      const before = mock.calls.length;
      mock.setScript([
        { text: "aborted-slow", delayMs: 2500 },
        { text: queuedAnswer },
        (call) => ({
          text: messagesText(call).includes(marker)
            ? `idle-seen-${marker}`
            : `idle-missing-${marker}`,
        }),
      ]);
      const aggregateId = newAggregate("idle-default");
      const first = await client.submit({
        requestId: unique("msg-idle-first"),
        aggregateId,
        prompt: "first slow run",
      });
      assert.equal(first.status, 202, first.text);
      await mock.waitForCalls(before + 1);
      const queued = await client.submit({
        requestId: unique("msg-idle-queued"),
        aggregateId,
        prompt: "queued base run",
      });
      assert.equal(queued.status, 202, queued.text);
      const queuedId = queued.body?.submissionId;
      const queuedRecord = await client.waitForRecord(
        queuedId,
        (record) => record.status === "queued",
        { timeoutMs: 5000, label: "queued submission" },
      );
      assert.equal(queuedRecord.status, "queued");
      const cancelled = await client.raw("POST", `/submissions/${first.body.submissionId}/cancel`, {
        body: { reason: "leave queued for idle new-run test" },
      });
      assert.ok([200, 202].includes(cancelled.status), cancelled.text);
      const firstTerminal = await client.waitForTerminal(first.body.submissionId, { timeoutMs: 25000 });
      assert.equal(firstTerminal.status, "unanswered", JSON.stringify(firstTerminal).slice(0, 500));
      await delay(150);
      const idleRecord = await client.status(queuedId);
      assert.equal(idleRecord.status, 200, idleRecord.text);
      assert.equal(idleRecord.body.status, "queued", "queued submission stays non-terminal in idle conversation");

      const key = unique("idle-key");
      const body = { idempotencyKey: key, kind: "message", payload: { text: marker } };
      const accepted = await client.raw("POST", `/submissions/${queuedId}/input`, { body });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, queuedId);
      assert.equal(accepted.body?.accepted, true);
      const createdId = accepted.body?.createdSubmissionId;
      assert.ok(
        Number.isSafeInteger(createdId) && createdId > 0 && createdId !== queuedId,
        `idle new run must return createdSubmissionId: ${accepted.text}`,
      );
      const replay = await client.raw("POST", `/submissions/${queuedId}/input`, {
        body: { ...body, payload: { text: marker, mode: "followUp" } },
      });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);
      const conflict = await client.raw("POST", `/submissions/${queuedId}/input`, {
        body: { ...body, payload: { text: `${marker}-changed` } },
      });
      assertErrorResponse(conflict, 409, "idle message idempotency conflict");

      const queuedDone = await client.waitForTerminal(queuedId, { timeoutMs: 25000 });
      assert.equal(queuedDone.status, "done", JSON.stringify(queuedDone).slice(0, 500));
      assertAnswerContains(queuedDone, queuedAnswer, "queued base answer");
      const created = await client.waitForTerminal(createdId, { timeoutMs: 25000 });
      assert.equal(created.status, "done", JSON.stringify(created).slice(0, 500));
      assertAnswerContains(created, `idle-seen-${marker}`, "created idle answer");
      await mock.waitForCalls(before + 3);
      assert.match(messagesText(mock.calls[before + 2]), new RegExp(marker));
    });

    await sub("terminal done/unanswered submissions reject message injection with 409", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model");
        return;
      }
      const doneMarker = unique("terminal-done");
      const before = mock.calls.length;
      mock.setScript([{ text: `done-${doneMarker}` }]);
      const doneSubmission = await client.submit({
        requestId: unique("msg-terminal-done"),
        aggregateId: newAggregate("terminal-done"),
        prompt: "finish then reject message",
      });
      assert.equal(doneSubmission.status, 202, doneSubmission.text);
      const doneId = doneSubmission.body?.submissionId;
      const done = await client.waitForTerminal(doneId, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      for (const [label, body] of [
        ["done no target", {
          idempotencyKey: unique("terminal-done-key"),
          kind: "message",
          payload: { text: "nope" },
        }],
        ["done with target", {
          idempotencyKey: unique("terminal-done-target-key"),
          kind: "message",
          target: "pi_1",
          payload: { text: "nope" },
        }],
      ]) {
        const rejected = await client.raw("POST", `/submissions/${doneId}/input`, { body });
        assertErrorResponse(rejected, 409, `message at ${label}`);
        assert.match(rejected.body.error, /terminal/);
      }

      const cancelMarker = unique("terminal-unanswered");
      mock.setScript([{ text: `slow-${cancelMarker}`, delayMs: 1000 }]);
      const cancellable = await client.submit({
        requestId: unique("msg-terminal-cancel"),
        aggregateId: newAggregate("terminal-unanswered"),
        prompt: "cancel then reject message",
      });
      assert.equal(cancellable.status, 202, cancellable.text);
      const cancelId = cancellable.body?.submissionId;
      await mock.waitForCalls(before + 2);
      const cancelled = await client.raw("POST", `/submissions/${cancelId}/cancel`, {
        body: { reason: "terminal-unanswered-test" },
      });
      assert.ok([200, 202].includes(cancelled.status), cancelled.text);
      const terminal = await client.waitForTerminal(cancelId, { timeoutMs: 25000 });
      assert.equal(terminal.status, "unanswered", JSON.stringify(terminal).slice(0, 500));
      for (const [label, body] of [
        ["unanswered no target", {
          idempotencyKey: unique("terminal-unanswered-key"),
          kind: "message",
          payload: { text: "nope" },
        }],
        ["unanswered with target", {
          idempotencyKey: unique("terminal-unanswered-target-key"),
          kind: "message",
          target: "pi_1",
          payload: { text: "nope" },
        }],
      ]) {
        const rejected = await client.raw("POST", `/submissions/${cancelId}/input`, { body });
        assertErrorResponse(rejected, 409, `message at ${label}`);
        assert.match(rejected.body.error, /terminal/);
      }
      await delay(200);
      assert.equal(mock.calls.length, before + 2, "terminal message rejection must not start a run");
    });

    await sub("target validation and no implicit pending resolution", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model");
        return;
      }
      if (features.subagentCalls !== true) {
        subT.skip("adapter exposes no built-in pending generator to validate a target against");
        return;
      }
      const marker = unique("pending");
      const followMarker = unique("follow-pending");
      const callId = `call_pending_${marker}`;
      const before = mock.calls.length;
      mock.setScript([
        { toolCalls: [{ id: callId, name: "call_agent", arguments: { agent: "analyst", prompt: "work" } }] },
        { text: `pending-done-${marker}` },
        (call) => ({
          text: messagesText(call).includes(followMarker)
            ? `pending-follow-seen-${marker}`
            : `pending-follow-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("msg-pending"),
        aggregateId: newAggregate("pending"),
        prompt: "park on subagent",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "subagent_call");

      const targetWrongKind = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("msg-wrong-kind"),
          kind: "message",
          target: pending.id,
          payload: { text: "not a clarification" },
        },
      });
      assertErrorResponse(targetWrongKind, 400, "message at non-clarification pending");
      const targetUnknown = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("msg-unknown"),
          kind: "message",
          target: "pi_999999",
          payload: { text: "unknown target" },
        },
      });
      assertErrorResponse(targetUnknown, 404, "message at unknown target");

      const key = unique("msg-no-target-key");
      const followBody = {
        idempotencyKey: key,
        kind: "message",
        payload: { text: followMarker, mode: "followUp" },
      };
      const accepted = await client.raw("POST", `/submissions/${id}/input`, { body: followBody });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.accepted, true);
      const createdId = accepted.body?.createdSubmissionId;
      assert.ok(
        Number.isSafeInteger(createdId) && createdId > 0 && createdId !== id,
        `followUp pending message must return createdSubmissionId: ${accepted.text}`,
      );
      const stillPending = await client.status(id);
      assert.equal(stillPending.status, 200, stillPending.text);
      assert.deepEqual(
        stillPending.body.pendingInputs,
        pendingRecord.pendingInputs,
        "message without target must not implicitly resolve a pending input",
      );
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body: followBody });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);
      const conflict = await client.raw("POST", `/submissions/${id}/input`, {
        body: { ...followBody, payload: { text: `${followMarker}-changed`, mode: "followUp" } },
      });
      assertErrorResponse(conflict, 409, "message idempotency conflict");

      const resolved = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("msg-result-key"),
          kind: "result",
          target: pending.id,
          payload: { output: "agent-result" },
        },
      });
      assert.equal(resolved.status, 202, resolved.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `pending-done-${marker}`, "pending answer");
      await mock.waitForCalls(before + 3);
      assert.match(messagesText(mock.calls[before + 2]), new RegExp(followMarker));
      const created = await client.waitForTerminal(createdId, { timeoutMs: 25000 });
      assert.equal(created.status, "done", JSON.stringify(created).slice(0, 500));
      assertAnswerContains(created, `pending-follow-seen-${marker}`, "created pending followUp answer");
      const lateMessage = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("msg-late-key"),
          kind: "message",
          target: pending.id,
          payload: { text: "late" },
        },
      });
      assertErrorResponse(lateMessage, 409, "message at terminal submission");
    });

    await sub("approval payloads still work alongside message injection", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK-spawned runtime and scripted mock model");
        return;
      }
      if (features.approvals !== "live+decisions" && features.approvals !== "live" && features.approvals !== true) {
        subT.skip("adapter does not advertise approvals");
        return;
      }
      const approvalRuntime = await startRuntime(adapter, {
        env: { VELA_DURABLE_PENDING: "1", VELA_APPROVAL_TOOLS: "bash" },
      });
      try {
        const marker = unique("approval-regression");
        const callId = `call_approval_${marker}`;
        approvalRuntime.mock.setScript([
          { toolCalls: [{ id: callId, name: "bash", arguments: { command: `printf '%s' ${marker} > approved.txt` } }] },
          { text: `approval-done-${marker}` },
        ]);
        const submitted = await approvalRuntime.client.submit({
          requestId: unique("msg-approval"),
          aggregateId: newAggregate("approval"),
          prompt: "approval still works",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const pendingRecord = await approvalRuntime.client.waitForPending(id, { count: 1, timeoutMs: 20000 });
        const pending = pendingRecord.pendingInputs[0];
        assert.equal(pending.kind, "tool_approval");
        const accepted = await approvalRuntime.client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique("approval-key"),
            kind: "approve",
            target: pending.id,
            payload: {},
          },
        });
        assert.equal(accepted.status, 202, accepted.text);
        assert.equal(accepted.body?.accepted, true);
        const done = await approvalRuntime.client.waitForTerminal(id, { timeoutMs: 25000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `approval-done-${marker}`, "approval answer");
      } finally {
        await approvalRuntime.stop();
      }
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 6 message input — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup6(t, adapter);
  });
}
