/**
 * TCK case group 6 — runtime input injection (`/input kind:"message"`), v2 §6.
 *
 * Capability-gated on `features.inputInjection`:
 * - When advertised (`"steer"`, `"followUp"`, `"steer+followUp"`): busy steer/followUp/reject,
 *   idle behavior per §6, idempotency replay/conflict, target validation (unknown/non-clarification),
 *   no implicit pending resolution, and unchanged approval payloads.
 * - When absent/false: asserts the capability is honest and message injection fails cleanly
 *   (400/501) instead of silently succeeding.
 *
 * Built-in adapters do not generate a `clarification` pending (no spec-defined tool does), so
 * clarification resolution is covered by runtime unit validation; this black-box group verifies
 * unknown-target 404 and non-clarification-target 400 semantics.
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
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `steer-seen-${marker}`, "steer answer");
      await mock.waitForCalls(before + 2);
      assert.match(messagesText(mock.calls[before + 1]), new RegExp(marker));
    });

    await sub("busy followUp queues after the current run", async (subT) => {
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
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("follow-key"),
          kind: "message",
          payload: { text: marker, mode: "followUp" },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.accepted, true);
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

    await sub("idle followUp/default starts a new run and is idempotent", async (subT) => {
      if (!followUp) {
        subT.skip("adapter does not advertise followUp");
        return;
      }
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model");
        return;
      }
      const marker = unique("idle-default");
      const baseAnswer = unique("idle-base");
      const before = mock.calls.length;
      mock.setScript([
        { text: baseAnswer },
        (call) => ({
          text: messagesText(call).includes(marker)
            ? `idle-seen-${marker}`
            : `idle-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("msg-idle"),
        aggregateId: newAggregate("idle-default"),
        prompt: "idle base run",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, baseAnswer, "idle base answer");
      const key = unique("idle-key");
      const body = { idempotencyKey: key, kind: "message", payload: { text: marker } };
      const accepted = await client.raw("POST", `/submissions/${id}/input`, { body });
      assert.equal(accepted.status, 202, accepted.text);
      assert.equal(accepted.body?.submissionId, id);
      assert.equal(accepted.body?.accepted, true);
      await mock.waitForCalls(before + 2);
      assert.match(messagesText(mock.calls[before + 1]), new RegExp(marker));
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);
      await delay(250);
      assert.equal(mock.calls.length, before + 2, "idempotent replay must not start another run");
      const conflict = await client.raw("POST", `/submissions/${id}/input`, {
        body: { ...body, payload: { text: `${marker}-changed` } },
      });
      assertErrorResponse(conflict, 409, "idempotency key conflict");
    });

    await sub("idle steer/reject follow §6 allowed behavior", async (subT) => {
      if (runtime.external) {
        subT.skip("requires TCK scripted mock model");
        return;
      }
      for (const mode of ["steer", "reject"]) {
        if (mode === "steer" && !steer) continue;
        if (mode === "reject" && !steer && !followUp) continue;
        const marker = unique(`idle-${mode}`);
        const baseAnswer = unique(`idle-${mode}-base`);
        const before = mock.calls.length;
        mock.setScript([
          { text: baseAnswer },
          (call) => ({
            text: messagesText(call).includes(marker)
              ? `idle-${mode}-seen-${marker}`
              : `idle-${mode}-missing-${marker}`,
          }),
        ]);
        const submitted = await client.submit({
          requestId: unique(`msg-idle-${mode}`),
          aggregateId: newAggregate(`idle-${mode}`),
          prompt: "base for idle mode",
        });
        assert.equal(submitted.status, 202, submitted.text);
        const id = submitted.body?.submissionId;
        const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        const response = await client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique(`idle-${mode}-key`),
            kind: "message",
            payload: { text: marker, mode },
          },
        });
        if (mode === "steer") {
          // §6: idle steer may reject (409) or start a new run (202).
          assert.ok([202, 409].includes(response.status), `idle steer status ${response.status}: ${response.text.slice(0, 300)}`);
        } else {
          // §6: reject is "not satisfied => 409"; idle may either reject or start a run.
          assert.ok([202, 409].includes(response.status), `idle reject status ${response.status}: ${response.text.slice(0, 300)}`);
        }
        if (response.status === 202) {
          assert.equal(response.body?.accepted, true, response.text);
          await mock.waitForCalls(before + 2);
          assert.match(messagesText(mock.calls[before + 1]), new RegExp(marker));
        } else {
          assert.equal(typeof response.body?.error, "string");
          await delay(150);
          assert.equal(mock.calls.length, before + 1);
        }
      }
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
      const lateMessage = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("msg-late-key"),
          kind: "message",
          target: pending.id,
          payload: { text: "late" },
        },
      });
      assertErrorResponse(lateMessage, 400, "resolved non-clarification pending");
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
