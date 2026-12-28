import assert from "node:assert/strict";
import { test } from "node:test";
import {
  assertAnswerContains,
  assertErrorResponse,
  assertPendingInputs,
  toolOutputText,
} from "../lib/checks.mjs";
import { fetchTools, hasPendingInputs, unique } from "../lib/flow.mjs";
import { configuredTargets, startClarificationRuntime } from "../lib/runtime-process.mjs";

const pythonSelected = !process.env.TCK_TARGET_URL?.trim() && configuredTargets().includes("langgraph");

test("TCK group 6 clarification — Python SDK fixture", {
  timeout: 60000,
  skip: pythonSelected ? false : "runs with the local LangGraph TCK",
}, async (t) => {
  const runtime = await startClarificationRuntime();
  t.after(() => runtime.stop());
  let { client } = runtime;

  const submitted = await client.submit({
    requestId: unique("clarification"),
    prompt: "Plan a city trip.",
  });
  assert.equal(submitted.status, 202, submitted.text);
  const id = submitted.body?.submissionId;
  assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

  const waiting = await client.waitForPending(id);
  assert.ok(["queued", "placed"].includes(waiting.status), JSON.stringify(waiting));
  assert.equal(waiting.state, "interrupted");
  assertPendingInputs(waiting.pendingInputs);
  assert.equal(waiting.pendingInputs.length, 1);
  const [pending] = waiting.pendingInputs;
  assert.equal(pending.kind, "clarification");
  assert.deepEqual(pending.arguments, { question: "Which city?" });

  const progress = await client.waitForProgress(id, (frame) => frame.state === "interrupted");
  assert.equal(progress.submissionId, id);
  assert.deepEqual(progress.pendingInputs, waiting.pendingInputs);

  const input = (body) => client.raw("POST", `/submissions/${id}/input`, { body });
  async function assertUntargetedLeavesPending() {
    const untargeted = await input({
      idempotencyKey: unique("untargeted-reply"),
      kind: "message",
      payload: { text: unique("untargeted-city"), mode: "reject" },
    });
    if (untargeted.status === 202) {
      assert.equal(untargeted.body.submissionId, id);
      assert.equal(untargeted.body.accepted, true);
      assert.ok(typeof untargeted.body.inputId === "string" && untargeted.body.inputId.length > 0);
      const { createdSubmissionId } = untargeted.body;
      assert.ok(Number.isSafeInteger(createdSubmissionId) && createdSubmissionId > 0, untargeted.text);
      assert.notEqual(createdSubmissionId, id, "untargeted input must create a separate submission");
      const created = await client.status(createdSubmissionId);
      assert.equal(created.status, 200, created.text);
      assert.equal(created.body.submissionId, createdSubmissionId);
    } else {
      assertErrorResponse(untargeted, 409, "untargeted reject while interrupted");
      assert.equal(Object.hasOwn(untargeted.body, "createdSubmissionId"), false);
    }
    const stillWaiting = await client.status(id);
    assert.equal(stillWaiting.status, 200, stillWaiting.text);
    assert.deepEqual(stillWaiting.body.pendingInputs, waiting.pendingInputs);
  }

  // Check the live run before restart and the parked run restored afterward.
  // The queueing outcome can differ, but the original pending input stays open in either case.
  await assertUntargetedLeavesPending();

  await runtime.restart();
  client = runtime.client;
  const restored = await client.status(id);
  assert.equal(restored.status, 200, restored.text);
  assert.equal(restored.body.state, "interrupted");
  assert.deepEqual(restored.body.pendingInputs, waiting.pendingInputs);
  await assertUntargetedLeavesPending();

  const text = unique("city");
  const reply = {
    idempotencyKey: unique("reply"),
    kind: "message",
    target: pending.id,
    payload: { text },
  };
  const accepted = await input(reply);
  assert.equal(accepted.status, 202, accepted.text);
  assert.equal(accepted.body.submissionId, id);
  assert.equal(accepted.body.accepted, true);
  assert.ok(typeof accepted.body.inputId === "string" && accepted.body.inputId.length > 0);
  assert.equal(Object.hasOwn(accepted.body, "createdSubmissionId"), false);

  const done = await client.waitForTerminal(id);
  assert.equal(done.status, "done", JSON.stringify(done));
  assert.equal(done.submissionId, id);
  assert.equal(hasPendingInputs(done), false);
  assert.equal(Object.hasOwn(done, "state"), false);
  assertAnswerContains(done, "Clarification received.", "resumed answer");
  const calls = await fetchTools(client, id);
  const call = calls.find((entry) => entry.callId === pending.callId);
  assert.ok(call, "the resolved clarification must have a retained tool record");
  assert.equal(call.status, "done");
  assert.equal(toolOutputText(call), text, "the run must receive the submitted reply");

  const replay = await input({ ...reply, payload: { text, mode: "followUp" } });
  assert.equal(replay.status, 202, replay.text);
  assert.deepEqual(replay.body, accepted.body);
  const conflict = await input({ ...reply, payload: { text: "different reply" } });
  assertErrorResponse(conflict, 409, "same idempotency key with different reply");
  assert.equal(conflict.body.error, "idempotency key conflict");
  const late = await input({ ...reply, idempotencyKey: unique("late-reply") });
  assertErrorResponse(late, 409, "new targeted message to terminal submission");
});
