/**
 * TCK case group 2 — cancel (`POST /submissions/:id/cancel`), run black-box
 * against both adapters and capability-gated on `features.cancel`.
 *
 * Covers: validation/auth/unknown; terminal idempotency; in-flight cancel →
 * `unanswered` + `reason:"aborted"`; duplicate/concurrent idempotency; and
 * `prepare-sleep` succeeding after the cancelled run settles.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import { assertCapabilities, assertErrorResponse } from "../lib/checks.mjs";

const SUBTEST_OPTIONS = { timeout: 25000 };
const UNKNOWN_ID = 999999999;

function unique(prefix) {
  return `${prefix}-${randomUUID()}`;
}

async function runGroup2(t, adapter) {
  const runtime = await startRuntime(adapter);
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;
    if (features.cancel === false || features.cancel === undefined) {
      t.skip("adapter does not advertise cancel");
      return;
    }

    await sub("cancel route auth, validation and unknown submission", async () => {
      const unauthenticated = await client.raw("POST", `/submissions/${UNKNOWN_ID}/cancel`, {
        auth: false,
        body: {},
      });
      assertErrorResponse(unauthenticated, 401, "cancel missing bearer");

      const unknown = await client.raw("POST", `/submissions/${UNKNOWN_ID}/cancel`, { body: {} });
      assertErrorResponse(unknown, 404, "cancel unknown submission");
      assert.equal(unknown.body.error, "submission not found");

      for (const [label, rawBody] of [
        ["invalid JSON", "{"],
        ["array body", "[]"],
        ["unknown field", JSON.stringify({ unknown: true })],
        ["reason wrong type", JSON.stringify({ reason: 7 })],
        ["reason too long", JSON.stringify({ reason: "r".repeat(201) })],
      ]) {
        const response = await client.raw("POST", `/submissions/${UNKNOWN_ID}/cancel`, { rawBody });
        assertErrorResponse(response, 400, `cancel ${label}`);
      }

      // Empty body is accepted and reaches submission lookup (unknown → 404).
      const empty = await client.raw("POST", `/submissions/${UNKNOWN_ID}/cancel`);
      assertErrorResponse(empty, 404, "cancel empty body");
      assert.equal(empty.body.error, "submission not found");
    });

    await sub("terminal submission cancel is idempotently settled", async () => {
      mock.setScript([{ text: unique("cancel-terminal-answer") }]);
      const submitted = await client.submit({
        requestId: unique("cancel-terminal"),
        prompt: runtime.external ? "Reply with exactly: ok" : "cancel terminal",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "done");

      const first = await client.raw("POST", `/submissions/${id}/cancel`, { body: {} });
      assert.equal(first.status, 200, first.text);
      assert.deepEqual(first.body, { submissionId: id, cancel: { state: "settled" } });

      const second = await client.raw("POST", `/submissions/${id}/cancel`);
      assert.equal(second.status, 200, second.text);
      assert.deepEqual(second.body, { submissionId: id, cancel: { state: "settled" } });
    });

    await sub("in-flight cancel settles unanswered/aborted", async (subT) => {
      if (runtime.external) {
        subT.skip("in-flight cancel requires the TCK mock LLM to hold a run open");
        return;
      }
      const before = mock.calls.length;
      mock.setScript([{ text: "late", delayMs: 5000 }]);
      const submitted = await client.submit({
        requestId: unique("cancel-inflight"),
        prompt: "cancel this in-flight run",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      await mock.waitForCalls(before + 1);

      const cancelled = await client.raw("POST", `/submissions/${id}/cancel`, { body: {} });
      assert.equal(cancelled.status, 202, cancelled.text);
      assert.equal(cancelled.body?.submissionId, id);
      assert.ok(
        ["aborted", "already_placed"].includes(cancelled.body?.cancel?.state),
        `unexpected cancel state: ${cancelled.text}`,
      );

      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "unanswered");
      assert.equal(record.reason, "aborted");

      const repeated = await client.raw("POST", `/submissions/${id}/cancel`, { body: {} });
      assert.equal(repeated.status, 200, repeated.text);
      assert.deepEqual(repeated.body, { submissionId: id, cancel: { state: "settled" } });
    });

    await sub("concurrent duplicate cancel is idempotent and prepare-sleep succeeds", async (subT) => {
      if (runtime.external) {
        subT.skip("concurrent cancel and prepare-sleep require a TCK-spawned runtime");
        return;
      }
      const before = mock.calls.length;
      mock.setScript([{ text: "late", delayMs: 5000 }]);
      const submitted = await client.submit({
        requestId: unique("cancel-concurrent"),
        prompt: "cancel duplicate concurrently",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      await mock.waitForCalls(before + 1);

      const [first, second] = await Promise.all([
        client.raw("POST", `/submissions/${id}/cancel`, { body: {} }),
        client.raw("POST", `/submissions/${id}/cancel`, { body: {} }),
      ]);
      for (const [label, response] of [["first", first], ["second", second]]) {
        assert.ok(
          response.status === 200 || response.status === 202,
          `${label} cancel status=${response.status}: ${response.text}`,
        );
        assert.equal(response.body?.submissionId, id);
        assert.ok(
          ["aborted", "already_placed", "settled"].includes(response.body?.cancel?.state),
          `${label} cancel state: ${response.text}`,
        );
      }

      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "unanswered");
      assert.equal(record.reason, "aborted");

      const terminal = await client.raw("POST", `/submissions/${id}/cancel`, { body: {} });
      assert.equal(terminal.status, 200, terminal.text);
      assert.deepEqual(terminal.body, { submissionId: id, cancel: { state: "settled" } });

      // No run remains in flight, so the runtime can park after the cancel.
      const sleep = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(sleep.status, 200, sleep.text);
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 2 cancel — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup2(t, adapter);
  });
}
