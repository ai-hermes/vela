/**
 * TCK case group 1 — Basic (v1 regression), run black-box against both adapters.
 *
 * Covers: capabilities structure; submit idempotency; status/answer terminal state;
 * SSE ordering and terminal close; tools pagination stability; error bodies/status codes.
 * See docs/runtime-protocol-v2.md §10.3 and docs/runtime-protocol.md.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
  assertToolPage,
  extractAnswerText,
} from "../lib/checks.mjs";

const SUBTEST_OPTIONS = { timeout: 25000 };
const UNKNOWN_ID = 999999999;
const EXTERNAL_TEXT_PROMPT = "Reply with exactly: ok";

function unique(prefix) {
  return `${prefix}-${randomUUID()}`;
}

async function runGroup1(t, adapter) {
  const runtime = await startRuntime(adapter);
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);
  // External targets (`TCK_TARGET_URL`) use their own model, so only assert a
  // present answer; scripted adapters assert the exact mock answer.
  const assertAnswer = (record, expected, label) => {
    if (runtime.external) {
      assert.ok(extractAnswerText(record).length > 0, `${label}: answer must be present`);
    } else {
      assertAnswerContains(record, expected, label);
    }
  };

  try {
    await sub("capabilities structure", async () => {
      const response = await client.raw("GET", "/capabilities");
      assert.equal(response.status, 200, response.text);
      assert.match(response.headers.get("content-type") ?? "", /application\/json/);
      const capabilities = assertCapabilities(response.body, expectedHarness);
      if (!runtime.external) {
        // Groups 1/2/9 run a default-off runtime; pending features must not be advertised.
        for (const key of ["approvals", "subagentCalls", "eventWaits", "inputInjection"]) {
          assert.ok(
            capabilities.features[key] === undefined || capabilities.features[key] === false,
            `default-off runtime must not declare ${key}`,
          );
        }
      }
    });

    await sub("required: duplicate requestId reuses the same submissionId", async () => {
      const requestId = unique("idem");
      const prompt = runtime.external ? EXTERNAL_TEXT_PROMPT : "tck idempotency prompt";
      const payload = { requestId, prompt };
      const expected = unique("idem-answer");
      mock.setScript([{ text: expected }]);
      const callsBefore = mock.calls.length;
      function admittedId(response) {
        assert.equal(response.status, 202, response.text);
        assert.equal(response.body?.requestId, requestId);
        assert.ok(
          Number.isSafeInteger(response.body?.submissionId) && response.body.submissionId > 0,
          `submissionId must be a positive integer: ${response.text}`,
        );
        return response.body.submissionId;
      }

      const responses = await Promise.all(Array.from({ length: 4 }, () => client.submit(payload)));
      const [submissionId, ...duplicates] = responses.map(admittedId);
      for (const duplicate of duplicates) {
        assert.equal(duplicate, submissionId, "concurrent duplicate must return the same submissionId");
      }
      const record = await client.waitForTerminal(submissionId);
      assert.equal(record.status, "done");
      assertAnswer(record, expected, "idempotent submit");
      const replay = await client.submit(payload);
      assert.equal(admittedId(replay), submissionId, "terminal replay must return the same submissionId");
      if (!runtime.external) {
        assert.equal(
          mock.calls.length - callsBefore,
          1,
          "the spawned single-turn script must make exactly one observed mock model call",
        );
      }
    });

    await sub("status and answer reach terminal done", async () => {
      const requestId = unique("status");
      const expected = unique("answer");
      mock.setScript([{ text: expected, delayMs: 50 }]);
      const submitted = await client.submit({
        requestId,
        prompt: runtime.external ? EXTERNAL_TEXT_PROMPT : "tck status prompt",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const immediate = await client.status(id);
      assert.equal(immediate.status, 200, immediate.text);
      assert.ok(
        ["queued", "placed", "done"].includes(immediate.body?.status),
        `unexpected non-terminal status: ${immediate.text}`,
      );
      if (immediate.body.status !== "done") {
        assert.ok(["queued", "placed"].includes(immediate.body.status));
      }

      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "done");
      assert.equal(record.submissionId, id);
      assertAnswer(record, expected, "status answer");

      const reread = await client.status(id);
      assert.equal(reread.status, 200, reread.text);
      assert.equal(reread.body.status, "done");
      assertAnswer(reread.body, expected, "status answer reread");
    });

    await sub("SSE ordering and terminal close", async () => {
      const requestId = unique("sse");
      const expected = unique("sse-answer");
      mock.setScript([{ text: expected, delayMs: 250 }]);
      const submitted = await client.submit({
        requestId,
        prompt: runtime.external ? EXTERNAL_TEXT_PROMPT : "tck sse prompt",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const stream = await client.stream(id, { timeoutMs: 15000 });
      assert.equal(stream.status, 200, stream.raw.slice(0, 500));
      assert.match(stream.contentType, /text\/event-stream/);
      assert.equal(stream.ended, true, "SSE stream must close after the terminal state");
      assert.ok(stream.events.length >= 1, "SSE stream must emit at least one progress frame");

      let lastSeq = -1;
      for (const event of stream.events) {
        assert.equal(event.event, "progress");
        const snapshot = event.data;
        assert.ok(snapshot && typeof snapshot === "object", `frame must be JSON: ${event.rawData}`);
        assert.equal(snapshot.submissionId, id);
        assert.ok(
          Number.isInteger(snapshot.seq) && snapshot.seq >= 0,
          `seq must be a non-negative integer: ${snapshot.seq}`,
        );
        assert.ok(snapshot.seq > lastSeq, `seq must strictly increase: ${lastSeq} -> ${snapshot.seq}`);
        lastSeq = snapshot.seq;
        assert.ok(
          ["running", "waiting", "interrupted"].includes(snapshot.state),
          `unexpected progress state: ${snapshot.state}`,
        );
        assert.equal(typeof snapshot.thinking, "string");
        assert.equal(typeof snapshot.text, "string");
        assert.ok(Array.isArray(snapshot.tools));
        assert.equal(typeof snapshot.updatedAt, "string");
      }

      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "done");
      assertAnswer(record, expected, "SSE terminal answer");

      // Reconnect to a settled submission: v1 replays a progress frame and closes.
      const replay = await client.stream(id, { timeoutMs: 10000 });
      assert.equal(replay.status, 200, replay.raw.slice(0, 500));
      assert.match(replay.contentType, /text\/event-stream/);
      assert.ok(replay.events.length >= 1);
      assert.equal(replay.ended, true);
      for (const event of replay.events) {
        assert.equal(event.event, "progress");
        assert.ok(event.data && typeof event.data === "object");
      }
    });

    await sub("tools pagination stability", async () => {
      const capabilities = (await client.raw("GET", "/capabilities")).body;
      assertCapabilities(capabilities, expectedHarness);
      const features = capabilities.features;

      if (runtime.external) {
        const extSubmitted = await client.submit({
          requestId: unique("tools-ext"),
          prompt: EXTERNAL_TEXT_PROMPT,
        });
        assert.equal(extSubmitted.status, 202, extSubmitted.text);
        const extId = extSubmitted.body?.submissionId;
        assert.ok(Number.isSafeInteger(extId) && extId > 0, extSubmitted.text);
        const extRecord = await client.waitForTerminal(extId);
        assert.equal(extRecord.status, "done");
        const extPage = await client.tools(extId, { limit: 50 });
        assert.equal(extPage.status, 200, extPage.text);
        assertToolPage(extPage.body, "external tools page");
        for (const query of ["limit=0", "limit=201", "limit=abc", "limit=1.5"]) {
          const response = await client.raw("GET", `/submissions/${extId}/tools?${query}`);
          assertErrorResponse(response, 400, `tools ${query}`);
        }
        const badCursor = await client.raw("GET", `/submissions/${extId}/tools?cursor=not-a-valid-cursor`);
        assertErrorResponse(badCursor, 400, "tools invalid cursor");
        return;
      }

      // A submission with no tool calls returns the explicit empty page.
      mock.setScript([{ text: unique("no-tools-answer") }]);
      const emptySubmitted = await client.submit({ requestId: unique("tools-empty"), prompt: "no tools" });
      assert.equal(emptySubmitted.status, 202, emptySubmitted.text);
      const emptyRecord = await client.waitForTerminal(emptySubmitted.body.submissionId);
      assert.equal(emptyRecord.status, "done");
      const emptyPage = await client.tools(emptySubmitted.body.submissionId, { limit: 50 });
      assert.equal(emptyPage.status, 200, emptyPage.text);
      assert.deepEqual(emptyPage.body, { tools: [], nextCursor: null });

      // Script two sequential bash calls, then a final answer.
      const marker = randomUUID().slice(0, 8);
      const callA = `call_a_${marker}`;
      const callB = `call_b_${marker}`;
      const commandA = `echo tck-${marker}-a`;
      mock.setScript([
        { toolCalls: [{ id: callA, name: "bash", arguments: { command: commandA } }] },
        { toolCalls: [{ id: callB, name: "bash", arguments: { command: `echo tck-${marker}-b` } }] },
        { text: `tools-answer-${marker}` },
      ]);
      const submitted = await client.submit({ requestId: unique("tools"), prompt: "run two tools" });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      const record = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(record.status, "done", JSON.stringify(record).slice(0, 500));
      assertAnswer(record, `tools-answer-${marker}`, "tools run answer");

      const page = await client.tools(id, { limit: 50 });
      assert.equal(page.status, 200, page.text);
      assertToolPage(page.body, "tools default page");

      if (features.toolCallHistory === true) {
        assert.ok(
          page.body.tools.length >= 2,
          `expected two retained tool records, got ${page.body.tools.length}`,
        );
        const callIds = page.body.tools.map((tool) => tool.callId);
        assert.equal(new Set(callIds).size, callIds.length, "tool callIds must be unique");
        assert.ok(
          callIds.includes(callA) && callIds.includes(callB),
          `expected scripted callIds ${callA}/${callB}, got ${callIds.join(",")}`,
        );
        const toolA = page.body.tools.find((tool) => tool.callId === callA);
        assert.equal(toolA.name, "bash");
        assert.equal(toolA.arguments.command, commandA);

        if (features.toolCallPagination === true) {
          const first = await client.tools(id, { limit: 1 });
          assert.equal(first.status, 200, first.text);
          assertToolPage(first.body, "tools page 1");
          assert.equal(first.body.tools.length, 1);
          assert.ok(typeof first.body.nextCursor === "string" && first.body.nextCursor.length > 0);

          const firstAgain = await client.tools(id, { limit: 1 });
          assert.equal(firstAgain.status, 200, firstAgain.text);
          assert.deepEqual(firstAgain.body, first.body, "identical page requests must be stable");

          const second = await client.tools(id, { limit: 1, cursor: first.body.nextCursor });
          assert.equal(second.status, 200, second.text);
          assertToolPage(second.body, "tools page 2");
          assert.equal(second.body.tools.length, 1);
          assert.equal(second.body.nextCursor, null);

          assert.deepEqual(
            [first.body.tools[0].callId, second.body.tools[0].callId],
            page.body.tools.slice(0, 2).map((tool) => tool.callId),
            "cursor pages must not repeat or skip records",
          );
        }
      } else {
        assert.equal(page.body.tools.length, 0, "toolCallHistory=false must not expose records");
      }

      for (const query of ["limit=0", "limit=201", "limit=abc", "limit=1.5"]) {
        const response = await client.raw("GET", `/submissions/${id}/tools?${query}`);
        assertErrorResponse(response, 400, `tools ${query}`);
      }
      const badCursor = await client.raw("GET", `/submissions/${id}/tools?cursor=not-a-valid-cursor`);
      assertErrorResponse(badCursor, 400, "tools invalid cursor");
    });

    await sub("error bodies and status codes", async () => {
      const endpoints = [
        ["GET", "/health"],
        ["GET", "/readyz"],
        ["GET", "/capabilities"],
        ["POST", "/submissions"],
        ["GET", "/submissions/1"],
        ["GET", "/submissions/1/stream"],
        ["GET", "/submissions/1/tools"],
      ];
      for (const [method, path] of endpoints) {
        const body = method === "POST" ? {} : undefined;
        const missing = await client.raw(method, path, { auth: false, body });
        assertErrorResponse(missing, 401, `${method} ${path} missing bearer`);
        const wrong = await client.raw(method, path, {
          auth: false,
          headers: { authorization: "Bearer wrong-token-value" },
          body,
        });
        assertErrorResponse(wrong, 401, `${method} ${path} wrong bearer`);
      }

      const badBodies = [
        ["missing requestId", { prompt: "x" }],
        ["missing prompt", { requestId: unique("bad") }],
        ["blank prompt", { requestId: unique("bad"), prompt: "   " }],
        ["long requestId", { requestId: "r".repeat(201), prompt: "x" }],
      ];
      for (const [label, body] of badBodies) {
        const response = await client.submit(body);
        assertErrorResponse(response, 400, `submit ${label}`);
      }
      for (const aggregateId of ["UPPER", "", "-bad", "a_b", 123]) {
        const response = await client.submit({
          requestId: unique("bad-agg"),
          prompt: "x",
          aggregateId,
        });
        assertErrorResponse(response, 400, `submit aggregateId=${JSON.stringify(aggregateId)}`);
      }
      const badJson = await client.raw("POST", "/submissions", {
        rawBody: "{",
        headers: { "content-type": "application/json" },
      });
      assertErrorResponse(badJson, 400, "submit invalid JSON");

      const oversized = await client.raw("POST", "/submissions", {
        rawBody: JSON.stringify({ requestId: unique("oversize"), prompt: "x".repeat(70 * 1024) }),
        headers: { "content-type": "application/json" },
      });
      assertErrorResponse(oversized, 413, "submit oversized body");

      for (const [path, label] of [
        [`/submissions/${UNKNOWN_ID}`, "status"],
        [`/submissions/${UNKNOWN_ID}/stream`, "stream"],
        [`/submissions/${UNKNOWN_ID}/tools`, "tools"],
      ]) {
        const response = await client.raw("GET", path);
        assertErrorResponse(response, 404, `unknown submission ${label}`);
        assert.match(response.headers.get("content-type") ?? "", /application\/json/);
      }

      for (const [method, path, body] of [
        ["GET", "/does-not-exist"],
        ["POST", "/capabilities", {}],
        ["PUT", "/submissions", {}],
        ["DELETE", "/submissions/1"],
      ]) {
        const response = await client.raw(method, path, { body });
        assertErrorResponse(response, [404, 405], `${method} ${path}`);
      }
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 1 basic — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup1(t, adapter);
  });
}
