/**
 * TCK case group 9 — Compatibility / capabilities consistency, run black-box
 * against both adapters.
 *
 * Covers: v1 capability vocabulary; harness identity; /health and /readyz;
 * v1 consumer flow with additive tolerance; declared capabilities match measured
 * behaviour; unsupported features/endpoints fail cleanly and are not advertised.
 * Accepts protocolVersion "1" or "2" and a boolean or v2 enum `cancel`.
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

function unique(prefix) {
  return `${prefix}-${randomUUID()}`;
}

async function assertUnsupportedEndpoints(client, features) {
  // Unsupported v2 endpoints must fail cleanly (JSON 404/501), never 500/crash.
  const cancelAdvertised = features.cancel !== false && features.cancel !== undefined;
  if (!cancelAdvertised) {
    const response = await client.raw("POST", `/submissions/${UNKNOWN_ID}/cancel`, { body: {} });
    assertErrorResponse(response, [404, 501], "cancel endpoint when capability is false");
  }
  const inputAdvertised = ["approvals", "inputInjection", "subagentCalls", "eventWaits"].some(
    (key) => features[key] !== undefined && features[key] !== false,
  );
  if (!inputAdvertised) {
    // Structurally valid probe body: adapters that implement `input` answer 404 for the unknown
    // submission, while adapters without the method answer 501. Malformed bodies stay 400.
    const response = await client.raw("POST", `/submissions/${UNKNOWN_ID}/input`, {
      body: { idempotencyKey: "tck-probe", kind: "custom", target: "pi_probe", payload: null },
    });
    assertErrorResponse(response, [404, 501], "input endpoint without any input capability");
  }
}

async function runGroup9(t, adapter) {
  const runtime = await startRuntime(adapter);
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    await sub("capabilities vocabulary and harness identity", async () => {
      const response = await client.raw("GET", "/capabilities");
      assert.equal(response.status, 200, response.text);
      assert.match(response.headers.get("content-type") ?? "", /application\/json/);
      const capabilities = assertCapabilities(response.body, expectedHarness);
      assert.ok(
        ["1", "2"].includes(capabilities.protocolVersion),
        `protocolVersion must be "1" or "2": ${capabilities.protocolVersion}`,
      );
      if (!runtime.external) {
        // This group runs the default-off runtime: pending capabilities must be absent/false.
        for (const key of ["approvals", "subagentCalls", "eventWaits", "inputInjection", "handoff", "agentIdentity"]) {
          assert.ok(
            capabilities.features[key] === undefined || capabilities.features[key] === false,
            `default-off runtime must not declare ${key}`,
          );
        }
        // D3b `artifacts` is independent of durable pending and measured by all built-in adapters.
        assert.ok(
          capabilities.features.artifacts === undefined
          || capabilities.features.artifacts === true
          || capabilities.features.artifacts === false,
        );
        assert.equal(capabilities.features.submissionIdentity, true, "built-in adapter with durable state");
      }
    });

    await sub("health and readyz", async () => {
      const health = await client.raw("GET", "/health");
      assert.equal(health.status, 200, health.text);
      assert.equal(health.body?.state, "ready", JSON.stringify(health.body));
      assert.ok(typeof health.body?.harnessId === "string" && health.body.harnessId.length > 0);

      const ready = await client.raw("GET", "/readyz");
      assert.equal(ready.status, 200, ready.text);
      assert.equal(ready.body?.state, "ready", JSON.stringify(ready.body));
      assert.ok(typeof ready.body?.harnessId === "string" && ready.body.harnessId.length > 0);
    });

    await sub("v1 consumer flow with additive tolerance", async () => {
      const capsResponse = await client.raw("GET", "/capabilities");
      assert.equal(capsResponse.status, 200, capsResponse.text);
      assertCapabilities(capsResponse.body, expectedHarness);

      const requestId = unique("v1-consumer");
      const expected = unique("v1-answer");
      mock.setScript([{ text: expected, delayMs: 50 }]);
      // v1 ignores unknown fields; send one to model a newer additive v2 request field.
      const submitted = await client.submit({
        requestId,
        prompt: runtime.external ? "Reply with exactly: ok" : "tck v1 consumer",
        futureV2Field: { optional: true },
      });
      assert.equal(submitted.status, 202, submitted.text);
      assert.equal(submitted.body?.requestId, requestId);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);

      const record = await client.waitForTerminal(id);
      assert.equal(record.status, "done");
      assert.equal(record.submissionId, id);
      if (runtime.external) {
        assert.ok(extractAnswerText(record).length > 0, "external v1 consumer answer must be present");
      } else {
        assertAnswerContains(record, expected, "v1 consumer answer");
      }

      const stream = await client.stream(id, { timeoutMs: 15000 });
      assert.equal(stream.status, 200, stream.raw.slice(0, 500));
      assert.match(stream.contentType, /text\/event-stream/);
      assert.equal(stream.ended, true);
      assert.ok(stream.events.length >= 1);
      for (const event of stream.events) {
        assert.equal(event.event, "progress");
        assert.equal(event.data.submissionId, id);
        assert.ok(Number.isInteger(event.data.seq) && event.data.seq >= 0);
      }

      const tools = await client.tools(id, { limit: 50 });
      assert.equal(tools.status, 200, tools.text);
      assertToolPage(tools.body, "v1 consumer tools");
      if (!runtime.external) {
        assert.deepEqual(tools.body, { tools: [], nextCursor: null });
      }
    });

    await sub("declared capabilities match measured behaviour", async () => {
      const capsResponse = await client.raw("GET", "/capabilities");
      assert.equal(capsResponse.status, 200, capsResponse.text);
      const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
      const features = capabilities.features;

      if (runtime.external) {
        // The external target owns its model; scripted tool probes require TCK's mock LLM.
        await assertUnsupportedEndpoints(client, features);
        return;
      }

      const marker = randomUUID().slice(0, 8);
      const command = `echo tck-cap-${marker}`;
      mock.setScript([
        { toolCalls: [{ id: `call_cap_${marker}`, name: "bash", arguments: { command } }] },
        { text: `cap-answer-${marker}` },
      ]);
      const submitted = await client.submit({
        requestId: unique("cap-measure"),
        prompt: "run capability probe",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
      const record = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(record.status, "done", JSON.stringify(record).slice(0, 500));
      assertAnswerContains(record, `cap-answer-${marker}`, "capability probe answer");

      const pageResponse = await client.tools(id, { limit: 50 });
      assert.equal(pageResponse.status, 200, pageResponse.text);
      assertToolPage(pageResponse.body, "capability probe tools");

      if (features.toolCallHistory === true) {
        assert.ok(
          pageResponse.body.tools.length >= 1,
          "toolCallHistory=true must expose retained tool calls",
        );
        const tool =
          pageResponse.body.tools.find((record) => record.name === "bash") ??
          pageResponse.body.tools[0];
        assert.ok(tool, "expected a retained tool record");

        const argsInHistory =
          features.toolCallArguments === "history" || features.toolCallArguments === "live+history";
        if (argsInHistory) {
          assert.equal(typeof tool.arguments, "object");
          assert.equal(tool.arguments?.command, command, "declared history arguments missing");
        }

        const outputInHistory =
          features.toolCallOutput === "history" || features.toolCallOutput === "live+history";
        if (outputInHistory) {
          assert.ok(Array.isArray(tool.output) && tool.output.length > 0, "declared history output missing");
          const text = tool.output
            .map((part) => (typeof part?.text === "string" ? part.text : ""))
            .join("");
          assert.ok(
            text.includes(`tck-cap-${marker}`),
            `declared history output lacks tool output: ${text.slice(0, 200)}`,
          );
        }

        if (features.toolCallFullOutput === "path-only") {
          const bytes = await client.raw(
            "GET",
            `/submissions/${id}/tools/${encodeURIComponent(tool.callId)}/output`,
          );
          assertErrorResponse(bytes, [404, 405, 501], "path-only full output must not be served");
        }
      } else {
        assert.equal(
          pageResponse.body.tools.length,
          0,
          "toolCallHistory=false must not expose retained tool calls",
        );
      }

      await assertUnsupportedEndpoints(client, features);
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 9 compatibility/capabilities — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup9(t, adapter);
  });
}
