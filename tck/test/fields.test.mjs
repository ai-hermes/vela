/**
 * TCK case group 8 — Reserved fields (§7.1 `usage`, §7.2 `artifacts`, §7.3 `config`),
 * run black-box against both adapters.
 *
 * Capability-gated: `runUsage` shape on terminal GET, `config` echo and duplicate-requestId
 * admission rules (with an explicit skip for the `verify` branch when the adapter echoes only),
 * and §7.2 artifacts validation/passthrough per decision L (`features.artifacts` absent/false, GET
 * never exposes `artifacts`, `/input kind:"result"` strict validation, `call_agent` extra fields
 * dropped without failure, model free text never parsed as refs).
 * Runs with `VELA_DURABLE_PENDING=1` in spawned mode so `/input kind:"result"` and `call_agent`
 * are available for artifact passthrough checks.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
  assertRunUsage,
} from "../lib/checks.mjs";
import { messagesText, newAggregate, unique } from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 30000 };

function artifactInput(uri = "s3://bucket/artifacts/report.pdf") {
  return {
    uri,
    mediaType: "application/pdf",
    name: "report.pdf",
    size: 182044,
    digest: "sha256:abc123",
  };
}

async function runGroup8(t, adapter) {
  const runtime = await startRuntime(adapter, { env: { VELA_DURABLE_PENDING: "1" } });
  const { client, mock } = runtime;
  const expectedHarness = runtime.harness ?? adapter;
  const sub = (name, fn) => t.test(name, SUBTEST_OPTIONS, fn);

  try {
    const capsResponse = await client.raw("GET", "/capabilities");
    assert.equal(capsResponse.status, 200, capsResponse.text);
    const capabilities = assertCapabilities(capsResponse.body, expectedHarness);
    const features = capabilities.features;
    assert.ok(
      features.artifacts === undefined || features.artifacts === false,
      `features.artifacts must be absent/false per decision L (got ${JSON.stringify(features.artifacts)})`,
    );

    await sub("runUsage shape on terminal GET", async (subT) => {
      if (features.runUsage !== "final" && features.runUsage !== "live+final") {
        subT.skip(`adapter does not advertise runUsage final/live+final (${JSON.stringify(features.runUsage)})`);
        return;
      }
      if (runtime.external) {
        const submitted = await client.submit({ requestId: unique("usage-ext"), prompt: "Reply with ok" });
        assert.equal(submitted.status, 202, submitted.text);
        const record = await client.waitForTerminal(submitted.body.submissionId);
        if (record.usage === undefined) {
          subT.skip("external target reported no usage for its model");
          return;
        }
        assertRunUsage(record.usage, "external usage");
        return;
      }
      const marker = randomUUID().slice(0, 8);
      mock.setScript([{
        text: `usage-answer-${marker}`,
        usage: { prompt_tokens: 12, completion_tokens: 7, total_tokens: 19 },
      }]);
      const submitted = await client.submit({
        requestId: unique("usage"),
        aggregateId: newAggregate("usage"),
        prompt: "report usage",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const record = await client.waitForTerminal(submitted.body.submissionId);
      assert.equal(record.status, "done", JSON.stringify(record).slice(0, 500));
      assertAnswerContains(record, `usage-answer-${marker}`, "usage answer");
      assertRunUsage(record.usage, "terminal usage");
      assert.equal(record.usage.length, 1);
      assert.ok(record.usage[0].inputTokens > 0, "mock prompt tokens must be reported");
      assert.ok(record.usage[0].outputTokens > 0, "mock completion tokens must be reported");
      assert.equal(record.usage[0].requests, 1);
      assert.equal("cachedInputTokens" in record.usage[0], false);
      assert.equal("reasoningTokens" in record.usage[0], false);
    });

    await sub("config echo and duplicate requestId admission", async (subT) => {
      if (features.configRevision !== "echo" && features.configRevision !== "verify") {
        if (!runtime.external) {
          const marker = randomUUID().slice(0, 8);
          mock.setScript([{ text: `no-config-${marker}` }]);
          const submitted = await client.submit({
            requestId: unique("no-config"),
            prompt: "config ignored",
            config: { revisionId: "rev_unused", digest: "sha256:unused" },
          });
          assert.equal(submitted.status, 202, submitted.text);
          const record = await client.waitForTerminal(submitted.body.submissionId);
          assert.equal("config" in record, false, "configRevision unsupported must not echo config");
        }
        subT.skip(`adapter does not advertise configRevision (${JSON.stringify(features.configRevision)})`);
        return;
      }

      const marker = randomUUID().slice(0, 8);
      const config = { revisionId: `rev_${marker}`, digest: `sha256:first-${marker}` };
      if (!runtime.external) mock.setScript([{ text: `config-answer-${marker}` }]);
      const requestId = unique("config");
      const aggregateId = newAggregate("config");
      const submitted = await client.submit({
        requestId,
        aggregateId,
        prompt: runtime.external ? "Reply with ok" : "config echo",
        config,
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const immediate = await client.status(id);
      assert.equal(immediate.status, 200, immediate.text);
      assert.deepEqual(immediate.body.config, config, "immediate GET must echo the exact config");

      const terminal = await client.waitForTerminal(id);
      assert.deepEqual(terminal.config, config, "terminal GET must echo the exact config");

      // Duplicate requestId: idempotency wins even when config differs; never 409 and never override.
      const duplicate = await client.submit({
        requestId,
        aggregateId,
        prompt: "ignored duplicate",
        config: { revisionId: `rev_other_${marker}`, digest: "sha256:other" },
      });
      assert.equal(duplicate.status, 202, duplicate.text);
      assert.equal(duplicate.body?.submissionId, id, "duplicate requestId must return existing submission");
      const afterDuplicate = await client.status(id);
      assert.equal(afterDuplicate.status, 200, afterDuplicate.text);
      assert.deepEqual(afterDuplicate.body.config, config, "duplicate requestId must not override config");

      if (features.configRevision === "echo") {
        // A new admission under echo mode simply echoes its own config ref.
        const second = { revisionId: `rev_${marker}_b`, digest: `sha256:second-${marker}` };
        if (!runtime.external) mock.setScript([{ text: `config-answer-b-${marker}` }]);
        const admitted = await client.submit({
          requestId: unique("config-b"),
          aggregateId: newAggregate("configb"),
          prompt: runtime.external ? "Reply with ok" : "config echo b",
          config: second,
        });
        assert.equal(admitted.status, 202, admitted.text);
        assert.notEqual(admitted.body?.submissionId, id);
        const secondRecord = await client.waitForTerminal(admitted.body.submissionId);
        assert.deepEqual(secondRecord.config, second);
      }
    });

    await sub("config verify mismatch on new admission", async (subT) => {
      if (features.configRevision !== "verify") {
        subT.skip(
          `verify branch skipped: adapter advertises configRevision=${JSON.stringify(features.configRevision)} (echo mode does not verify digests)`,
        );
        return;
      }
      // Verify branch is only reachable for a producer that can materialize config digests.
      // Per §7.3, a new admission with a mismatched digest must answer 409.
      const mismatched = await client.submit({
        requestId: unique("config-verify-mismatch"),
        prompt: "config verify",
        config: { revisionId: "rev_verify", digest: "sha256:definitely-mismatched" },
      });
      assertErrorResponse(mismatched, 409, "verify new admission mismatch");

      // Duplicate requestId still returns the existing submission without digest comparison/409.
      const marker = randomUUID().slice(0, 8);
      const config = { revisionId: `rev_${marker}`, digest: `sha256:first-${marker}` };
      if (!runtime.external) mock.setScript([{ text: `verify-answer-${marker}` }]);
      const requestId = unique("config-verify");
      const aggregateId = newAggregate("configverify");
      const submitted = await client.submit({
        requestId,
        aggregateId,
        prompt: "config verify existing",
        config,
      });
      if (submitted.status === 202) {
        const duplicate = await client.submit({
          requestId,
          aggregateId,
          prompt: "ignored",
          config: { revisionId: "rev_changed", digest: "sha256:changed" },
        });
        assert.equal(duplicate.status, 202, duplicate.text);
        assert.equal(duplicate.body?.submissionId, submitted.body.submissionId);
      }
    });

    await sub("artifacts result validation, passthrough and GET omission", async (subT) => {
      if (runtime.external) {
        subT.skip("external target owns its model; artifact passthrough requires a scripted pending");
        return;
      }
      assert.equal(
        features.subagentCalls,
        true,
        "VELA_DURABLE_PENDING=1 runtime must advertise subagentCalls for artifact passthrough checks",
      );

      const marker = randomUUID().slice(0, 8);
      const callId = `call_artifacts_${marker}`;
      const inputArtifacts = [{
        uri: `s3://bucket/${marker}/task.txt`,
        mediaType: "text/plain",
        name: "task.txt",
      }];
      const resultArtifacts = [artifactInput(`s3://bucket/${marker}/report.pdf`)];
      const outputMarker = `result-${marker}`;
      mock.setScript([
        {
          toolCalls: [{
            id: callId,
            name: "call_agent",
            arguments: { agent: "analyst", prompt: `produce ${marker}`, artifacts: inputArtifacts },
          }],
        },
        (call) => ({
          text: messagesText(call).includes(outputMarker)
            && messagesText(call).includes(resultArtifacts[0].uri)
            ? `artifacts-seen-${marker}`
            : `artifacts-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("artifacts"),
        aggregateId: newAggregate("artifacts"),
        prompt: "delegate with artifacts",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "subagent_call");
      assert.deepEqual(pending.arguments.artifacts, inputArtifacts, "pending must preserve artifacts refs");
      assert.equal("artifacts" in pendingRecord, false, "GET must never expose artifacts");

      // call_agent schema advertises the fixed §4.5 artifacts field.
      const offeredTools = mock.calls[0]?.body?.tools ?? [];
      const callAgentTool = offeredTools.find((tool) => (tool?.function?.name ?? tool?.name) === "call_agent");
      assert.ok(callAgentTool, "call_agent tool schema must be offered to the model");
      const parameters = callAgentTool.function?.parameters ?? callAgentTool.parameters;
      assert.ok(parameters?.properties?.artifacts, "call_agent schema must include artifacts");
      assert.equal(parameters.properties.artifacts.type, "array");
      assert.equal(parameters.properties.artifacts.maxItems, 64);
      assert.deepEqual(parameters.properties.artifacts.items.required, ["uri"]);

      const invalidBodies = [
        ["too-many-artifacts", {
          output: "x",
          artifacts: Array.from({ length: 65 }, (_, index) => ({ uri: `s3://bucket/${index}` })),
        }, /artifacts/],
        ["oversize-artifact", {
          output: "x",
          artifacts: [{ uri: `s3://bucket/${"a".repeat(2200)}` }],
        }, /artifacts/],
        ["unknown-artifact-field", {
          output: "x",
          artifacts: [{ uri: "s3://bucket/x", extra: true }],
        }, /Unknown .*artifacts/],
        ["missing-artifact-uri", {
          output: "x",
          artifacts: [{}],
        }, /artifacts/],
        ["unknown-result-payload-field", {
          output: "x",
          artifacts: resultArtifacts,
          extra: true,
        }, /Unknown payload field/],
      ];
      for (const [label, payload, pattern] of invalidBodies) {
        const response = await client.raw("POST", `/submissions/${id}/input`, {
          body: {
            idempotencyKey: unique(label),
            kind: "result",
            target: pending.id,
            payload,
          },
        });
        assertErrorResponse(response, 400, label);
        assert.match(response.body.error, pattern, label);
      }
      const afterInvalid = await client.status(id);
      assert.ok(
        (afterInvalid.body.pendingInputs ?? []).some((entry) => entry.id === pending.id),
        "rejected artifact payloads must leave the pending unresolved",
      );
      assert.equal("artifacts" in afterInvalid.body, false);

      const validBody = {
        idempotencyKey: unique("artifacts-result"),
        kind: "result",
        target: pending.id,
        payload: { output: { answer: outputMarker }, artifacts: resultArtifacts },
      };
      const accepted = await client.raw("POST", `/submissions/${id}/input`, { body: validBody });
      assert.equal(accepted.status, 202, accepted.text);
      const replay = await client.raw("POST", `/submissions/${id}/input`, { body: validBody });
      assert.equal(replay.status, 202, replay.text);
      assert.deepEqual(replay.body, accepted.body);

      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `artifacts-seen-${marker}`, "artifact result answer");
      assert.equal("artifacts" in done, false, "GET must never expose artifacts");
      assert.match(messagesText(mock.calls.at(-1)), new RegExp(resultArtifacts[0].uri));

      // Model free text that looks like an artifact JSON object is never parsed into artifacts.
      const freeUri = `s3://bucket/${marker}/free-text.pdf`;
      mock.setScript([{
        text: JSON.stringify({ answer: "free-text", artifacts: [{ uri: freeUri }] }),
      }]);
      const free = await client.submit({
        requestId: unique("artifacts-free-text"),
        aggregateId: newAggregate("artifacts-free-text"),
        prompt: "return JSON text",
      });
      assert.equal(free.status, 202, free.text);
      const freeDone = await client.waitForTerminal(free.body.submissionId, { timeoutMs: 25000 });
      assert.equal(freeDone.status, "done", JSON.stringify(freeDone).slice(0, 500));
      assert.equal("artifacts" in freeDone, false, "free text must not become artifacts");
    });

    await sub("call_agent extra artifact fields are dropped without failure", async (subT) => {
      if (runtime.external) {
        subT.skip("external target owns its model; scripted call_agent probe is unavailable");
        return;
      }
      assert.equal(features.subagentCalls, true, "requires subagentCalls for call_agent passthrough");
      const marker = randomUUID().slice(0, 8);
      const callId = `call_extra_artifacts_${marker}`;
      const uri = `s3://bucket/${marker}/extra.txt`;
      const outputMarker = `extra-result-${marker}`;
      mock.setScript([
        {
          toolCalls: [{
            id: callId,
            name: "call_agent",
            arguments: {
              agent: "analyst",
              prompt: `extra fields ${marker}`,
              artifacts: [{ uri, mediaType: "text/plain", extra: "dropped", nested: { nope: 1 } }],
            },
          }],
        },
        (call) => ({
          text: messagesText(call).includes(outputMarker)
            ? `extra-ok-${marker}`
            : `extra-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("artifacts-extra"),
        aggregateId: newAggregate("artifacts-extra"),
        prompt: "delegate with extra artifact fields",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body?.submissionId;
      const pendingRecord = await client.waitForPending(id, { count: 1, timeoutMs: 20000 });
      const pending = pendingRecord.pendingInputs[0];
      assert.equal(pending.kind, "subagent_call");
      assert.deepEqual(
        pending.arguments.artifacts,
        [{ uri, mediaType: "text/plain" }],
        "extra artifact item fields must be dropped and the call must still park",
      );
      assert.equal("artifacts" in pendingRecord, false);
      const accepted = await client.raw("POST", `/submissions/${id}/input`, {
        body: {
          idempotencyKey: unique("artifacts-extra-result"),
          kind: "result",
          target: pending.id,
          payload: { output: outputMarker },
        },
      });
      assert.equal(accepted.status, 202, accepted.text);
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `extra-ok-${marker}`, "extra-fields call answer");
      assert.equal("artifacts" in done, false, "GET must never expose artifacts");
    });

    await sub("call_agent invalid artifact bounds fail without parking", async (subT) => {
      if (runtime.external) {
        subT.skip("external target owns its model; scripted call_agent probe is unavailable");
        return;
      }
      assert.equal(features.subagentCalls, true, "requires subagentCalls for call_agent validation");
      const marker = randomUUID().slice(0, 8);
      mock.setScript([
        {
          toolCalls: [{
            id: `call_bad_artifacts_${marker}`,
            name: "call_agent",
            arguments: {
              agent: "analyst",
              prompt: "invalid artifacts",
              artifacts: [{ uri: `s3://bucket/${"a".repeat(2200)}` }],
            },
          }],
        },
        (call) => ({
          text: messagesText(call).includes("invalid_artifacts")
            ? `invalid-artifacts-seen-${marker}`
            : `invalid-artifacts-missing-${marker}`,
        }),
      ]);
      const submitted = await client.submit({
        requestId: unique("bad-artifacts"),
        aggregateId: newAggregate("badart"),
        prompt: "delegate with invalid artifacts",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const done = await client.waitForTerminal(submitted.body.submissionId, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `invalid-artifacts-seen-${marker}`, "invalid artifacts error");
      assert.ok(
        !Array.isArray(done.pendingInputs) || done.pendingInputs.length === 0,
        "invalid call_agent artifacts must not park a pending input",
      );
      assert.equal("artifacts" in done, false);
    });
  } finally {
    await runtime.stop();
  }
}

for (const adapter of configuredTargets()) {
  test(`TCK group 8 reserved fields (usage/config/artifacts) — ${adapter}`, { timeout: 180000 }, async (t) => {
    await runGroup8(t, adapter);
  });
}
