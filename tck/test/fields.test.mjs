/**
 * TCK case group 8 — Reserved fields (§7.1 `usage`, §7.2 `artifacts`, §7.3 `config`),
 * run black-box against both adapters.
 *
 * Capability-gated: `runUsage` shape on terminal GET, `config` echo and duplicate-requestId
 * admission rules (with an explicit skip for the `verify` branch when the adapter echoes only),
 * and §7.2 artifacts validation/passthrough plus the D3a `publish_artifact` flow. A producer that
 * declares `features.artifacts` must list only its own published artifacts on GET and serve their
 * bytes on §4.2; an undeclared producer must omit both (decision L as revised by Q25).
 * Runs with `VELA_DURABLE_PENDING=1` in spawned mode so `/input kind:"result"` and `call_agent`
 * are available for artifact passthrough checks.
 */
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { test } from "node:test";
import { configDigest, createConfigMount } from "../lib/config-mount.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  assertAnswerContains,
  assertCapabilities,
  assertErrorResponse,
  assertRunUsage,
} from "../lib/checks.mjs";
import { messagesText, newAggregate, toolMessagesText, unique } from "../lib/flow.mjs";

const SUBTEST_OPTIONS = { timeout: 30000 };
const MAX_ARTIFACT_BYTES = 64;
const MAX_ARTIFACT_TOTAL_BYTES = 128;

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
  const mount = await createConfigMount(t);
  // External verify targets can pre-mount the {} vector from v2 §7.3.1.
  const { ref: firstConfig } = await mount.write("rev_tck");
  const { ref: otherConfig } = await mount.write("rev_tck_other", { prompt: "Other revision" });
  const runtime = await startRuntime(adapter, {
    env: {
      VELA_DURABLE_PENDING: "1",
      VELA_CONFIG_DIR: mount.dir,
      // Small limits keep the over-limit cases fast; they apply to the artifact publish tests only.
      VELA_ARTIFACT_MAX_BYTES: String(MAX_ARTIFACT_BYTES),
      VELA_ARTIFACT_MAX_TOTAL_BYTES: String(MAX_ARTIFACT_TOTAL_BYTES),
    },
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
    const artifactsEnabled = features.artifacts === true;
    const assertPublishedArtifacts = (record, expected) => {
      if (artifactsEnabled) assert.deepEqual(record.artifacts, expected);
      else assert.equal("artifacts" in record, false);
    };
    if (artifactsEnabled) {
      assert.equal(features.artifacts, true);
    } else {
      assert.ok(
        features.artifacts === undefined || features.artifacts === false,
        `features.artifacts must be absent/false when unpublished (got ${JSON.stringify(features.artifacts)})`,
      );
    }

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
      const config = firstConfig;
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
        config: otherConfig,
      });
      assert.equal(duplicate.status, 202, duplicate.text);
      assert.equal(duplicate.body?.submissionId, id, "duplicate requestId must return existing submission");
      const afterDuplicate = await client.status(id);
      assert.equal(afterDuplicate.status, 200, afterDuplicate.text);
      assert.deepEqual(afterDuplicate.body.config, config, "duplicate requestId must not override config");

      if (features.configRevision === "echo") {
        // Echo accepts an opaque digest without a mounted revision.
        const second = { revisionId: `rev_${marker}_b`, digest: `opaque-${marker}` };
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
      const marker = randomUUID().slice(0, 8);
      const missingConfig = {
        revisionId: "rev_missing",
        digest: configDigest(JSON.stringify({ prompt: `Unmaterialized revision ${marker}` })),
      };
      const mismatched = await client.submit({
        requestId: unique("config-verify-mismatch"),
        aggregateId: newAggregate("configmissing"),
        prompt: "config verify",
        config: missingConfig,
      });
      assertErrorResponse(mismatched, 409, "verify new admission mismatch");
      assert.deepEqual(mismatched.body, { error: "config mismatch" });

      // Duplicate requestId still returns the existing submission without digest comparison/409.
      if (!runtime.external) mock.setScript([{ text: `verify-answer-${marker}` }]);
      const requestId = unique("config-verify");
      const aggregateId = newAggregate("configverify");
      const submitted = await client.submit({
        requestId,
        aggregateId,
        prompt: "config verify existing",
        config: firstConfig,
      });
      assert.equal(submitted.status, 202, submitted.text);
      const duplicate = await client.submit({
        requestId,
        aggregateId,
        prompt: "ignored",
        config: missingConfig,
      });
      assert.equal(duplicate.status, 202, duplicate.text);
      assert.equal(duplicate.body?.submissionId, submitted.body.submissionId);
      const record = await client.waitForTerminal(submitted.body.submissionId);
      assert.deepEqual(record.config, firstConfig);
    });

    await sub("artifacts result validation, passthrough and GET exposure rules", async (subT) => {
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
      assertPublishedArtifacts(pendingRecord, []);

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
      assertPublishedArtifacts(afterInvalid.body, []);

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
      assertPublishedArtifacts(done, []);
      assert.equal(JSON.stringify(done.artifacts ?? []).includes(resultArtifacts[0].uri), false);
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
      assertPublishedArtifacts(freeDone, []);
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
      assertPublishedArtifacts(pendingRecord, []);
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
      assertPublishedArtifacts(done, []);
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
      assertPublishedArtifacts(done, []);
    });

    await sub("publish_artifact publishes immutable bytes and GET/content expose them", async (subT) => {
      if (!artifactsEnabled) {
        subT.skip("adapter does not declare features.artifacts");
        return;
      }
      if (runtime.external) {
        subT.skip("external target owns its model; scripted publish probe is unavailable");
        return;
      }
      const marker = randomUUID().slice(0, 8);
      const body = `hello-artifact-${marker}`;
      const digest = `sha256:${createHash("sha256").update(body).digest("hex")}`;
      mock.setScript([
        {
          toolCalls: [{
            id: `write_${marker}`,
            name: "bash",
            arguments: { command: `printf '%s' '${body}' > report.txt` },
          }],
        },
        {
          toolCalls: [{
            id: `publish_${marker}`,
            name: "publish_artifact",
            arguments: { path: "report.txt" },
          }],
        },
        {
          toolCalls: [{
            id: `mutate_${marker}`,
            name: "bash",
            arguments: { command: "printf changed > report.txt" },
          }],
        },
        { text: `published-ok-${marker}` },
      ]);
      const submitted = await client.submit({
        requestId: unique("publish-artifact"),
        aggregateId: newAggregate("publish"),
        prompt: "publish a report",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const id = submitted.body.submissionId;
      const done = await client.waitForTerminal(id, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `published-ok-${marker}`, "publish answer");
      assert.equal(done.artifacts.length, 1, JSON.stringify(done.artifacts));
      const artifact = done.artifacts[0];
      assert.match(artifact.uri, /^vela-runtime-artifact:art_[A-Za-z0-9_-]{1,64}$/);
      assert.equal(artifact.name, "report.txt");
      assert.equal(artifact.mediaType, "text/plain");
      assert.equal(artifact.size, Buffer.byteLength(body));
      assert.equal(artifact.digest, digest);

      const artifactId = artifact.uri.slice("vela-runtime-artifact:".length);
      const contentPath = `/submissions/${id}/artifacts/${artifactId}/content`;
      const content = await client.raw("GET", contentPath);
      assert.equal(content.status, 200, content.text);
      assert.equal(content.text, body, "content must be the published bytes, not the mutated source");
      assert.equal(content.headers.get("content-type"), "text/plain");
      assert.equal(content.headers.get("content-length"), String(Buffer.byteLength(body)));
      assert.equal(content.headers.get("x-content-type-options"), "nosniff");
      assert.equal(content.headers.get("digest"), digest);
      assert.equal(content.headers.get("repr-digest"), digest);

      // Published records and bytes survive a runtime restart (crash/replay durability).
      await runtime.restart();
      client = runtime.client;
      const restarted = runtime.client;
      const afterRestart = await restarted.status(id);
      assert.equal(afterRestart.status, 200, afterRestart.text);
      assert.deepEqual(afterRestart.body.artifacts, done.artifacts, "restart must not duplicate records");
      const contentAgain = await restarted.raw("GET", contentPath);
      assert.equal(contentAgain.status, 200, contentAgain.text);
      assert.equal(contentAgain.text, body);
      const unknown = await restarted.raw("GET", `/submissions/${id}/artifacts/art_unknown/content`);
      assert.equal(unknown.status, 404, unknown.text);
    });

    await sub("publish_artifact rejects escapes, directories and oversized files", async (subT) => {
      if (!artifactsEnabled) {
        subT.skip("adapter does not declare features.artifacts");
        return;
      }
      if (runtime.external) {
        subT.skip("external target owns its model; scripted publish probe is unavailable");
        return;
      }
      const cases = [
        {
          label: "outside",
          setup: "printf x > ../outside.txt",
          path: "../outside.txt",
          code: "path_outside_workspace",
        },
        {
          label: "symlink",
          setup: "printf x > ../outside.txt && ln -s ../outside.txt escape.txt",
          path: "escape.txt",
          code: "path_outside_workspace",
        },
        {
          label: "directory",
          setup: "mkdir -p artifact-dir",
          path: "artifact-dir",
          code: "not_a_regular_file",
        },
        {
          label: "oversize",
          setup: "head -c 200 /dev/zero > big.bin",
          path: "big.bin",
          code: "artifact_too_large",
        },
      ];
      for (const testCase of cases) {
        const marker = randomUUID().slice(0, 8);
        mock.setScript([
          {
            toolCalls: [{
              id: `setup-${testCase.label}-${marker}`,
              name: "bash",
              arguments: { command: testCase.setup },
            }],
          },
          {
            toolCalls: [{
              id: `publish-${testCase.label}-${marker}`,
              name: "publish_artifact",
              arguments: { path: testCase.path },
            }],
          },
          (call) => ({
            text: toolMessagesText(call).includes(testCase.code)
              ? `saw-${testCase.code}-${marker}`
              : `missing-${testCase.code}-${marker}`,
          }),
        ]);
        const submitted = await client.submit({
          requestId: unique(`publish-${testCase.label}`),
          aggregateId: newAggregate(`publish-${testCase.label}`),
          prompt: `publish ${testCase.label}`,
        });
        assert.equal(submitted.status, 202, submitted.text);
        const done = await client.waitForTerminal(submitted.body.submissionId, { timeoutMs: 25000 });
        assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
        assertAnswerContains(done, `saw-${testCase.code}-${marker}`, `${testCase.label} rejection`);
        assert.deepEqual(done.artifacts, [], `${testCase.label} must not publish an artifact`);
      }
    });

    await sub("publish_artifact duplicate names create independent artifacts", async (subT) => {
      if (!artifactsEnabled) {
        subT.skip("adapter does not declare features.artifacts");
        return;
      }
      if (runtime.external) {
        subT.skip("external target owns its model; scripted publish probe is unavailable");
        return;
      }
      const marker = randomUUID().slice(0, 8);
      mock.setScript([
        {
          toolCalls: [{
            id: `setup-dup-${marker}`,
            name: "bash",
            arguments: { command: "printf one > a.txt; printf two > b.txt" },
          }],
        },
        {
          toolCalls: [{
            id: `publish-a-${marker}`,
            name: "publish_artifact",
            arguments: { path: "a.txt", name: "report.txt" },
          }],
        },
        {
          toolCalls: [{
            id: `publish-b-${marker}`,
            name: "publish_artifact",
            arguments: { path: "b.txt", name: "report.txt" },
          }],
        },
        { text: `duplicate-ok-${marker}` },
      ]);
      const submitted = await client.submit({
        requestId: unique("publish-duplicate"),
        aggregateId: newAggregate("publish-duplicate"),
        prompt: "publish two files with the same name",
      });
      assert.equal(submitted.status, 202, submitted.text);
      const done = await client.waitForTerminal(submitted.body.submissionId, { timeoutMs: 25000 });
      assert.equal(done.status, "done", JSON.stringify(done).slice(0, 500));
      assertAnswerContains(done, `duplicate-ok-${marker}`, "duplicate publish answer");
      assert.equal(done.artifacts.length, 2);
      assert.deepEqual(done.artifacts.map((entry) => entry.name), ["report.txt", "report.txt"]);
      assert.notEqual(done.artifacts[0].uri, done.artifacts[1].uri);
      assert.notEqual(done.artifacts[0].digest, done.artifacts[1].digest);
      assert.deepEqual(done.artifacts.map((entry) => entry.size), [3, 3]);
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
