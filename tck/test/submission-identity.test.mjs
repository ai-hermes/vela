import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join } from "node:path";
import { test } from "node:test";
import { assertCapabilities, assertErrorResponse } from "../lib/checks.mjs";
import { configuredTargets, DEFAULT_DATABASE_URL, startRuntime } from "../lib/runtime-process.mjs";

const identity = { tenantId: " 租户-tck ", agentId: "9AbCdEf0-1234-4567-8aBb-0123456789AB" };
const otherIdentity = { tenantId: "other-tenant-tck", agentId: "aabbccdd-1234-4567-8abb-0123456789ab" };

// §7.5 keeps identity private on HTTP. Inspect durable state only for runtimes the TCK spawned.
async function storedIdentity(runtime, { requestId, aggregateId }, submissionId) {
  if (runtime.adapter === "pi-durable") {
    const require = createRequire(new URL("../../runtime/package.json", import.meta.url));
    const { Client, escapeIdentifier } = require("pg");
    const db = new Client({
      connectionString: process.env.TCK_DATABASE_URL?.trim() || DEFAULT_DATABASE_URL,
      connectionTimeoutMillis: 5000,
      statement_timeout: 5000,
    });
    try {
      await db.connect();
      const schema = escapeIdentifier(runtime.schema);
      const { rows } = await db.query(
        `SELECT r.content FROM ${schema}.documents d
          JOIN ${schema}.document_revisions r ON r.harness_id = d.harness_id AND r.document_id = d.id
          WHERE d.harness_id = $1 AND d.kind = 'vela.submission-identity' AND d.key_value = $2`,
        [runtime.harnessId, String(submissionId)],
      );
      assert.equal(rows.length, 1, "expected one Pi submission identity");
      const { tenantIdJson, agentId } = rows[0].content;
      return { tenantId: JSON.parse(tenantIdJson), agentId };
    } finally {
      await db.end();
    }
  }
  if (runtime.adapter === "openai-agents") {
    const path = join(runtime.stateDir, "openai-agents", aggregateId, "submissions.json");
    const records = JSON.parse(await readFile(path, "utf8"));
    const record = records.find((entry) => entry.submissionId === submissionId);
    assert.ok(record, "expected a persisted OpenAI Agents submission");
    return { tenantId: record.tenantId, agentId: record.agentId };
  }
  assert.equal(runtime.adapter, "langgraph");
  const key = Buffer.from(requestId).toString("base64url");
  const path = join(runtime.stateDir, "requests", `${key}.json`);
  const { submissionId: storedId, tenantIdJson, agentId } = JSON.parse(await readFile(path, "utf8"));
  assert.equal(storedId, submissionId);
  return { tenantId: JSON.parse(tenantIdJson), agentId };
}

for (const adapter of configuredTargets()) {
  test(`${adapter} v2 §7.5 submission identity`, { timeout: 60_000 }, async (t) => {
    const runtime = await startRuntime(adapter, { script: { text: "identity accepted" } });
    t.after(() => runtime.stop());
    const capabilities = await runtime.client.raw("GET", "/capabilities");
    assert.equal(capabilities.status, 200, capabilities.text);
    const { features } = assertCapabilities(capabilities.body, runtime.harness);
    if (features.submissionIdentity !== true) {
      t.skip("adapter does not declare features.submissionIdentity");
      return;
    }

    const request = {
      requestId: `identity-${randomUUID()}`,
      aggregateId: `identity-${randomUUID()}`,
      prompt: "Reply with exactly: ok",
    };

    await t.test("validates identity only on new admission", async () => {
      for (const invalid of [
        { tenantId: identity.tenantId },
        { agentId: identity.agentId },
        { ...identity, tenantId: 123 },
        { ...identity, agentId: null },
        { ...identity, tenantId: "\t\u3000" },
        { ...identity, agentId: " " },
        { ...identity, tenantId: "界".repeat(43) },
        { ...identity, agentId: "not-a-uuid" },
      ]) {
        const response = await runtime.client.submit({ ...request, ...invalid });
        assertErrorResponse(response, 400, `invalid identity ${JSON.stringify(invalid)}`);
      }
    });

    const submitted = await runtime.client.submit({ ...request, ...identity });
    assert.equal(submitted.status, 202, submitted.text);
    const id = submitted.body?.submissionId;
    assert.ok(Number.isSafeInteger(id) && id > 0, submitted.text);
    const done = await runtime.client.waitForTerminal(id);
    assert.equal(done.status, "done");
    assert.equal(Object.hasOwn(done, "tenantId"), false);
    assert.equal(Object.hasOwn(done, "agentId"), false);

    async function assertReplay(fields) {
      const replay = await runtime.client.submit({ ...request, ...fields });
      assert.equal(replay.status, 202, replay.text);
      assert.equal(replay.body?.submissionId, id);
      assert.equal(replay.body?.requestId, request.requestId);
    }

    await t.test("deduplicates replay before comparing or validating identity", async () => {
      await assertReplay(otherIdentity);
      await assertReplay({ tenantId: null });
    });

    await t.test("preserves the original identity through restart and replay", async (subT) => {
      if (runtime.external) {
        subT.skip("process restart requires a TCK-spawned runtime");
        return;
      }
      await runtime.restart();
      await assertReplay(otherIdentity);
      assert.deepEqual(await storedIdentity(runtime, request, id), identity);
      assert.equal(runtime.mock.calls.length, 1, "replay must not run the model again");
    });
  });
}
