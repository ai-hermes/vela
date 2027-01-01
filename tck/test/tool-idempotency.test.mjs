import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { startIdempotencyMcp } from "../fixtures/idempotency-mcp.mjs";
import { toolMessagesText } from "../lib/flow.mjs";
import { configuredTargets, startRuntime, TCK_TENANT_ID } from "../lib/runtime-process.mjs";

const targets = process.env.TCK_TARGET_URL?.trim() ? [] : configuredTargets();
const warningEvent = "tool_idempotency_disabled";
const callId = "call_tck_record";
const request = { requestId: "tck-idempotency", aggregateId: "tck-aggregate", prompt: "Call the record tool" };
const identity = { tenantId: " 租户-tck ", agentId: "9AbCdEf0-1234-4567-8aBb-0123456789AB" };
const otherIdentity = { tenantId: "other-tenant-tck", agentId: "aabbccdd-1234-4567-8abb-0123456789ab" };

function recordToolScript() {
  return [
    { toolCalls: [{ id: callId, name: "mcp_tck_record", arguments: {} }] },
    { text: "done" },
  ];
}

function expectedDelivery({ tenantId, agentId }) {
  const key = createHash("sha256")
    .update(JSON.stringify([tenantId, agentId, request.aggregateId, request.requestId, callId]))
    .digest("hex");
  return { header: key, meta: key };
}

for (const adapter of targets) {
  test(`${adapter} warns once at startup when tool identity is missing`, { timeout: 45_000 }, async (t) => {
    const runtime = await startRuntime(adapter, { env: { VELA_AGENT_ID: undefined } });
    t.after(() => runtime.stop());
    const warnings = runtime.stderr().split("\n").filter((line) => line.includes(warningEvent));
    assert.equal(warnings.length, 1);
    const { message } = JSON.parse(warnings[0]);
    assert.match(message, /uses submission identity .* from the control plane when available/);
    assert.match(message, /VELA_TENANT_ID and VELA_AGENT_ID fallback is unavailable for submissions without stored identity/);
  });
}

test("Pi sends a scoped idempotency key to MCP with the default TCK identity", {
  skip: !targets.includes("pi-durable"),
  timeout: 45_000,
}, async (t) => {
  const mcp = await startIdempotencyMcp(t);
  const runtime = await startRuntime("pi-durable", { env: mcp.env, script: recordToolScript() });
  try {
    assert.doesNotMatch(runtime.stderr(), new RegExp(warningEvent));
    const response = await runtime.client.submit(request);
    assert.equal(response.status, 202, response.text);
    const terminal = await runtime.client.waitForTerminal(response.body.submissionId);
    assert.equal(terminal.status, "done");
    assert.deepEqual(mcp.calls, [expectedDelivery({ tenantId: TCK_TENANT_ID, agentId: runtime.harnessId })]);
  } finally {
    await runtime.stop();
  }
});

test("Pi isolates MCP keys for two dedicated runtimes with the same template settings", {
  skip: !targets.includes("pi-durable"), timeout: 45_000,
}, async (t) => {
  const mcp = await startIdempotencyMcp(t);
  const env = { ...mcp.env, VELA_TENANT_ID: undefined, VELA_AGENT_ID: undefined };

  for (const pair of [identity, otherIdentity]) {
    const runtime = await startRuntime("pi-durable", { env, script: recordToolScript() });
    try {
      const submitted = await runtime.client.submit({ ...request, ...pair });
      assert.equal(submitted.status, 202, submitted.text);
      const done = await runtime.client.waitForTerminal(submitted.body.submissionId);
      assert.equal(done.status, "done");
    } finally {
      await runtime.stop();
    }
  }

  assert.deepEqual(mcp.calls, [expectedDelivery(identity), expectedDelivery(otherIdentity)]);
  assert.equal(mcp.effectCount, 2, "identical arguments under distinct keys must produce two effects");
});

test("Pi reuses the MCP key after SIGKILL and the downstream deduplicates the approved replay", {
  skip: !targets.includes("pi-durable"), timeout: 60_000,
}, async (t) => {
  const mcp = await startIdempotencyMcp(t, { holdFirstReply: true });
  const leaseMs = 5000;
  const runtime = await startRuntime("pi-durable", {
    env: { ...mcp.env, VELA_DURABLE_PENDING: "1", VELA_LEASE_MS: leaseMs, VELA_MCP_TIMEOUT_MS: 30000 },
    script: recordToolScript(),
  });
  try {
    const submitted = await runtime.client.submit({ ...request, ...identity });
    assert.equal(submitted.status, 202, submitted.text);
    const { submissionId } = submitted.body;
    const epoch = runtime.health.epoch;
    await mcp.waitForFirstDelivery();
    const delivery = expectedDelivery(identity);
    assert.deepEqual(mcp.calls, [delivery]);
    assert.equal(mcp.effectCount, 1, "the first effect is visible before the runtime receives a result");

    const exited = once(runtime.child, "exit", { signal: AbortSignal.timeout(10000) });
    runtime.child.kill("SIGKILL");
    assert.deepEqual(await exited, [null, "SIGKILL"]);
    // SIGKILL leaves the writer lease behind. Wait one full configured lease before reopening.
    await delay(leaseMs);
    await runtime.restart({ env: { VELA_TENANT_ID: otherIdentity.tenantId, VELA_AGENT_ID: otherIdentity.agentId } });
    assert.ok(runtime.health.epoch > epoch);

    const replay = await runtime.client.submit({ ...request, ...otherIdentity });
    assert.equal(replay.status, 202, replay.text);
    assert.equal(replay.body.submissionId, submissionId);
    const { pendingInputs } = await runtime.client.waitForPending(submissionId);
    assert.deepEqual(pendingInputs.map(({ id, kind, callId }) => ({ id, kind, callId })), [
      { id: `tr_${callId}`, kind: "tool_recovery", callId },
    ]);
    assert.deepEqual(mcp.calls, [delivery], "recovery must wait for approval before redelivery");

    const approved = await runtime.client.raw("POST", `/submissions/${submissionId}/input`, {
      body: { idempotencyKey: "approve-mcp-recovery", target: pendingInputs[0].id, kind: "approve", payload: {} },
    });
    assert.equal(approved.status, 202, approved.text);
    assert.equal(approved.body.accepted, true);
    const done = await runtime.client.waitForTerminal(submissionId);
    assert.equal(done.status, "done");
    assert.deepEqual(mcp.calls, [delivery, delivery], "both deliveries must carry the original key in both locations");
    assert.equal(mcp.effectCount, 1, "the MCP fixture must apply only one effect for two deliveries");
    assert.match(toolMessagesText(runtime.mock.calls.at(-1)), /recorded effect 1/);
  } finally {
    await runtime.stop();
  }
});
