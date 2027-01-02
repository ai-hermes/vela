import assert from "node:assert/strict";
import { readFile, rm } from "node:fs/promises";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { assertCapabilities } from "../lib/checks.mjs";
import { createConfigMount } from "../lib/config-mount.mjs";
import { createCrashProbe } from "../lib/crash.mjs";
import { newAggregate, toolMessagesText, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

// VELA-209: config-verify's black-box group never restarted the process with a
// config-carrying submission in flight, so verify recovery was only covered by
// Python unit tests. This file adds the LangGraph process-restart cases and stays
// separate from the pi-durable card (VELA-208). No inputInjection is required.
const local = !process.env.TCK_TARGET_URL?.trim() && configuredTargets().includes("langgraph");
const hooks = fileURLToPath(new URL("../fixtures/crash-langgraph/", import.meta.url));
const sdk = fileURLToPath(new URL("../../sdk/python/", import.meta.url));
const write = { id: "call_write", name: "write", arguments: { path: "marker", content: "once" } };

function submission(aggregatePrefix, config) {
  return {
    requestId: unique("config-restart"),
    aggregateId: newAggregate(aggregatePrefix),
    prompt: "write marker",
    ...(config === undefined ? {} : { config }),
  };
}

async function startVerifyRuntime(t, mount, { script, probeUrl, approvalTools = "write" } = {}) {
  return startRuntime("langgraph", {
    env: {
      VELA_CONFIG_DIR: mount.dir,
      VELA_LANGGRAPH_CONFIG_REVISION: "verify",
      VELA_DURABLE_PENDING: "1",
      VELA_APPROVAL_TOOLS: approvalTools,
      PYTHONPATH: [hooks, sdk, process.env.PYTHONPATH].filter(Boolean).join(delimiter),
      ...(probeUrl ? { TCK_LANGGRAPH_PROBE: probeUrl } : {}),
    },
    script,
  });
}

// A real verify gate, not a silent skip: a fresh admission referencing a revision
// that no longer exists in the mount must be rejected, and readiness must survive.
async function assertFreshRejected(client, config) {
  const fresh = await client.submit(submission("configrestart", config));
  assert.equal(fresh.status, 409, fresh.text);
  assert.deepEqual(fresh.body, { error: "config mismatch" });
  const readiness = await client.raw("GET", "/readyz");
  assert.equal(readiness.status, 200, readiness.text);
  assert.equal(readiness.body.state, "ready", readiness.text);
}

// Dedup across the process boundary: the original requestId still resolves to the
// same submission without touching the removed mount, with or without a config
// reference in the retry.
async function assertDedupAcrossRestart(client, request, id, config) {
  for (const retryConfig of [config, undefined]) {
    const replay = await client.submit({ ...request, config: retryConfig });
    assert.equal(replay.status, 202, replay.text);
    assert.equal(replay.body.submissionId, id);
  }
}

async function resumeAndSettle(client, id, pendingKind) {
  const parked = await client.waitForPending(id);
  assert.equal(parked.pendingInputs.length, 1);
  const [pending] = parked.pendingInputs;
  assert.equal(pending.kind, pendingKind);
  assert.equal(pending.callId, write.id);
  const response = await client.raw("POST", `/submissions/${id}/input`, {
    body: {
      idempotencyKey: unique("recover"),
      target: pending.id,
      kind: "approve",
      payload: {},
    },
  });
  assert.equal(response.status, 202, response.text);
  assert.equal(response.body.accepted, true);
  const done = await client.waitForTerminal(id);
  assert.equal(done.status, "done");
  assert.equal(done.answer, "finished");
  return done;
}

test(
  "LangGraph verify: config reference survives a clean process restart with the mount removed",
  { skip: !local, timeout: 120000 },
  async (t) => {
    const mount = await createConfigMount(t);
    const runtime = await startVerifyRuntime(t, mount, {
      script: (call) => toolMessagesText(call) ? { text: "finished" } : { toolCalls: [write] },
    });
    t.after(() => runtime.stop());

    const caps = await runtime.client.raw("GET", "/capabilities");
    assert.equal(caps.status, 200, caps.text);
    const { features } = assertCapabilities(caps.body, runtime.harness);
    // This local test forces VELA_LANGGRAPH_CONFIG_REVISION=verify: if the runtime
    // falls back to echo the regression must fail loudly, never skip.
    assert.equal(features.configRevision, "verify", "verify env must advertise configRevision: verify");

    const original = await mount.write("rev_restart", { prompt: "跨进程恢复" });
    const request = submission("configrestart", original.ref);

    // Park the submission at a recoverable point: an approval-worthy tool call.
    const admitted = await runtime.client.submit(request);
    assert.equal(admitted.status, 202, admitted.text);
    assert.equal(admitted.body.requestId, request.requestId);
    const id = admitted.body.submissionId;
    assert.ok(Number.isSafeInteger(id) && id > 0, admitted.text);
    // Confirm the recoverable point before restarting: parked on an approval-worthy
    // tool call, submission still in flight.
    const parked = await runtime.client.waitForPending(id);
    assert.equal(parked.pendingInputs.length, 1);
    assert.equal(parked.pendingInputs[0].kind, "tool_approval");
    assert.equal(parked.pendingInputs[0].callId, write.id);

    // Remove the old mount before restarting: any code path that re-reads the
    // config on resume or on dedup must now fail, so the persisted verified bytes
    // are the only source that can satisfy the checks below.
    const firstPid = runtime.child.pid;
    await rm(mount.dir, { recursive: true, force: true });

    // A genuinely new process against the same state directory.
    await runtime.restart();
    const { client } = runtime;
    assert.notEqual(runtime.child.pid, firstPid, "restart must spawn a new process");

    // The verify gate is still live after restart, and the removed revision is
    // really gone from the mount.
    await assertFreshRejected(client, original.ref);

    // Dedup across the process boundary.
    await assertDedupAcrossRestart(client, request, id, original.ref);

    // Resume the parked submission in the new process and settle.
    const done = await resumeAndSettle(client, id, "tool_approval");
    assert.deepEqual(done.config, original.ref);
    assert.match(toolMessagesText(runtime.mock.calls.at(-1)), /wrote 4 bytes to marker/);
    // Exactly two model calls across the whole restart/resume sequence, and the
    // tool ran exactly once.
    assert.equal(runtime.mock.calls.length, 2);
    assert.equal(await readFile(join(runtime.workspaceRoot, "marker"), "utf8"), "once");
  },
);

test(
  "LangGraph verify: config reference survives a SIGKILL crash restart with the mount removed",
  { skip: !local, timeout: 120000 },
  async (t) => {
    const mount = await createConfigMount(t);
    const probe = await createCrashProbe("tool");
    t.after(() => probe.close());

    const runtime = await startVerifyRuntime(t, mount, {
      // Direct mode: the write tool executes immediately so the "tool" cut fires
      // before the durable result commit, the recoverable point for this case.
      approvalTools: "",
      script: probe.model((call) => toolMessagesText(call) ? { text: "finished" } : { toolCalls: [write] }),
      probeUrl: probe.url,
    });
    t.after(() => runtime.stop());

    const caps = await runtime.client.raw("GET", "/capabilities");
    assert.equal(caps.status, 200, caps.text);
    const { features } = assertCapabilities(caps.body, runtime.harness);
    // This local test forces VELA_LANGGRAPH_CONFIG_REVISION=verify: if the runtime
    // falls back to echo the regression must fail loudly, never skip.
    assert.equal(features.configRevision, "verify", "verify env must advertise configRevision: verify");

    const original = await mount.write("rev_restart", { prompt: "跨进程恢复" });
    const request = submission("configrestart", original.ref);
    const admitted = await runtime.client.submit(request);
    assert.equal(admitted.status, 202, admitted.text);
    const id = admitted.body.submissionId;

    // Kill the process before the tool executes (recoverable point), then remove
    // the old mount so only persisted verified bytes can satisfy the recovery.
    const firstPid = runtime.child.pid;
    await probe.killAtCut(runtime);
    assert.deepEqual(probe.counts(), { model: 1, tool: 1, mutation: 0 });
    await rm(mount.dir, { recursive: true, force: true });

    await runtime.restart();
    const { client } = runtime;
    assert.notEqual(runtime.child.pid, firstPid, "restart must spawn a new process");

    // The verify gate is still live after the crash restart.
    await assertFreshRejected(client, original.ref);
    await assertDedupAcrossRestart(client, request, id, original.ref);

    // The tool-recovery decision replays the interrupted call in the new process.
    const done = await resumeAndSettle(client, id, "tool_recovery");
    assert.deepEqual(done.config, original.ref);
    assert.match(toolMessagesText(runtime.mock.calls.at(-1)), /wrote 4 bytes to marker/);
    assert.equal(await readFile(join(runtime.workspaceRoot, "marker"), "utf8"), "once");
    // One model call, one tool attempt before the kill; one replay after it.
    assert.deepEqual(probe.counts(), { model: 2, tool: 2, mutation: 1 });
  },
);
