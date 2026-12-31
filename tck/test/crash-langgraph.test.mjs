import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { createCrashProbe } from "../lib/crash.mjs";
import { newAggregate, toolMessagesText, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

const local = !process.env.TCK_TARGET_URL?.trim() && configuredTargets().includes("langgraph");
const hooks = fileURLToPath(new URL("../fixtures/crash-langgraph/", import.meta.url));
const sdk = fileURLToPath(new URL("../../sdk/python/", import.meta.url));
const write = { id: "call_write", name: "write", arguments: { path: "marker", content: "once" } };

async function decide(client, id, expected, kind, beforeDecision) {
  const { pendingInputs } = await client.waitForPending(id);
  assert.equal(pendingInputs.length, 1);
  const [pending] = pendingInputs;
  assert.equal(pending.kind, expected);
  assert.equal(pending.callId, write.id);
  if (expected === "tool_recovery") assert.match(pending.id, /^tr_/);
  beforeDecision?.();
  const payload = kind === "reject" ? { reason: "already visible" } : {};
  const response = await client.raw("POST", `/submissions/${id}/input`, {
    body: { idempotencyKey: unique(kind), target: pending.id, kind, payload },
  });
  assert.equal(response.status, 202, response.text);
  assert.equal(response.body.accepted, true);
}

const cuts = [
  ["model", 0, 0],
  ["tool", 1, 0],
  ["mutation", 1, 1],
  ["committed", 1, 1],
];

for (const approval of [false, true]) {
  for (const [cut, tool, mutation] of cuts) {
    // The initial model request precedes any interrupt.
    if (approval && cut === "model") continue;
    crashCase(cut, tool, mutation, approval);
  }
}

function crashCase(cut, tool, mutation, approval) {
  const mode = approval ? "approved interrupt" : "direct";
  test(`LangGraph ${mode} SIGKILL at ${cut}`, { skip: !local, timeout: 60000 }, async (t) => {
    const probe = await createCrashProbe(cut);
    t.after(() => probe.close());
    const runtime = await startRuntime("langgraph", {
      env: {
        VELA_DURABLE_PENDING: "1",
        VELA_APPROVAL_TOOLS: approval ? "write" : "",
        PYTHONPATH: [hooks, sdk, process.env.PYTHONPATH].filter(Boolean).join(delimiter),
        TCK_LANGGRAPH_PROBE: probe.url,
      },
      script: probe.model((call) => toolMessagesText(call)
        ? { text: "finished" }
        : { toolCalls: [write] }),
    });
    t.after(() => runtime.stop());
    const submitted = await runtime.client.submit({
      requestId: unique("crash"), aggregateId: newAggregate(), prompt: "write marker",
    });
    assert.equal(submitted.status, 202, submitted.text);
    const id = submitted.body.submissionId;
    if (approval) await decide(runtime.client, id, "tool_approval", "approve");

    await probe.killAtCut(runtime);
    assert.deepEqual(probe.counts(), { model: 1, tool, mutation });
    const marker = join(runtime.workspaceRoot, "marker");
    if (mutation) assert.equal(await readFile(marker, "utf8"), "once");
    else await assert.rejects(readFile(marker), { code: "ENOENT" });

    await runtime.restart();
    const { client } = runtime;
    if (cut === "model") {
      const stopped = await client.waitForTerminal(id);
      assert.equal(stopped.status, "unanswered");
      assert.equal(stopped.reason, "shutdown");
      assert.deepEqual(probe.counts(), { model: 1, tool: 0, mutation: 0 });
      return;
    }
    // An earlier approval must never authorize a second execution on its own.
    if (cut === "tool" || cut === "mutation") {
      await decide(client, id, "tool_recovery", cut === "tool" ? "approve" : "reject", () => {
        assert.deepEqual(probe.counts(), { model: 1, tool, mutation }, "counts before the recovery decision");
      });
    }
    const done = await client.waitForTerminal(id);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "finished");
    assert.match(toolMessagesText(runtime.mock.calls.at(-1)),
      cut === "mutation" ? /already visible/ : /wrote 4 bytes to marker/);
    assert.equal(await readFile(marker, "utf8"), "once");
    assert.deepEqual(probe.counts(), {
      model: 2,
      tool: cut === "tool" ? 2 : 1,
      mutation: 1,
    });
  });
}
