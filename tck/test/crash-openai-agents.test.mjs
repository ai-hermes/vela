import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  aggregateId,
  callId,
  contents,
  crashEnvironment,
  filename,
  toolOutput,
} from "../fixtures/crash-openai-agents.mjs";
import { assertAnswerContains } from "../lib/checks.mjs";
import { createCrashProbe } from "../lib/crash.mjs";
import { fetchTools } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";

const answer = "observed the committed write result";
const toolTurn = { toolCalls: [{ id: callId, name: "write", arguments: { path: filename, content: contents } }] };
const cases = [
  { cut: "model", atKill: [1, 0, 0], afterRestart: [3, 1, 1] },
  { cut: "tool", atKill: [1, 1, 0], afterRestart: [1, 1, 0], orphan: true },
  { cut: "mutation", atKill: [1, 1, 1], afterRestart: [1, 1, 1], orphan: true },
  { cut: "committed", atKill: [1, 1, 1], afterRestart: [3, 1, 1] },
];
const skip = process.env.TCK_TARGET_URL?.trim() ? "requires a local runtime"
  : !configuredTargets().includes("openai-agents") && "OpenAI Agents target not selected";

async function readIfPresent(path) {
  try {
    return await readFile(path, "utf8");
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    return undefined;
  }
}

async function waitForCheckpoint(path) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    // The model barrier holds the response while the adapter writes its initial checkpoint.
    const checkpoint = await readIfPresent(path);
    if (checkpoint !== undefined) return;
    await delay(20);
  }
  assert.fail(`initial checkpoint was not written at ${path}`);
}

function assertCounts(probe, [model, tool, mutation], phase) {
  assert.deepEqual(probe.counts(), { model, tool, mutation }, phase);
}

for (const { cut, atKill, afterRestart, orphan } of cases) {
  test(`OpenAI Agents SIGKILL at ${cut} and restart in place`, { skip, timeout: 90000 }, async (t) => {
    const probe = await createCrashProbe(cut);
    let runtime;
    t.after(async () => {
      try {
        await runtime?.stop();
      } finally {
        await probe.close();
      }
    });

    runtime = await startRuntime("openai-agents", {
      env: crashEnvironment(probe),
      script: probe.model(({ body }) => {
        const results = body.messages.filter((message) => message.role === "tool");
        if (results.length === 0) return toolTurn;
        const seen = results.some((result) => result.tool_call_id === callId && result.content === toolOutput);
        return { text: seen ? answer : "missing expected write result" };
      }),
    });
    const submitted = await runtime.client.submit({
      requestId: "crash-write-request",
      aggregateId,
      prompt: "Write the test file.",
    });
    assert.equal(submitted.status, 202, submitted.text);
    const { submissionId } = submitted.body;
    const state = join(runtime.stateDir, "openai-agents", aggregateId);
    const checkpointPath = join(state, "runs", `${submissionId}.checkpoint.json`);
    await waitForCheckpoint(checkpointPath);

    const killedChild = runtime.child;
    await probe.killAtCut(runtime).catch((error) => {
      throw new Error(`${error.message}\n${runtime.stderr()}`, { cause: error });
    });
    assert.equal(killedChild.signalCode, "SIGKILL");
    assertCounts(probe, atKill, "independent counts at crash");

    // Confirm where the durable state stopped independently of the probe counts.
    assert.equal(JSON.parse(await readFile(checkpointPath, "utf8")).phase, "resuming");
    const executionsPath = join(state, "runs", `${submissionId}.tool-executions.json`);
    const executions = JSON.parse(await readIfPresent(executionsPath) ?? "[]");
    if (cut === "model") {
      assert.deepEqual(executions, []);
    } else {
      assert.equal(executions.length, 1);
      const [execution] = executions;
      assert.equal(execution.callId, callId);
      assert.equal(execution.status, cut === "committed" ? "done" : "started");
      if (cut === "committed") {
        assert.deepEqual(execution.result.output, [{ type: "text", text: toolOutput }]);
      } else {
        assert.equal(execution.result, undefined);
      }
    }
    assert.equal(await readIfPresent(join(state, "tools.jsonl")), undefined);
    const workspaceFile = join(runtime.workspaceRoot, aggregateId, filename);
    assert.equal(await readIfPresent(workspaceFile), atKill[2] ? contents : undefined);

    await runtime.restart();
    assert.notEqual(runtime.child, killedChild);
    const record = await runtime.client.waitForTerminal(submissionId);
    assert.equal(record.submissionId, submissionId);
    if (orphan) {
      assert.equal(record.status, "unanswered");
      assert.match(record.reason, /^interrupted: .*no original result slot/);
      assert.equal(record.pendingInputs?.length ?? 0, 0);
    } else {
      assert.equal(record.status, "done", JSON.stringify(record));
      assertAnswerContains(record, answer);
      const tools = await fetchTools(runtime.client, submissionId);
      assert.deepEqual(tools.map(({ callId, status }) => ({ callId, status })), [{ callId, status: "done" }]);
    }
    assertCounts(probe, afterRestart, "independent counts across both processes");
    assert.equal(await readIfPresent(workspaceFile), afterRestart[2] ? contents : undefined);
  });
}
