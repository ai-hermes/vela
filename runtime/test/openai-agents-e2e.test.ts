import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import type { OpenAIHarnessAdapter, ProgressSnapshot } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer } from "./openai-agents-mock.js";

async function collectUntilEnd(adapter: OpenAIHarnessAdapter, submissionId: number, timeoutMs = 10000): Promise<ProgressSnapshot[]> {
  const feed = await adapter.progress(submissionId);
  const frames: ProgressSnapshot[] = [];
  let done = false;
  feed.start({
    onSnapshot: (snapshot) => void frames.push(snapshot),
    onEnd: () => {
      done = true;
    },
  });
  const end = Date.now() + timeoutMs;
  while (!done && Date.now() < end) await delay(25);
  await feed.stop();
  assert.ok(done, "progress stream ended");
  return frames;
}

test("submit -> tool call -> final answer maps to progress, status, and retained tool history", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_1", name: "bash", arguments: { command: "echo hello" } }] }
      : { text: "final answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-e2e-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "test-key",
    model: "mock-model",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    assert.equal(adapter.capabilities().harness, "openai-agents");
    const health = await adapter.open();
    assert.equal(health.state, "ready");
    assert.equal(health.api, "chat_completions");

    const submitted = await adapter.submit("req-1", "please echo hello");
    assert.equal(typeof submitted.submissionId, "number");

    const frames = await collectUntilEnd(adapter, submitted.submissionId);
    assert.ok(frames.length >= 2, "at least a running and a final frame");
    assert.ok(frames.some((frame) => frame.tools.some((tool) => tool.name === "bash" && tool.status === "running")));
    const settled = frames.at(-1)!.tools.find((tool) => tool.callId === "call_1");
    assert.ok(settled, "the bash call appears in the final snapshot");
    assert.equal(settled!.status, "done");
    assert.match(settled!.output ?? "", /hello/);
    assert.equal(frames.at(-1)!.text, "final answer");

    const status = await adapter.status(submitted.submissionId);
    assert.equal(status.status, "done");
    assert.equal(status.answer, "final answer");
    assert.equal(status.usage?.length, 1);
    assert.equal(status.usage?.[0]?.model, "mock-model");
    assert.equal(status.usage?.[0]?.requests, 2);
    assert.equal(status.usage?.[0]?.inputTokens, 20);
    assert.equal(status.usage?.[0]?.outputTokens, 10);

    const tools = await adapter.toolCalls(submitted.submissionId, 50);
    assert.equal(tools.tools.length, 1);
    const record = tools.tools[0]!;
    assert.equal(record.callId, "call_1");
    assert.equal(record.name, "bash");
    assert.equal(record.kind, "model");
    assert.equal(record.parentCallId, null);
    assert.equal(record.isError, false);
    assert.equal(record.arguments.command, "echo hello");
    assert.equal(record.output[0]!.type, "text");
    assert.match((record.output[0] as { text: string }).text, /hello/);
    assert.equal((record.details as { exitCode: number }).exitCode, 0);
    assert.ok((record.durationMs ?? -1) >= 0);
    assert.equal(record.adapter?.harness, "openai-agents");
    assert.equal(tools.nextCursor, null);

    // Idempotent admission returns the same submission for the same requestId.
    const again = await adapter.submit("req-1", "please echo hello");
    assert.equal(again.submissionId, submitted.submissionId);
    assert.equal(mock.calls.length, 2, "a duplicate request does not start a new run");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("a failing bash call is retained with isError and the run still finishes", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_bad", name: "bash", arguments: { command: "exit 7" } }] }
      : { text: "recovered" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-e2e-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "test-key",
    model: "mock-model",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("req-err", "run a failing command");
    await collectUntilEnd(adapter, submissionId);

    const status = await adapter.status(submissionId);
    assert.equal(status.status, "done");
    assert.equal(status.answer, "recovered");

    const tools = await adapter.toolCalls(submissionId, 50);
    assert.equal(tools.tools.length, 1);
    assert.equal(tools.tools[0]!.isError, true);
    assert.equal(tools.tools[0]!.status, "error");
    assert.match(tools.tools[0]!.error ?? "", /code 7/);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("progress tool history survives a new adapter instance (durable directory)", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_p", name: "bash", arguments: { command: "echo persisted" } }] }
      : { text: "bye" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-e2e-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const options = {
    baseURL: mock.url,
    apiKey: "test-key",
    model: "mock-model",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
  };
  try {
    const first = createOpenAIHarnessAdapter(options);
    await first.open();
    const { submissionId } = await first.submit("req-persist", "persist this");
    await collectUntilEnd(first, submissionId);
    await first.close();

    const second = createOpenAIHarnessAdapter(options);
    await second.open();
    const status = await second.status(submissionId);
    assert.equal(status.status, "done");
    assert.equal(status.answer, "bye");
    const tools = await second.toolCalls(submissionId, 50);
    assert.equal(tools.tools.length, 1);
    assert.equal(tools.tools[0]!.callId, "call_p");
    await second.close();
  } finally {
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});
