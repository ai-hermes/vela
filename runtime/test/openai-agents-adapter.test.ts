import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  BusyError,
  NotFoundError,
  createOpenAIHarnessAdapter,
} from "../src/adapters/openai-agents/adapter.js";
import { ConversationStore, WorkspaceStore } from "../src/adapters/openai-agents/store.js";
import type { OpenAIHarnessAdapter, ProgressSnapshot } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer } from "./openai-agents-mock.js";

async function collectUntilEnd(adapter: OpenAIHarnessAdapter, submissionId: number, timeoutMs = 10000): Promise<ProgressSnapshot[]> {
  const feed = await adapter.progress(submissionId);
  const frames: ProgressSnapshot[] = [];
  let done = false;
  feed.start({ onSnapshot: (snapshot) => void frames.push(snapshot), onEnd: () => (done = true) });
  const end = Date.now() + timeoutMs;
  while (!done && Date.now() < end) await delay(25);
  await feed.stop();
  assert.ok(done, "progress ended");
  return frames;
}

test("capabilities honestly declare the SDK adapter's supported subset", () => {
  const adapter = createOpenAIHarnessAdapter({ baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m", env: {} });
  const caps = adapter.capabilities();
  assert.equal(caps.protocolVersion, "2");
  assert.equal(caps.harness, "openai-agents");
  assert.deepEqual(caps.features, {
    toolCallArguments: "live+history",
    toolCallDetails: "live+history",
    toolCallOutput: "live+history",
    nestedToolCalls: false,
    toolCallHistory: true,
    toolCallPagination: true,
    toolCallFullOutput: "path-only",
    thinking: "live",
    images: false,
    usage: true,
    cancel: "cooperative",
    suspend: true,
    durableResume: true,
    modelSelection: true,
    runUsage: "final",
    configRevision: "echo",
    submissionIdentity: true,
    artifacts: true,
  });
  assert.equal("handoff" in caps.features, false);
  assert.equal("agentIdentity" in caps.features, false);

  const demo = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m", env: { VELA_HANDOFF_DEMO: "1" },
  });
  assert.equal(demo.capabilities().features.handoff, "live+history");
  assert.equal(demo.capabilities().features.agentIdentity, "live+history");
});

test("capabilities declare pending features only when durable pending is enabled", () => {
  const enabled = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    env: { VELA_DURABLE_PENDING: "1" },
  });
  assert.equal(enabled.capabilities().features.approvals, "live+decisions");
  assert.equal(enabled.capabilities().features.subagentCalls, true);
  assert.equal(enabled.capabilities().features.eventWaits, true);
  assert.equal(enabled.capabilities().features.artifacts, true);
  assert.equal("inputInjection" in enabled.capabilities().features, false);
  assert.equal(enabled.capabilities().features.suspend, true);

  const disabled = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    env: { VELA_DURABLE_PENDING: "0" },
  });
  const features = disabled.capabilities().features;
  assert.equal(features.suspend, true);
  assert.equal(features.cancel, "cooperative");
  assert.equal("approvals" in features, false);
  assert.equal("subagentCalls" in features, false);
  assert.equal("eventWaits" in features, false);
  assert.equal("inputInjection" in features, false);
  assert.equal(features.artifacts, true);

  assert.throws(
    () => createOpenAIHarnessAdapter({
      baseURL: "http://127.0.0.1:1/v1",
      apiKey: "k",
      model: "m",
      env: { VELA_DURABLE_PENDING: "flase" },
    }),
    /VELA_DURABLE_PENDING/,
  );
});

test("prepareSleep while a run is in flight is a 409 BusyError", async () => {
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-adapter-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    await adapter.submit("req-busy", "long run");
    await mock.waitForCalls(1);
    await assert.rejects(() => adapter.prepareSleep(), (error: unknown) => {
      assert.ok(error instanceof BusyError);
      assert.equal(error.status, 409);
      return true;
    });
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("wake degrades an unfinished run with no RunState checkpoint to interrupted", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-adapter-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
    durablePending: false,
  });
  try {
    // Simulate a process that crashed with an admitted-but-unfinished submission and no checkpoint.
    const workspace = new WorkspaceStore(join(stateRoot, "openai-agents"));
    const submissionId = await workspace.allocateSubmission("default");
    const conversations = new ConversationStore(workspaceRoot, stateRoot, "default");
    await conversations.upsertSubmission({
      submissionId,
      requestId: "crashed",
      conversationId: "default",
      aggregateId: "default",
      prompt: "p",
      type: "input",
      status: "running",
      answer: null,
      error: null,
      model: "m",
      api: "chat_completions",
      createdAt: 1,
      updatedAt: 1,
    });
    // open() is only needed so wake() has a resolved config; it must not clear the state.
    await adapter.open();
    const health = await adapter.wake();
    assert.equal(health.state, "ready");
    const status = await adapter.status(submissionId);
    assert.equal(status.status, "interrupted");
    assert.match(status.error ?? "", /RunState checkpoint/);
    // Idempotent admission still returns the degraded submission, not a new run.
    const again = await adapter.submit("crashed", "p");
    assert.equal(again.submissionId, submissionId);
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("prepareSleep then wake reopens the adapter", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-adapter-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    assert.equal((await adapter.prepareSleep()).state, "sleeping");
    assert.equal(adapter.ready(), false);
    assert.equal((await adapter.wake()).state, "ready");
    assert.equal(adapter.ready(), true);
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("toolCalls paginates with an opaque cursor", async () => {
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) return { toolCalls: [{ id: "c1", name: "bash", arguments: { command: "echo one" } }] };
    if (call.index === 2) return { toolCalls: [{ id: "c2", name: "bash", arguments: { command: "echo two" } }] };
    return { text: "done" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-adapter-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("req-page", "two calls");
    await collectUntilEnd(adapter, submissionId);

    const first = await adapter.toolCalls(submissionId, 1);
    assert.equal(first.tools.length, 1);
    assert.equal(first.tools[0]!.callId, "c1");
    assert.ok(first.nextCursor !== null);

    const second = await adapter.toolCalls(submissionId, 1, first.nextCursor!);
    assert.equal(second.tools.length, 1);
    assert.equal(second.tools[0]!.callId, "c2");
    assert.equal(second.nextCursor, null);

    await assert.rejects(() => adapter.toolCalls(submissionId, 0), /limit must be/);
    await assert.rejects(() => adapter.toolCalls(submissionId, 50, "not-a-cursor"), /invalid cursor/);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("status and toolCalls 404 for an unknown submission", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-adapter-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    await assert.rejects(() => adapter.status(12345), NotFoundError);
    await assert.rejects(() => adapter.toolCalls(12345, 50), NotFoundError);
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});
