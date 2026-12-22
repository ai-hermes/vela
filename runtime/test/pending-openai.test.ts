import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAISpikeHarnessAdapter as createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { ConversationStore, WorkspaceStore } from "../src/adapters/openai-agents/store.js";
import {
  inputDigest,
  type OpenAIAdapterOptions,
} from "../src/adapters/openai-agents/index.js";
import type { OpenAIHarnessAdapter, ProgressSnapshot, SubmissionStatus } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer, type MockModelServer } from "./openai-agents-mock.js";

const testDir = dirname(fileURLToPath(import.meta.url));
const runtimeRoot = join(testDir, "..");
const TOKEN = "test-token-at-least-16-chars";

function adapterOptions(
  mock: MockModelServer,
  workspaceRoot: string,
  stateRoot: string,
  extra: Partial<OpenAIAdapterOptions> = {},
): OpenAIAdapterOptions {
  return {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
    durablePending: true,
    approvalTools: ["bash"],
    ...extra,
  };
}

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(20);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

async function waitPending(adapter: OpenAIHarnessAdapter, id: number, count = 1): Promise<SubmissionStatus> {
  return eventually(async () => {
    const status = await adapter.status(id);
    return status.status === "interrupted" && (status.pendingInputs?.length ?? 0) >= count
      ? status
      : undefined;
  });
}

async function waitTerminal(adapter: OpenAIHarnessAdapter, id: number): Promise<SubmissionStatus> {
  return eventually(async () => {
    const status = await adapter.status(id);
    return ["done", "error", "unanswered"].includes(status.status) ? status : undefined;
  });
}

async function readCheckpoint(stateRoot: string, submissionId: number, conversationId = "default") {
  const path = join(stateRoot, "openai-agents", conversationId, "runs", `${submissionId}.checkpoint.json`);
  return JSON.parse(await readFile(path, "utf8"));
}

async function collectProgress(adapter: OpenAIHarnessAdapter, id: number): Promise<ProgressSnapshot[]> {
  const feed = await adapter.progress(id);
  const frames: ProgressSnapshot[] = [];
  let ended = false;
  feed.start({
    onSnapshot: (snapshot) => void frames.push(snapshot),
    onEnd: () => {
      ended = true;
    },
  });
  await eventually(async () => (ended ? true : undefined), 5000);
  await feed.stop();
  return frames;
}

async function terminate(child: ChildProcess, signal: NodeJS.Signals = "SIGKILL"): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill(signal);
  await exited;
}

function spawnPendingChild(
  mode: string,
  mock: MockModelServer,
  workspaceRoot: string,
  stateRoot: string,
): { child: ChildProcess; stderr: () => string } {
  let stderr = "";
  const child = spawn(
    process.execPath,
    ["--import", "tsx", join(testDir, "openai-agents-crash-child.ts")],
    {
      cwd: runtimeRoot,
      env: {
        ...process.env,
        VELA_LLM_BASE_URL: mock.url,
        VELA_LLM_API_KEY: "k",
        VELA_LLM_MODEL: "m",
        VELA_WORKSPACE_ROOT: workspaceRoot,
        VELA_STATE_DIR: stateRoot,
        VELA_APPROVAL_TOOLS: "bash",
        VELA_CRASH_MODE: mode,
      },
      stdio: ["ignore", "ignore", "pipe"],
    },
  );
  child.stderr!.on("data", (chunk) => {
    stderr += chunk;
  });
  return { child, stderr: () => stderr };
}

test("approve with override executes override args, records actual args, keeps model history original", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo orig > out.txt" } }] }
      : { text: "approved answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-ws-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("approve-override", "run command");
    const pending = await waitPending(adapter, submissionId);
    assert.equal(pending.state, "interrupted");
    const item = pending.pendingInputs![0]!;
    assert.equal(item.id, "pi_call_b");
    assert.equal(item.kind, "tool_approval");
    assert.equal(item.callId, "call_b");
    assert.equal(item.name, "bash");
    assert.deepEqual(item.arguments, { command: "echo orig > out.txt" });
    assert.equal(item.expiresAt, null);
    assert.equal(typeof item.createdAt, "number");

    const frames = await collectProgress(adapter, submissionId);
    const interruptedFrame = frames.find((frame) => frame.state === "interrupted");
    assert.ok(interruptedFrame, "progress exposes an interrupted snapshot");
    assert.deepEqual(interruptedFrame!.pendingInputs, pending.pendingInputs);
    assert.ok(interruptedFrame!.tools.some((tool) => tool.callId === "call_b" && tool.status === "interrupted"));

    const before = await readCheckpoint(stateRoot, submissionId);
    assert.equal(before.phase, "waiting");
    assert.equal(before.pending[0].decision, null);
    assert.deepEqual(before.receipts, {});

    const override = { command: "echo override > out.txt" };
    const accepted = await adapter.input(submissionId, {
      idempotencyKey: "k1",
      kind: "approve",
      target: item.id,
      payload: { arguments: override },
    });
    assert.deepEqual(accepted, { inputId: "in_pi_call_b" });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "approved answer");
    assert.equal("pendingInputs" in done, false);
    assert.equal("state" in done, false);

    const file = await readFile(join(workspaceRoot, "default", "out.txt"), "utf8");
    assert.equal(file.trim(), "override");
    const tools = await adapter.toolCalls(submissionId, 50);
    assert.equal(tools.tools.length, 1);
    assert.deepEqual(tools.tools[0]!.arguments, override);

    // The model history keeps the original function_call arguments.
    const resumedMessages = JSON.stringify(mock.calls[1]!.body.messages ?? []);
    assert.match(resumedMessages, /echo orig > out\.txt/);

    const after = await readCheckpoint(stateRoot, submissionId);
    assert.equal(after.phase, "closed");
    assert.ok(after.version > before.version);
    assert.equal(after.pending[0].decision.kind, "approve");
    assert.equal(after.receipts.k1.inputId, "in_pi_call_b");
    assert.equal(
      after.receipts.k1.digest,
      inputDigest(item.id, "approve", { arguments: override }),
    );
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("reject and expired error fail closed without executing the tool", async () => {
  for (const [label, input] of [
    ["reject", { kind: "reject", payload: { reason: "not allowed" } }],
    ["error", { kind: "error", payload: { code: "expired", message: "deadline passed" } }],
  ] as const) {
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo nope > blocked.txt" } }] }
        : { text: `${label} continued` },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), `vela-pending-${label}-`));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
    try {
      await adapter.open();
      const { submissionId } = await adapter.submit(`reject-${label}`, "run command");
      const pending = await waitPending(adapter, submissionId);
      const target = pending.pendingInputs![0]!.id;
      await adapter.input(submissionId, {
        idempotencyKey: `k-${label}`,
        target,
        ...(input as unknown as Record<string, unknown>),
      } as never);
      const done = await waitTerminal(adapter, submissionId);
      assert.equal(done.status, "done");
      assert.equal(done.answer, `${label} continued`);
      assert.equal("state" in done, false);
      assert.equal(existsSync(join(workspaceRoot, "default", "blocked.txt")), false);
      const toolText = JSON.stringify(mock.calls[1]!.body.messages ?? []);
      if (label === "reject") {
        assert.match(toolText, /not allowed/);
      } else {
        assert.match(toolText, /expired: deadline passed/);
        assert.equal(toolText.includes('\\"error\\"'), false);
      }
    } finally {
      await adapter.close();
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }
});

test("idempotency keys __proto__ and constructor are stored as own receipts, not prototype lookups", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: "call_b", name: "bash", arguments: { command: "echo b" } },
            { id: "call_w", name: "write", arguments: { path: "w.txt", content: "w" } },
          ],
        }
      : { text: "proto done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-proto-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: ["bash", "write"] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("proto-1", "run");
    const pending = await waitPending(adapter, submissionId, 2);
    const bash = pending.pendingInputs!.find((item) => item.name === "bash")!;
    const write = pending.pendingInputs!.find((item) => item.name === "write")!;
    await assert.doesNotReject(async () => {
      assert.deepEqual(
        await adapter.input(submissionId, {
          idempotencyKey: "__proto__",
          kind: "approve",
          target: bash.id,
          payload: {},
        }),
        { inputId: "in_pi_call_b" },
      );
    });
    assert.deepEqual(
      await adapter.input(submissionId, {
        idempotencyKey: "__proto__",
        kind: "approve",
        target: bash.id,
        payload: {},
      }),
      { inputId: "in_pi_call_b" },
    );
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "__proto__",
          kind: "approve",
          target: bash.id,
          payload: { arguments: { command: "different" } },
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    assert.deepEqual(
      await adapter.input(submissionId, {
        idempotencyKey: "constructor",
        kind: "approve",
        target: write.id,
        payload: {},
      }),
      { inputId: "in_pi_call_w" },
    );
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.deepEqual(
      await adapter.input(submissionId, {
        idempotencyKey: "constructor",
        kind: "approve",
        target: write.id,
        payload: {},
      }),
      { inputId: "in_pi_call_w" },
    );
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "constructor",
          kind: "approve",
          target: write.id,
          payload: { arguments: { command: "different" } },
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    const cp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(Object.prototype.hasOwnProperty.call(cp.receipts, "__proto__"), true);
    assert.equal(Object.prototype.hasOwnProperty.call(cp.receipts, "constructor"), true);
    assert.equal(cp.receipts.__proto__.inputId, "in_pi_call_b");
    assert.equal(cp.receipts.constructor.inputId, "in_pi_call_w");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("parallel neutral tools: result/error injection, partial decisions, idempotency and conflicts", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: "call_a", name: "call_agent", arguments: { agent: "analyst", prompt: "summarize" } },
            { id: "call_w", name: "wait_for_event", arguments: { source: "webhook", key: "ci:1" } },
          ],
        }
      : { text: "both resolved" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-neutral-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const toolNames = ((mock.calls[0]?.body.tools as Array<{ function?: { name?: string }; name?: string }>) ?? [])
      .map((tool) => tool.function?.name ?? tool.name);
    const { submissionId } = await adapter.submit("neutral-1", "delegate and wait");
    const pending = await waitPending(adapter, submissionId, 2);
    const byKind = new Map(pending.pendingInputs!.map((item) => [item.kind, item]));
    const callAgent = byKind.get("subagent_call")!;
    const waitEvent = byKind.get("event")!;
    assert.equal(callAgent.id, "pi_call_a");
    assert.equal(callAgent.name, "call_agent");
    assert.equal(waitEvent.id, "pi_call_w");
    assert.equal(waitEvent.name, "wait_for_event");
    void toolNames;

    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "bad-kind", kind: "approve", target: callAgent.id, payload: {} }),
      (error: unknown) => (error as { status?: number }).status === 400,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "msg", kind: "message", target: callAgent.id, payload: { text: "hi" } }),
      (error: unknown) => (error as { status?: number }).status === 400,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "custom", kind: "custom", target: callAgent.id, payload: null }),
      (error: unknown) => (error as { status?: number }).status === 400,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "msg-missing", kind: "message", target: "pi_nope", payload: { text: "hi" } }),
      (error: unknown) => (error as { status?: number }).status === 404,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "msg-none", kind: "message", payload: { text: "hi" } } as never),
      (error: unknown) => (error as { status?: number }).status === 400,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "custom-missing", kind: "custom", target: "pi_nope", payload: null }),
      (error: unknown) => (error as { status?: number }).status === 404,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "custom-task", kind: "custom", target: "task_42", payload: null }),
      (error: unknown) => (error as { status?: number }).status === 404,
    );
    await assert.rejects(
      () => adapter.input(submissionId, { idempotencyKey: "missing", kind: "approve", target: "pi_nope", payload: {} }),
      (error: unknown) => (error as { status?: number }).status === 404,
    );

    const resultPayload = { output: { answer: "child result" }, usage: [{ model: "m", inputTokens: 1, outputTokens: 2 }] };
    const first = await adapter.input(submissionId, {
      idempotencyKey: "ka",
      kind: "result",
      target: callAgent.id,
      payload: resultPayload,
    });
    assert.equal(first.inputId, "in_pi_call_a");
    const replay = await adapter.input(submissionId, {
      idempotencyKey: "ka",
      kind: "result",
      target: callAgent.id,
      payload: resultPayload,
    });
    assert.deepEqual(replay, first);
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "ka",
          kind: "result",
          target: callAgent.id,
          payload: { output: "different" },
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "ka-other",
          kind: "result",
          target: callAgent.id,
          payload: { output: "different-key" },
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );

    const partial = await adapter.status(submissionId);
    assert.deepEqual(partial.pendingInputs?.map((item) => item.id), [waitEvent.id]);
    const partialCp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(partialCp.phase, "waiting");
    assert.equal(mock.calls.length, 1, "run does not resume until every pending is decided");

    await adapter.input(submissionId, {
      idempotencyKey: "kw",
      kind: "error",
      target: waitEvent.id,
      payload: { code: "cancelled", message: "event cancelled" },
    });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "both resolved");
    const resumed = JSON.stringify(mock.calls[1]!.body.messages ?? []);
    assert.match(resumed, /child result/);
    assert.match(resumed, /event cancelled/);
    const tools = await adapter.toolCalls(submissionId, 50);
    const callRecord = tools.tools.find((record) => record.callId === "call_a")!;
    const waitRecord = tools.tools.find((record) => record.callId === "call_w")!;
    assert.equal(callRecord.status, "done");
    assert.equal(callRecord.isError, false);
    assert.match(JSON.stringify(callRecord.output), /child result/);
    assert.equal(waitRecord.status, "error");
    assert.equal(waitRecord.isError, true);
    assert.match(JSON.stringify(waitRecord.output), /event cancelled/);

    // Receipts remain replayable after the run is terminal; new keys are rejected.
    assert.deepEqual(
      await adapter.input(submissionId, {
        idempotencyKey: "ka",
        kind: "result",
        target: callAgent.id,
        payload: resultPayload,
      }),
      first,
    );
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "late",
          kind: "error",
          target: waitEvent.id,
          payload: { code: "x", message: "y" },
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("neutral tool arguments beyond 64 KiB fail with arguments_too_large without parking", async () => {
  const huge = "x".repeat(70 * 1024);
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [{ id: "call_huge", name: "call_agent", arguments: { agent: "analyst", prompt: huge } }],
          delayMs: 120,
        }
      : { text: "handled too large" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-large-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("large-1", "huge call");
    const feed = await adapter.progress(submissionId);
    const frames: ProgressSnapshot[] = [];
    let ended = false;
    feed.start({
      onSnapshot: (snapshot) => void frames.push(snapshot),
      onEnd: () => {
        ended = true;
      },
    });
    const done = await waitTerminal(adapter, submissionId);
    await eventually(async () => (ended ? true : undefined), 10000);
    await feed.stop();
    assert.equal(done.status, "done");
    assert.equal(done.answer, "handled too large");
    assert.equal(mock.calls.length, 2);
    assert.match(JSON.stringify(mock.calls[1]!.body.messages ?? []), /arguments_too_large/);
    for (const frame of frames) {
      assert.equal(
        (frame.pendingInputs ?? []).some(
          (pending) => pending.id === "pi_call_huge" || pending.callId === "call_huge",
        ),
        false,
        `oversized call leaked into progress: ${JSON.stringify(frame).slice(0, 300)}`,
      );
    }
    const status = await adapter.status(submissionId);
    assert.equal("pendingInputs" in status, false);
    const cp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(cp.pending.some((entry: { id: string }) => entry.id === "pi_call_huge"), false);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("status state: waiting without live run, running while live, omitted terminal", async () => {
  const mock = await createMockModelServer(() => ({ text: "state answer", delayMs: 500 }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-state-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { durablePending: false, approvalTools: [], env: {} }),
  );
  try {
    const workspaceStore = new WorkspaceStore(join(stateRoot, "openai-agents"));
    const waitingId = await workspaceStore.allocateSubmission("default");
    const waitingStore = new ConversationStore(workspaceRoot, stateRoot, "default");
    const baseRecord = {
      submissionId: waitingId,
      requestId: "manual-waiting",
      conversationId: "default",
      aggregateId: "default",
      prompt: "manual",
      type: "input" as const,
      status: "running" as const,
      answer: null,
      error: null,
      model: "m",
      api: "chat_completions" as const,
      createdAt: 1,
      updatedAt: 1,
    };
    await waitingStore.upsertSubmission(baseRecord);
    await adapter.open();

    const waiting = await adapter.status(waitingId);
    assert.equal(waiting.status, "running");
    assert.equal(waiting.state, "waiting");
    assert.equal("pendingInputs" in waiting, false);
    const frames = await collectProgress(adapter, waitingId);
    assert.equal(frames[0]!.state, "waiting");
    await waitingStore.upsertSubmission({ ...baseRecord, status: "done", answer: "manual done" });
    const manualDone = await adapter.status(waitingId);
    assert.equal(manualDone.status, "done");
    assert.equal("state" in manualDone, false);

    const submitted = await adapter.submit("live-state", "run");
    await mock.waitForCalls(1);
    const running = await adapter.status(submitted.submissionId);
    assert.equal(running.status, "running");
    assert.equal(running.state, "running");
    const done = await waitTerminal(adapter, submitted.submissionId);
    assert.equal(done.status, "done");
    assert.equal("state" in done, false);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("progress reports running + pendingInputs while another tool executes", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: "call_w", name: "write", arguments: { path: "x.txt", content: "x" } },
            { id: "call_b", name: "bash", arguments: { command: "sleep 1; echo ok" } },
          ],
        }
      : { text: "done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-running-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: ["write"] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("running-pending", "edit and run");
    const feed = await adapter.progress(submissionId);
    const frames: ProgressSnapshot[] = [];
    let ended = false;
    feed.start({
      onSnapshot: (snapshot) => void frames.push(snapshot),
      onEnd: () => {
        ended = true;
      },
    });
    const runningWithPending = await eventually(async () =>
      frames.find(
        (frame) =>
          frame.state === "running" &&
          (frame.pendingInputs?.length ?? 0) > 0 &&
          frame.tools.some((tool) => tool.callId === "call_b" && tool.status === "running"),
      ),
      5000,
    );
    assert.ok(runningWithPending);
    assert.equal(runningWithPending.pendingInputs![0]!.id, "pi_call_w");
    const runningStatus = await eventually(async () => {
      const status = await adapter.status(submissionId);
      return status.state === "running" ? status : undefined;
    }, 5000);
    assert.equal(runningStatus.state, "running");
    await eventually(async () => (ended ? true : undefined), 10000);
    await feed.stop();
    const finalFrame = frames.at(-1)!;
    assert.equal(finalFrame.state, "interrupted");
    assert.equal(finalFrame.pendingInputs![0]!.id, "pi_call_w");
    const status = await waitPending(adapter, submissionId);
    assert.equal(status.pendingInputs!.length, 1);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("prepareSleep accepts pure waiting, wake keeps pendingInputs, resume phases return 409", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo hi" } }] }
      : { text: "awake done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-sleep-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("sleep-1", "run");
    const before = await waitPending(adapter, submissionId);
    assert.equal(before.state, "interrupted");
    const skipped = await adapter.prepareSleep();
    assert.equal(skipped.state, "sleeping");
    const woke = await adapter.wake();
    assert.equal(woke.state, "ready");
    const afterWake = await adapter.status(submissionId);
    assert.equal(afterWake.status, "interrupted");
    assert.equal(afterWake.state, "interrupted");
    assert.deepEqual(afterWake.pendingInputs, before.pendingInputs);
    await adapter.input(submissionId, {
      idempotencyKey: "ks",
      kind: "approve",
      target: before.pendingInputs![0]!.id,
      payload: {},
    });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "awake done");
    assert.equal("state" in done, false);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }

  // ready_to_resume (background resume gated before CAS) is treated as busy.
  let releaseGate: (() => void) | undefined;
  const gate = new Promise<void>((resolve) => {
    releaseGate = resolve;
  });
  const gatedMock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo gated" } }] }
      : { text: "gated done" },
  );
  const gatedWs = await mkdtemp(join(tmpdir(), "vela-pending-gate-"));
  const gatedSt = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const gated = createOpenAIHarnessAdapter(
    adapterOptions(gatedMock, gatedWs, gatedSt, { beforeResume: () => gate }),
  );
  try {
    await gated.open();
    const { submissionId } = await gated.submit("gate-1", "run");
    const pending = await waitPending(gated, submissionId);
    await gated.input(submissionId, {
      idempotencyKey: "kg",
      kind: "approve",
      target: pending.pendingInputs![0]!.id,
      payload: {},
    });
    const cp = await readCheckpoint(gatedSt, submissionId);
    assert.equal(cp.phase, "ready_to_resume");
    await assert.rejects(
      () => gated.prepareSleep(),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    releaseGate!();
    const done = await waitTerminal(gated, submissionId);
    assert.equal(done.status, "done");
  } finally {
    await gated.close();
    await gatedMock.close();
    await rm(gatedWs, { recursive: true, force: true });
    await rm(gatedSt, { recursive: true, force: true });
  }
});

test("config drift ends unanswered/config_drift without a resume attempt", async () => {
  const configRef = { revisionId: "rev-1", digest: "sha256:submitted-config-digest" };
  for (const [label, changed, expected] of [
    ["changed-instructions-with-config-ref", { instructions: "changed instructions" }, "config_drift"],
    ["unchanged-config-with-config-ref", {}, "done"],
  ] as const) {
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo drift" } }] }
        : { text: `${label} finished` },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), `vela-pending-drift-${label}-`));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    const first = createOpenAIHarnessAdapter(
      adapterOptions(mock, workspaceRoot, stateRoot, { instructions: "stable instructions" }),
    );
    const second = createOpenAIHarnessAdapter(
      adapterOptions(mock, workspaceRoot, stateRoot, {
        instructions: "stable instructions",
        ...changed,
      }),
    );
    try {
      await first.open();
      const { submissionId } = await first.submit("drift-1", "run", "default", configRef);
      const pending = await waitPending(first, submissionId);
      const cpBefore = await readCheckpoint(stateRoot, submissionId);
      assert.notEqual(cpBefore.configDigest, configRef.digest, "digest is from adapter config, not echo");
      await first.close();
      await second.open();
      await second.input(submissionId, {
        idempotencyKey: "kd",
        kind: "approve",
        target: pending.pendingInputs![0]!.id,
        payload: {},
      });
      const terminal = await waitTerminal(second, submissionId);
      if (expected === "config_drift") {
        assert.equal(terminal.status, "unanswered");
        assert.equal(terminal.error, "config_drift");
        assert.equal(mock.calls.length, 1);
        const cp = await readCheckpoint(stateRoot, submissionId);
        assert.equal(cp.phase, "closed");
      } else {
        assert.equal(terminal.status, "done");
        assert.equal(terminal.answer, "unchanged-config-with-config-ref finished");
        assert.equal(mock.calls.length, 2);
      }
    } finally {
      await first.close().catch(() => undefined);
      await second.close().catch(() => undefined);
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }
});

test("cancel during pending closes the checkpoint, retains receipts and rejects new keys", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: "call_b", name: "bash", arguments: { command: "echo bash > bash.txt" } },
            { id: "call_w", name: "write", arguments: { path: "w.txt", content: "w" } },
          ],
        }
      : { text: "never" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-cancel-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: ["bash", "write"] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("cancel-pending", "run");
    const pending = await waitPending(adapter, submissionId, 2);
    const bash = pending.pendingInputs!.find((item) => item.name === "bash")!;
    const write = pending.pendingInputs!.find((item) => item.name === "write")!;
    await adapter.input(submissionId, {
      idempotencyKey: "keep",
      kind: "approve",
      target: bash.id,
      payload: {},
    });
    const cancelled = await adapter.cancel(submissionId, { reason: "stop" });
    assert.equal(cancelled.state, "aborted");
    const terminal = await waitTerminal(adapter, submissionId);
    assert.equal(terminal.status, "unanswered");
    assert.equal(terminal.error, "aborted");
    assert.equal("pendingInputs" in terminal, false);
    const cp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(cp.phase, "closed");
    assert.ok(cp.receipts.keep);
    assert.equal(mock.calls.length, 1);
    assert.equal(existsSync(join(workspaceRoot, "default", "bash.txt")), false);
    assert.equal(existsSync(join(workspaceRoot, "default", "w.txt")), false);

    // Old-key replay still returns the original 202/inputId; new keys conflict.
    assert.deepEqual(
      await adapter.input(submissionId, {
        idempotencyKey: "keep",
        kind: "approve",
        target: bash.id,
        payload: {},
      }),
      { inputId: "in_pi_call_b" },
    );
    await assert.rejects(
      () =>
        adapter.input(submissionId, {
          idempotencyKey: "new-1",
          kind: "approve",
          target: write.id,
          payload: {},
        }),
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    const settled = await adapter.cancel(submissionId, {});
    assert.equal(settled.state, "settled");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("cancel during ready_to_resume/resuming stops the resume before approved tools run", async () => {
  for (const phase of ["ready_to_resume", "resuming"] as const) {
    let releaseGate: (() => void) | undefined;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo raced > raced.txt" } }] }
        : { text: "should never run" },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), `vela-pending-cancel-race-${phase}-`));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    const adapter = createOpenAIHarnessAdapter(
      adapterOptions(mock, workspaceRoot, stateRoot, {
        ...(phase === "ready_to_resume"
          ? { beforeResume: () => gate }
          : { beforeResumeRun: () => gate }),
      }),
    );
    try {
      await adapter.open();
      const { submissionId } = await adapter.submit(`race-${phase}`, "run");
      const pending = await waitPending(adapter, submissionId);
      const target = pending.pendingInputs![0]!.id;
      await adapter.input(submissionId, {
        idempotencyKey: `race-${phase}`,
        kind: "approve",
        target,
        payload: {},
      });
      await eventually(async () => {
        const cp = await readCheckpoint(stateRoot, submissionId);
        return cp.phase === phase ? cp : undefined;
      }, 10000);
      if (phase === "resuming") {
        // Reproduce the reviewer trace: ready_to_resume -> resuming -> updateSubmission running
        // -> cancel -> closed.
        await eventually(async () => {
          const status = await adapter.status(submissionId);
          return status.status === "running" ? status : undefined;
        }, 10000);
      }
      const cancelled = await adapter.cancel(submissionId, { reason: "race stop" });
      assert.equal(cancelled.state, "aborted");
      releaseGate!();
      await delay(100);
      assert.equal(mock.calls.length, 1, `no resumed model call after cancel (${phase})`);
      assert.equal(existsSync(join(workspaceRoot, "default", "raced.txt")), false);
      const terminal = await adapter.status(submissionId);
      assert.equal(terminal.status, "unanswered");
      assert.equal(terminal.error, "aborted");
      const cp = await readCheckpoint(stateRoot, submissionId);
      assert.equal(cp.phase, "closed");
      assert.deepEqual(
        await adapter.input(submissionId, {
          idempotencyKey: `race-${phase}`,
          kind: "approve",
          target,
          payload: {},
        }),
        { inputId: "in_pi_call_b" },
      );
      await assert.rejects(
        () =>
          adapter.input(submissionId, {
            idempotencyKey: `race-new-${phase}`,
            kind: "approve",
            target,
            payload: {},
          }),
        (error: unknown) => (error as { status?: number }).status === 409,
      );
    } finally {
      releaseGate!();
      await adapter.close();
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }
});

test("cancel racing the last /input decision aborts the scheduled resume before tools run", async () => {
  let releaseInput: (() => void) | undefined;
  let inputEntered: (() => void) | undefined;
  const inputGate = new Promise<void>((resolve) => {
    releaseInput = resolve;
  });
  const entered = new Promise<void>((resolve) => {
    inputEntered = resolve;
  });
  let releaseResumeRun: (() => void) | undefined;
  const resumeRunGate = new Promise<void>((resolve) => {
    releaseResumeRun = resolve;
  });
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo race > race.txt" } }] }
      : { text: "should never run" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-cancel-input-race-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, {
      beforeInputCommit: async () => {
        inputEntered!();
        await inputGate;
      },
      beforeResumeRun: () => resumeRunGate,
    }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("cancel-input-race", "run");
    const pending = await waitPending(adapter, submissionId);
    const target = pending.pendingInputs![0]!.id;
    const inputPromise = adapter.input(submissionId, {
      idempotencyKey: "race-input",
      kind: "approve",
      target,
      payload: {},
    });
    await entered;
    const cancelPromise = adapter.cancel(submissionId, { reason: "stop race" });
    releaseInput!();
    assert.deepEqual(await inputPromise, { inputId: "in_pi_call_b" });
    const cancelled = await cancelPromise;
    assert.equal(cancelled.state, "aborted");
    releaseResumeRun!();
    await delay(100);
    assert.equal(mock.calls.length, 1);
    assert.equal(existsSync(join(workspaceRoot, "default", "race.txt")), false);
    const status = await adapter.status(submissionId);
    assert.equal(status.status, "unanswered");
    assert.equal(status.error, "aborted");
    assert.equal((await readCheckpoint(stateRoot, submissionId)).phase, "closed");
  } finally {
    releaseInput!();
    releaseResumeRun!();
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("cancel during writeWaitingCheckpoint window settles aborted and does not persist a waiting pending", async () => {
  let entered: (() => void) | undefined;
  const waitingEntered = new Promise<void>((resolve) => {
    entered = resolve;
  });
  let releaseWaiting: (() => void) | undefined;
  const waitingGate = new Promise<void>((resolve) => {
    releaseWaiting = resolve;
  });
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) {
      return { toolCalls: [{ id: "call_b1", name: "bash", arguments: { command: "echo first > first.txt" } }] };
    }
    if (call.index === 2) {
      return { toolCalls: [{ id: "call_b2", name: "bash", arguments: { command: "echo second > second.txt" } }] };
    }
    return { text: "never" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-cancel-waiting-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  let waitingHooks = 0;
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, {
      beforeWaitingWrite: async () => {
        waitingHooks += 1;
        if (waitingHooks === 1) return;
        entered!();
        await waitingGate;
      },
    }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("cancel-waiting-window", "run");
    const pending = await waitPending(adapter, submissionId);
    await adapter.input(submissionId, {
      idempotencyKey: "k1",
      kind: "approve",
      target: pending.pendingInputs![0]!.id,
      payload: {},
    });
    await waitingEntered;
    const cancelled = await adapter.cancel(submissionId, { reason: "cancel waiting write" });
    assert.equal(cancelled.state, "aborted");
    releaseWaiting!();
    await delay(100);
    const status = await adapter.status(submissionId);
    assert.equal(status.status, "unanswered");
    assert.equal(status.error, "aborted");
    assert.equal("pendingInputs" in status, false);
    const cp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(cp.phase, "closed");
    assert.equal(cp.pending.some((entry: { id: string }) => entry.id === "pi_call_b2"), false);
    assert.equal(existsSync(join(workspaceRoot, "default", "first.txt")), true);
    assert.equal(existsSync(join(workspaceRoot, "default", "second.txt")), false);
  } finally {
    releaseWaiting!();
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("/input and prepareSleep are serialized: no 200 sleep while a decision/resume is in flight", async () => {
  let releaseInput: (() => void) | undefined;
  let inputEntered: (() => void) | undefined;
  const inputGate = new Promise<void>((resolve) => {
    releaseInput = resolve;
  });
  const entered = new Promise<void>((resolve) => {
    inputEntered = resolve;
  });
  let releaseResumeRun: (() => void) | undefined;
  const resumeRunGate = new Promise<void>((resolve) => {
    releaseResumeRun = resolve;
  });
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo once > once.txt" } }] }
      : { text: "slept then resumed", delayMs: 100 },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-sleep-race-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, {
      beforeInputCommit: async () => {
        inputEntered!();
        await inputGate;
      },
      beforeResumeRun: () => resumeRunGate,
    }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("sleep-race-input-wins", "run");
    const pending = await waitPending(adapter, submissionId);
    const target = pending.pendingInputs![0]!.id;
    const inputPromise = adapter.input(submissionId, {
      idempotencyKey: "race-sleep",
      kind: "approve",
      target,
      payload: {},
    });
    await entered;
    const sleepPromise = adapter.prepareSleep();
    releaseInput!();
    assert.deepEqual(await inputPromise, { inputId: "in_pi_call_b" });
    await assert.rejects(
      () => sleepPromise,
      (error: unknown) => (error as { status?: number }).status === 409,
    );
    releaseResumeRun!();
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "slept then resumed");
    assert.equal((await readFile(join(workspaceRoot, "default", "once.txt"), "utf8")).trim(), "once");
  } finally {
    releaseInput!();
    releaseResumeRun!();
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }

  // prepareSleep wins: sleeping adapter rejects decisions; after wake the pending is intact.
  const mock2 = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo awake > awake.txt" } }] }
      : { text: "awake done" },
  );
  const ws2 = await mkdtemp(join(tmpdir(), "vela-pending-sleep-race2-"));
  const st2 = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter2 = createOpenAIHarnessAdapter(adapterOptions(mock2, ws2, st2));
  try {
    await adapter2.open();
    const { submissionId } = await adapter2.submit("sleep-race-sleep-wins", "run");
    const pending = await waitPending(adapter2, submissionId);
    const target = pending.pendingInputs![0]!.id;
    const slept = await adapter2.prepareSleep();
    assert.equal(slept.state, "sleeping");
    await assert.rejects(
      () =>
        adapter2.input(submissionId, {
          idempotencyKey: "after-sleep",
          kind: "approve",
          target,
          payload: {},
        }),
      (error: unknown) => {
        const status = (error as { status?: number }).status;
        return status === 503 || status === 409;
      },
    );
    const cpSleeping = await readCheckpoint(st2, submissionId);
    assert.equal(cpSleeping.phase, "waiting");
    assert.equal(cpSleeping.pending[0].decision, null);
    await adapter2.wake();
    const afterWake = await adapter2.status(submissionId);
    assert.deepEqual(afterWake.pendingInputs, pending.pendingInputs);
    await adapter2.input(submissionId, {
      idempotencyKey: "after-wake",
      kind: "approve",
      target,
      payload: {},
    });
    const done = await waitTerminal(adapter2, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "awake done");
    assert.equal((await readFile(join(ws2, "default", "awake.txt"), "utf8")).trim(), "awake");
  } finally {
    await adapter2.close();
    await mock2.close();
    await rm(ws2, { recursive: true, force: true });
    await rm(st2, { recursive: true, force: true });
  }
});

test("concurrent last decisions are serialized by checkpoint version CAS", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: "call_b", name: "bash", arguments: { command: "echo b > b.txt" } },
            { id: "call_w", name: "write", arguments: { path: "w.txt", content: "w" } },
          ],
        }
      : { text: "both concurrent" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-cas-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: ["bash", "write"] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("cas-1", "run both");
    const pending = await waitPending(adapter, submissionId, 2);
    const bash = pending.pendingInputs!.find((item) => item.name === "bash")!;
    const write = pending.pendingInputs!.find((item) => item.name === "write")!;
    const [a, b] = await Promise.all([
      adapter.input(submissionId, { idempotencyKey: "ca", kind: "approve", target: bash.id, payload: {} }),
      adapter.input(submissionId, { idempotencyKey: "cb", kind: "approve", target: write.id, payload: {} }),
    ]);
    assert.deepEqual(a, { inputId: "in_pi_call_b" });
    assert.deepEqual(b, { inputId: "in_pi_call_w" });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "both concurrent");
    assert.equal(mock.calls.length, 2);
    const cp = await readCheckpoint(stateRoot, submissionId);
    assert.equal(cp.phase, "closed");
    assert.ok(cp.receipts.ca && cp.receipts.cb);
    assert.equal(cp.pending.every((entry: { decision: unknown }) => entry.decision !== null), true);
    assert.equal(await readFile(join(workspaceRoot, "default", "b.txt"), "utf8"), "b\n");
    assert.equal(await readFile(join(workspaceRoot, "default", "w.txt"), "utf8"), "w");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("cancel waiting for a slow run does not block submit for another submission (switch off)", async () => {
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) {
      return {
        toolCalls: [
          { id: "call_slow", name: "bash", arguments: { command: "touch started.txt; sleep 1.2; echo slow" } },
        ],
      };
    }
    return { text: "other done" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-cancel-block-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, {
      durablePending: false,
      approvalTools: [],
      env: {},
    }),
  );
  try {
    await adapter.open();
    const first = await adapter.submit("slow-1", "run slow");
    await mock.waitForCalls(1);
    await eventually(async () =>
      existsSync(join(workspaceRoot, "default", "started.txt")) ? true : undefined,
    );
    let cancelSettled = false;
    const cancelPromise = adapter.cancel(first.submissionId, { reason: "slow" }).then((result) => {
      cancelSettled = true;
      return result;
    });
    const startedAt = Date.now();
    const second = await adapter.submit("fast-2", "other");
    const submitElapsed = Date.now() - startedAt;
    assert.ok(submitElapsed < 800, `submit waited ${submitElapsed}ms behind cancel`);
    assert.equal(cancelSettled, false, "cancel is still waiting for the slow run");
    const cancelled = await cancelPromise;
    assert.equal(cancelled.state, "aborted");
    const firstTerminal = await waitTerminal(adapter, first.submissionId);
    assert.equal(firstTerminal.status, "unanswered");
    assert.equal(firstTerminal.error, "aborted");
    const secondDone = await waitTerminal(adapter, second.submissionId);
    assert.equal(secondDone.status, "done");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("pending survives a real process restart; crash before/during resume recover", async () => {
  // (0) waiting pending survives a new process.
  {
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo wait > wait.txt" } }] }
        : { text: "waiting resumed" },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-restart-"));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    try {
      const { child, stderr } = spawnPendingChild("waiting", mock, workspaceRoot, stateRoot);
      const code = await new Promise<number | null>((resolve) => child.on("exit", resolve));
      assert.equal(code, 9, stderr());
      const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
      try {
        await adapter.open();
        const records = await new Promise<SubmissionStatus[]>(async (resolve) => {
          const end = Date.now() + 10000;
          while (Date.now() < end) {
            const status = await adapter.status(1);
            if (status.status === "interrupted" && status.pendingInputs?.length) {
              resolve([status]);
              return;
            }
            await delay(20);
          }
          throw new Error("pending did not survive restart");
        });
        const pending = records[0]!;
        assert.equal(pending.state, "interrupted");
        assert.equal(pending.pendingInputs![0]!.id, "pi_call_b");
        assert.equal(pending.pendingInputs![0]!.kind, "tool_approval");
        assert.deepEqual(pending.pendingInputs![0]!.arguments, { command: "echo wait > wait.txt" });
        await adapter.input(1, {
          idempotencyKey: "restart-approve",
          kind: "approve",
          target: "pi_call_b",
          payload: {},
        });
        const done = await waitTerminal(adapter, 1);
        assert.equal(done.status, "done");
        assert.equal(done.answer, "waiting resumed");
      } finally {
        await adapter.close();
      }
    } finally {
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }

  // (1) decision persisted (ready_to_resume), killed before resume starts.
  {
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo once > once.txt" } }] }
        : { text: "recovered window 1", ...(call.index === 2 ? { delayMs: 300 } : {}) },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-crash1-"));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    try {
      const { child, stderr } = spawnPendingChild("crash-before-resume", mock, workspaceRoot, stateRoot);
      try {
        const cp = await eventually(async () => {
          try {
            const parsed = await readCheckpoint(stateRoot, 1);
            return parsed.phase === "ready_to_resume" ? parsed : undefined;
          } catch {
            return undefined;
          }
        }, 15000);
        assert.equal(cp.phase, "ready_to_resume");
      } finally {
        await terminate(child, "SIGKILL");
      }
      const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
      try {
        await adapter.open();
        // open() recovers ready_to_resume; the delayed model turn keeps recovery in progress.
        await assert.rejects(
          () => adapter.prepareSleep(),
          (error: unknown) => (error as { status?: number }).status === 409,
        );
        const done = await waitTerminal(adapter, 1);
        assert.equal(done.status, "done", stderr());
        assert.equal(done.answer, "recovered window 1");
      } finally {
        await adapter.close();
      }
    } finally {
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }

  // (2) killed during resume; new process reclaims the crashed `resuming` checkpoint.
  {
    const mock = await createMockModelServer((call) => {
      if (call.index === 1) {
        return { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo x >> count.txt" } }] };
      }
      if (call.index === 2) return { text: "stale child turn", delayMs: 1200 };
      return { text: "recovered window 2" };
    });
    const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-crash2-"));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    try {
      const { child, stderr } = spawnPendingChild("crash-during-resume", mock, workspaceRoot, stateRoot);
      try {
        await mock.waitForCalls(2, 15000);
        const cp = await eventually(async () => {
          try {
            const parsed = await readCheckpoint(stateRoot, 1);
            return parsed.phase === "resuming" ? parsed : undefined;
          } catch {
            return undefined;
          }
        }, 15000);
        assert.equal(cp.phase, "resuming");
      } finally {
        await terminate(child, "SIGKILL");
      }
      const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
      try {
        await adapter.open();
        const done = await waitTerminal(adapter, 1);
        assert.equal(done.status, "done", stderr());
        assert.equal(done.answer, "recovered window 2");
        const count = await readFile(join(workspaceRoot, "default", "count.txt"), "utf8");
        assert.equal(count.trim().split("\n").length, 1);
      } finally {
        await adapter.close();
      }
    } finally {
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  }
});

test("durable pending defaults off; explicit enable flips capabilities and opt-out omits them", async () => {
  const dir = await mkdtemp(join(tmpdir(), "vela-pending-durable-"));

  const defaultAdapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    stateRoot: dir,
    env: {},
  });
  assert.equal(defaultAdapter.capabilities().features.suspend, true);
  assert.equal("approvals" in defaultAdapter.capabilities().features, false);
  assert.equal("subagentCalls" in defaultAdapter.capabilities().features, false);
  assert.equal("eventWaits" in defaultAdapter.capabilities().features, false);
  assert.equal("inputInjection" in defaultAdapter.capabilities().features, false);
  assert.equal("artifacts" in defaultAdapter.capabilities().features, false);

  const enabledAdapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    stateRoot: dir,
    env: { VELA_DURABLE_PENDING: "1" },
  });
  assert.equal(enabledAdapter.capabilities().features.approvals, "live+decisions");
  assert.equal(enabledAdapter.capabilities().features.subagentCalls, true);
  assert.equal(enabledAdapter.capabilities().features.eventWaits, true);
  assert.equal(enabledAdapter.capabilities().features.artifacts, true);
  assert.equal("inputInjection" in enabledAdapter.capabilities().features, false);

  const disabledAdapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1",
    apiKey: "k",
    model: "m",
    stateRoot: dir,
    env: { VELA_DURABLE_PENDING: "off" },
  });
  assert.equal(disabledAdapter.capabilities().features.suspend, true);
  assert.equal("approvals" in disabledAdapter.capabilities().features, false);
  assert.equal("subagentCalls" in disabledAdapter.capabilities().features, false);
  assert.equal("eventWaits" in disabledAdapter.capabilities().features, false);
  assert.equal("inputInjection" in disabledAdapter.capabilities().features, false);
  assert.equal("artifacts" in disabledAdapter.capabilities().features, false);
  assert.throws(
    () => createOpenAIHarnessAdapter({
      baseURL: "http://127.0.0.1:1/v1",
      apiKey: "k",
      model: "m",
      stateRoot: dir,
      env: { VELA_DURABLE_PENDING: "flase" },
    }),
    /VELA_DURABLE_PENDING/,
  );
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo no > denied.txt" } }] }
      : { text: "denied continued" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-denied-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { durablePending: false }),
  );
  try {
    await adapter.open();
    const toolNames = ((mock.calls[0]?.body.tools ?? []) as Array<{ function?: { name?: string }; name?: string }>)
      .map((tool) => tool.function?.name ?? tool.name);
    assert.equal(toolNames.includes("call_agent"), false);
    assert.equal(toolNames.includes("wait_for_event"), false);
    const { submissionId } = await adapter.submit("disabled-1", "run bash");
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "denied continued");
    assert.equal(existsSync(join(workspaceRoot, "default", "denied.txt")), false);
    const tools = await adapter.toolCalls(submissionId, 50);
    assert.equal(tools.tools.length, 1);
    assert.equal(tools.tools[0]!.isError, true);
    assert.equal(tools.tools[0]!.status, "error");
    assert.match(tools.tools[0]!.error ?? "", /approval required/);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("switch-off default keeps legacy state file and does not auto-recover checkpoints on open", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo legacy > legacy.txt" } }] }
      : { text: "legacy done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-switch-off-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  // Explicitly false: approval tools fail closed, neutral tools absent.
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, {
      durablePending: false,
      approvalTools: [],
      env: {},
    }),
  );
  try {
    assert.equal(adapter.capabilities().features.suspend, true);
    await adapter.open();
    const { submissionId } = await adapter.submit("legacy-1", "run");
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "legacy done");
    assert.equal(existsSync(join(stateRoot, "openai-agents", "default", "runs", `${submissionId}.state.json`)), true);
    assert.equal(existsSync(join(stateRoot, "openai-agents", "default", "runs", `${submissionId}.checkpoint.json`)), false);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }

  // A checkpoint created by the switch-on path is not recovered by a switch-off open().
  const pendingMock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo should-not > no.txt" } }] }
      : { text: "never" },
  );
  const ws2 = await mkdtemp(join(tmpdir(), "vela-pending-switch-off-pending-"));
  const st2 = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const writer = createOpenAIHarnessAdapter(adapterOptions(pendingMock, ws2, st2));
  try {
    await writer.open();
    await writer.submit("pending-1", "run");
    await waitPending(writer, 1);
    await writer.close();
  } finally {
    await writer.close().catch(() => undefined);
  }
  const baseline = createOpenAIHarnessAdapter(
    adapterOptions(pendingMock, ws2, st2, { durablePending: false, approvalTools: [], env: {} }),
  );
  try {
    await baseline.open();
    await delay(100);
    assert.equal(pendingMock.calls.length, 1);
    const status = await baseline.status(1);
    assert.equal(status.status, "interrupted");
    assert.equal("pendingInputs" in status, false);
    assert.equal(existsSync(join(ws2, "default", "no.txt")), false);
  } finally {
    await baseline.close();
    await pendingMock.close();
    await rm(ws2, { recursive: true, force: true });
    await rm(st2, { recursive: true, force: true });
  }
});

test("prepareSleep ignores historical done submissions and accepts pure waiting", async () => {
  const mock = await createMockModelServer((call) => {
    if (call.index <= 3) return { text: `done-${call.index}` };
    if (call.index === 4) {
      return { toolCalls: [{ id: "call_wait", name: "bash", arguments: { command: "echo wait" } }] };
    }
    return { text: "pending final" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-history-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot));
  try {
    await adapter.open();
    for (let index = 0; index < 3; index += 1) {
      const submitted = await adapter.submit(`history-${index}`, "done");
      const done = await waitTerminal(adapter, submitted.submissionId);
      assert.equal(done.status, "done");
    }
    const pendingSubmission = await adapter.submit("history-pending", "pending");
    await waitPending(adapter, pendingSubmission.submissionId);
    const slept = await adapter.prepareSleep();
    assert.equal(slept.state, "sleeping");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("shared HTTP server /input route drives the framework shim and keeps v1 status placed", { timeout: 30000 }, async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo http > http.txt" } }] }
      : { text: "http pending done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-http-ws-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-http-st-"));
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const key of [
    "DATABASE_URL",
    "VELA_DATABASE_URL",
    "VELA_HARNESS_PREFIX",
    "VELA_ACTOR_METADATA_DIR",
    "VELA_MODEL_PROVIDER",
    "VELA_MODEL_ID",
  ]) {
    delete env[key];
  }
  Object.assign(env, {
    VELA_API_TOKEN: TOKEN,
    VELA_HARNESS_ID: "pending-http",
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_LLM_BASE_URL: mock.url,
    VELA_LLM_API_KEY: "k",
    VELA_LLM_MODEL: "m",
    VELA_LLM_API: "chat_completions",
    VELA_WORKSPACE_ROOT: workspaceRoot,
    VELA_STATE_DIR: stateRoot,
    VELA_DURABLE_PENDING: "1",
    VELA_APPROVAL_TOOLS: "bash",
  });
  const child = spawn(process.execPath, ["dist/server.js"], {
    cwd: runtimeRoot,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let buffer = "";
  let stderr = "";
  const events: Array<Record<string, unknown>> = [];
  child.stderr!.on("data", (chunk) => {
    stderr += chunk;
  });
  child.stdout!.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop()!;
    for (const line of lines) {
      try {
        events.push(JSON.parse(line) as Record<string, unknown>);
      } catch {
        /* ignore non-JSON library output */
      }
    }
  });
  try {
    const ready = await eventually(async () =>
      events.find((event) => event.event === "listening"),
    );
    const base = `http://127.0.0.1:${(ready!.address as { port: number }).port}`;
    const api = async (path: string, body?: unknown, expected = 200) => {
      const response = await fetch(base + path, {
        method: body === undefined ? "GET" : "POST",
        headers: { authorization: `Bearer ${TOKEN}`, "content-type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(10000),
      });
      const text = await response.text();
      assert.equal(response.status, expected, text);
      return text === "" ? undefined : JSON.parse(text);
    };
    const caps = await api("/capabilities");
    assert.equal(caps.features.approvals, "live+decisions");
    assert.equal(caps.features.subagentCalls, true);
    assert.equal(caps.features.eventWaits, true);
    assert.equal("inputInjection" in caps.features, false);
    const submitted = await api("/submissions", { requestId: "http-pending-1", prompt: "run" }, 202);
    const id = submitted.submissionId as number;
    const pendingRecord = await eventually(async () => {
      const record = await api(`/submissions/${id}`);
      return record.status === "placed" && (record.pendingInputs?.length ?? 0) > 0
        ? record
        : undefined;
    });
    assert.equal(pendingRecord.status, "placed");
    assert.equal(pendingRecord.pendingInputs[0].id, "pi_call_b");
    assert.equal((await api("/capabilities")).features.suspend, true);
    const accepted = await api(
      `/submissions/${id}/input`,
      { idempotencyKey: "http-k", kind: "approve", target: "pi_call_b", payload: {} },
      202,
    );
    assert.deepEqual(accepted, {
      submissionId: id,
      inputId: "in_pi_call_b",
      accepted: true,
    });
    const done = await eventually(async () => {
      const record = await api(`/submissions/${id}`);
      return record.status === "done" ? record : undefined;
    });
    assert.equal(done.status, "done");
    assert.equal(done.answerEntry.model[0].content[0].text, "http pending done");
    const messageTarget = await api(
      `/submissions/${id}/input`,
      { idempotencyKey: "http-msg", kind: "message", target: "pi_call_b", payload: { text: "hi" } },
      400,
    );
    assert.equal(typeof messageTarget.error, "string");
    const messageNoTarget = await api(
      `/submissions/${id}/input`,
      { idempotencyKey: "http-msg-no-target", kind: "message", payload: { text: "hi" } },
      400,
    );
    assert.match(messageNoTarget.error, /message input is not supported/);
  } finally {
    await terminate(child, "SIGTERM").catch(async () => {
      if (child.exitCode === null) await terminate(child, "SIGKILL");
    });
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("artifacts: result passthrough, GET exposure, idempotency and call_agent validation", async () => {
  const marker = `oa-art-${Date.now()}`;
  const inputArtifacts = [{ uri: `s3://bucket/${marker}/input.txt`, mediaType: "text/plain" }];
  const resultArtifacts = [{
    uri: `s3://bucket/${marker}/report.pdf`,
    mediaType: "application/pdf",
    name: "report.pdf",
    size: 1234,
    digest: "sha256:abc",
  }];
  const outputMarker = `result-${marker}`;
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) {
      return {
        toolCalls: [{
          id: `call_art_${marker}`,
          name: "call_agent",
          arguments: { agent: "analyst", prompt: `make ${marker}`, artifacts: inputArtifacts },
        }],
      };
    }
    const text = JSON.stringify(call.body.messages ?? []);
    return {
      text: text.includes(outputMarker) && text.includes(resultArtifacts[0]!.uri)
        ? `artifacts-seen-${marker}`
        : `artifacts-missing-${marker}`,
    };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-artifacts-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    assert.equal(adapter.capabilities().features.artifacts, true);
    await adapter.open();
    const { submissionId } = await adapter.submit(`artifacts-${marker}`, "produce artifacts");
    const pending = await waitPending(adapter, submissionId);
    const target = pending.pendingInputs![0]!;
    assert.equal(target.kind, "subagent_call");
    assert.deepEqual(target.arguments, {
      agent: "analyst",
      prompt: `make ${marker}`,
      artifacts: inputArtifacts,
    });
    assert.equal("artifacts" in pending, false);

    const invalidPayloads: Array<[string, unknown]> = [
      ["too-many", Array.from({ length: 65 }, (_, index) => ({ uri: `s3://bucket/${index}` }))],
      ["oversize", [{ uri: `s3://bucket/${"a".repeat(2200)}` }]],
      ["unknown-field", [{ uri: "s3://bucket/x", extra: true }]],
      ["missing-uri", [{}]],
    ];
    for (const [label, artifacts] of invalidPayloads) {
      await assert.rejects(
        () =>
          adapter.input(submissionId, {
            idempotencyKey: `invalid-${label}-${marker}`,
            kind: "result",
            target: target.id,
            payload: { output: "x", artifacts: artifacts as never },
          }),
        (error: unknown) => {
          assert.equal((error as { status?: number }).status, 400, label);
          assert.match((error as Error).message, /artifacts/, label);
          return true;
        },
      );
    }
    const stillPending = await adapter.status(submissionId);
    assert.equal("artifacts" in stillPending, false);
    assert.deepEqual(stillPending.pendingInputs?.map((item) => item.id), [target.id]);

    const body = {
      idempotencyKey: `result-${marker}`,
      kind: "result" as const,
      target: target.id,
      payload: { output: { answer: outputMarker }, artifacts: resultArtifacts },
    };
    const accepted = await adapter.input(submissionId, body);
    assert.deepEqual(accepted, { inputId: `in_${target.id}` });
    assert.deepEqual(await adapter.input(submissionId, body), accepted);

    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, `artifacts-seen-${marker}`);
    assert.deepEqual(done.artifacts, resultArtifacts);
    const resumedMessages = JSON.stringify(mock.calls[1]?.body?.messages ?? []);
    assert.match(resumedMessages, new RegExp(outputMarker));
    assert.match(resumedMessages, new RegExp(resultArtifacts[0]!.uri));
    const tools = await adapter.toolCalls(submissionId, 50);
    const toolRecord = tools.tools.find((record) => record.callId === `call_art_${marker}`);
    assert.ok(toolRecord);
    assert.match(JSON.stringify(toolRecord.output), new RegExp(resultArtifacts[0]!.uri));
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("artifacts: parallel result inputs merge in arrival order and dedupe identical refs", async () => {
  const marker = `oa-merge-${Date.now()}`;
  const a = { uri: `s3://bucket/${marker}/a.pdf`, name: "a.pdf" };
  const b = { uri: `s3://bucket/${marker}/b.pdf`, mediaType: "application/pdf" };
  const c = { uri: `s3://bucket/${marker}/c.pdf`, size: 5 };
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: `call_a_${marker}`, name: "call_agent", arguments: { agent: "a", prompt: "one" } },
            { id: `call_b_${marker}`, name: "call_agent", arguments: { agent: "b", prompt: "two" } },
          ],
        }
      : { text: "merged-final" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-artifacts-merge-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit(`artifacts-merge-${marker}`, "parallel artifacts");
    const pending = await waitPending(adapter, submissionId, 2);
    const first = pending.pendingInputs!.find((item) => item.callId === `call_a_${marker}`)!;
    const second = pending.pendingInputs!.find((item) => item.callId === `call_b_${marker}`)!;
    await adapter.input(submissionId, {
      idempotencyKey: `result-a-${marker}`,
      kind: "result",
      target: first.id,
      payload: { output: "child-a", artifacts: [a, b, a] },
    });
    const mid = await adapter.status(submissionId);
    assert.deepEqual(mid.artifacts, [a, b], "first result is visible immediately");
    await adapter.input(submissionId, {
      idempotencyKey: `result-b-${marker}`,
      kind: "result",
      target: second.id,
      payload: { output: "child-b", artifacts: [b, c] },
    });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.deepEqual(done.artifacts, [a, b, c]);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("artifacts: more than 64 distinct result refs keep the first 64 in arrival order", async () => {
  const marker = `oa-cap-${Date.now()}`;
  const first = Array.from({ length: 40 }, (_, index) => ({ uri: `s3://bucket/${marker}/first-${index}` }));
  const second = Array.from({ length: 40 }, (_, index) => ({ uri: `s3://bucket/${marker}/second-${index}` }));
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [
            { id: `call_cap_a_${marker}`, name: "call_agent", arguments: { agent: "a", prompt: "one" } },
            { id: `call_cap_b_${marker}`, name: "call_agent", arguments: { agent: "b", prompt: "two" } },
          ],
        }
      : { text: "capped-final" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-artifacts-cap-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit(`artifacts-cap-${marker}`, "many artifacts");
    const pending = await waitPending(adapter, submissionId, 2);
    const firstPending = pending.pendingInputs!.find((item) => item.callId === `call_cap_a_${marker}`)!;
    const secondPending = pending.pendingInputs!.find((item) => item.callId === `call_cap_b_${marker}`)!;
    await adapter.input(submissionId, {
      idempotencyKey: `cap-a-${marker}`,
      kind: "result",
      target: firstPending.id,
      payload: { output: "a", artifacts: first },
    });
    await adapter.input(submissionId, {
      idempotencyKey: `cap-b-${marker}`,
      kind: "result",
      target: secondPending.id,
      payload: { output: "b", artifacts: second },
    });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.artifacts!.length, 64);
    assert.deepEqual(done.artifacts, [...first, ...second.slice(0, 24)]);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("artifacts: final output artifacts merge with result artifacts", async () => {
  const marker = `oa-final-art-${Date.now()}`;
  const resultA = { uri: `s3://bucket/${marker}/result-a.pdf`, name: "result-a.pdf" };
  const shared = { uri: `s3://bucket/${marker}/shared.pdf`, mediaType: "application/pdf" };
  const finalC = { uri: `s3://bucket/${marker}/final-c.pdf`, size: 9 };
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: `call_final_${marker}`, name: "call_agent", arguments: { agent: "a", prompt: "p" } }] }
      : { text: JSON.stringify({ answer: "final-output", artifacts: [shared, finalC] }) },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-artifacts-final-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit(`artifacts-final-${marker}`, "final artifacts");
    const pending = await waitPending(adapter, submissionId);
    await adapter.input(submissionId, {
      idempotencyKey: `result-final-${marker}`,
      kind: "result",
      target: pending.pendingInputs![0]!.id,
      payload: { output: "child", artifacts: [resultA, shared] },
    });
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.match(done.answer ?? "", /final-output/);
    assert.deepEqual(done.artifacts, [resultA, shared, finalC]);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("invalid call_agent argument artifacts return a tool error without parking", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [{
            id: "call_bad_artifacts",
            name: "call_agent",
            arguments: {
              agent: "analyst",
              prompt: "bad",
              artifacts: [{ uri: `s3://bucket/${"a".repeat(2200)}` }],
            },
          }],
        }
      : {
          text: JSON.stringify(call.body.messages ?? []).includes("invalid_artifacts")
            ? "bad-artifacts-seen"
            : "bad-artifacts-missing",
        },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-bad-artifacts-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
  const adapter = createOpenAIHarnessAdapter(
    adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: [] }),
  );
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("bad-artifacts", "invalid call_agent artifacts");
    const done = await waitTerminal(adapter, submissionId);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "bad-artifacts-seen");
    assert.equal("pendingInputs" in done, false);
    const tools = await adapter.toolCalls(submissionId, 50);
    const record = tools.tools.find((entry) => entry.callId === "call_bad_artifacts");
    assert.ok(record);
    assert.equal(record.isError, true);
    assert.match(JSON.stringify(record.output), /invalid_artifacts/);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});
