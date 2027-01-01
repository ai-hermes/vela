import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Agent, RunContext, RunState, RunToolCallItem, RunToolCallOutputItem, UserError } from "@openai/agents";
import { createOpenAISpikeHarnessAdapter as createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { ConversationStore, WorkspaceStore } from "../src/adapters/openai-agents/store.js";
import { frameworkSubmissionView } from "../src/adapters/openai-agents/framework-adapter.js";
import { automaticRecovery, digestOriginalArguments } from "../src/adapters/openai-agents/recovery.js";
import type { PendingDecision, PendingEntry, RunCheckpoint } from "../src/adapters/openai-agents/pending.js";
import type { ToolExecutionStart } from "../src/adapters/openai-agents/storage.js";
import { createLocalTools } from "../src/adapters/openai-agents/tools.js";
import {
  inputDigest,
  type OpenAIAdapterOptions,
} from "../src/adapters/openai-agents/index.js";
import type { OpenAIHarnessAdapter, ProgressSnapshot, SubmissionStatus } from "../src/adapters/openai-agents/types.js";
import type { ProtocolObject, SubmissionIdentity } from "../src/protocol.js";
import { currentToolContext, type ToolContext } from "../src/tool-context.js";
import { createMockModelServer, type MockModelServer, type MockResponder } from "./openai-agents-mock.js";

const testDir = dirname(fileURLToPath(import.meta.url));
const runtimeRoot = join(testDir, "..");
const TOKEN = "test-token-at-least-16-chars";
const TOOL_IDENTITY_ENV = { VELA_TENANT_ID: "tenant-1", VELA_AGENT_ID: "agent-1" };
const REQUEST_IDENTITY = { tenantId: "tenant-1", agentId: "AbCd0000-0000-4000-8000-000000000001" };
const OTHER_AGENT_ID = "abcd0000-0000-4000-8000-000000000002";

function toolKey(identity: SubmissionIdentity, aggregateId: string, requestId: string, callId: string): string {
  return createHash("sha256")
    .update(JSON.stringify([identity.tenantId, identity.agentId, aggregateId, requestId, callId]))
    .digest("hex");
}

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
  aggregateId = "default",
  identity?: SubmissionIdentity,
): { child: ChildProcess; stderr: () => string } {
  let stderr = "";
  const child = spawn(
    process.execPath,
    ["--import", "tsx", join(testDir, "openai-agents-crash-child.ts"), JSON.stringify(identity ?? {})],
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
        VELA_CRASH_AGGREGATE: aggregateId,
        ...TOOL_IDENTITY_ENV,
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
    const store = new ConversationStore(workspaceRoot, stateRoot, "default");
    const [execution] = await store.readToolExecutions(submissionId);
    assert.equal(execution?.status, "done");
    assert.deepEqual(execution.arguments, override);
    assert.deepEqual(JSON.parse(execution.originalArguments), item.arguments);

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

for (const env of [TOOL_IDENTITY_ENV, { ...TOOL_IDENTITY_ENV, VELA_AGENT_ID: "\u3000\t" }]) {
  const hasEnvKey = env.VELA_AGENT_ID === TOOL_IDENTITY_ENV.VELA_AGENT_ID;
  test(`legacy waiting submission recovers in a new process ${hasEnvKey ? "with an env key" : "without a key"}`, async () => {
    const mock = await createMockModelServer((call) =>
      call.index === 1
        ? { toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo wait > wait.txt" } }] }
        : { text: "waiting resumed" },
    );
    const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-pending-restart-"));
    const stateRoot = await mkdtemp(join(tmpdir(), "vela-pending-st-"));
    try {
      const aggregateId = "team-restart";
      const { child, stderr } = spawnPendingChild("waiting", mock, workspaceRoot, stateRoot, aggregateId);
      const code = await new Promise<number | null>((resolve) => child.on("exit", resolve));
      assert.equal(code, 9, stderr());
      const saved = await readCheckpoint(stateRoot, 1, aggregateId);
      assert.equal(saved.pending[0].callId, "call_b");
      const invocations: ToolContext[] = [];
      const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot, {
        env,
        now: () => {
          const invocation = currentToolContext();
          if (invocation) invocations.push(invocation);
          return Date.now();
        },
      }));
      try {
        await adapter.open();
        assert.deepEqual(
          await adapter.submit("req-waiting", "retry", aggregateId, undefined, REQUEST_IDENTITY),
          { submissionId: 1, requestId: "req-waiting" },
        );
        const stored = await new ConversationStore(workspaceRoot, stateRoot, aggregateId).findBySubmissionId(1);
        assert.ok(stored);
        assert.equal("tenantId" in stored, false);
        assert.equal("agentId" in stored, false);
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
        assert.equal(pending.pendingInputs![0]!.callId, saved.pending[0].callId);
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
        assert.equal((await adapter.toolCalls(1, 50)).tools[0]?.callId, saved.pending[0].callId);
        assert.equal(await readFile(join(workspaceRoot, aggregateId, "wait.txt"), "utf8"), "wait\n");
        if (hasEnvKey) {
          assert.ok(invocations.length > 0);
          const idempotencyKey = toolKey({ tenantId: "tenant-1", agentId: "agent-1" }, aggregateId, "req-waiting", "call_b");
          for (const invocation of invocations) assert.deepEqual(invocation, { callId: "call_b", idempotencyKey });
        } else {
          assert.deepEqual(invocations, []);
        }
      } finally {
        await adapter.close();
      }
    } finally {
      await mock.close();
      await rm(workspaceRoot, { recursive: true, force: true });
      await rm(stateRoot, { recursive: true, force: true });
    }
  });
}

test("persisted identity survives park, wake and a process exit at the start of an approved tool", { timeout: 30000 }, async () => {
  const callId = "call_b";
  const mock = await createMockModelServer((call) => call.index === 1
    ? { toolCalls: [{ id: callId, name: "bash", arguments: { command: "echo once >> identity.txt" } }] }
    : { text: "identity recovered" });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-identity-ws-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-identity-st-"));
  const { child, stderr } = spawnPendingChild("crash-in-tool", mock, workspaceRoot, stateRoot, "default", REQUEST_IDENTITY);
  const invocations: ToolContext[] = [];
  const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot, {
    env: { VELA_TENANT_ID: "changed-tenant", VELA_AGENT_ID: OTHER_AGENT_ID },
    now: () => {
      const invocation = currentToolContext();
      if (invocation) invocations.push(invocation);
      return Date.now();
    },
  }));
  try {
    const [code] = await once(child, "exit");
    assert.equal(code, 10, stderr());
    const firstInvocation = JSON.parse(await readFile(join(stateRoot, "first-tool-context.json"), "utf8"));
    assert.deepEqual(firstInvocation, {
      callId,
      idempotencyKey: toolKey(REQUEST_IDENTITY, "default", "req-crash-in-tool", callId),
    });
    assert.equal((await readCheckpoint(stateRoot, 1)).phase, "resuming");
    assert.equal(existsSync(join(workspaceRoot, "default", "identity.txt")), false);
    await adapter.open();
    const done = await waitTerminal(adapter, 1);
    assert.equal(done.status, "done");
    assert.equal(done.answer, "identity recovered");
    assert.ok(invocations.length > 0);
    for (const invocation of invocations) assert.deepEqual(invocation, firstInvocation);
    assert.equal(await readFile(join(workspaceRoot, "default", "identity.txt"), "utf8"), "once\n");
  } finally {
    await terminate(child);
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("crash before/during pending resume recovers", async () => {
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

const recoveryDecision = (kind: PendingDecision["kind"], payload: ProtocolObject = {}): PendingDecision => ({
  kind, payload, at: 1, digest: "test", idempotencyKey: `saved-${kind}`,
});

async function recoveryFixture(
  t: TestContext,
  calls: Array<{ id: string; name: string; arguments: ProtocolObject }>,
  continuation: MockResponder = () => ({ text: "continued" }),
) {
  const root = await mkdtemp(join(tmpdir(), "vela-tool-recovery-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const mock = await createMockModelServer((call) => call.index === 1 ? { toolCalls: calls } : continuation(call));
  const options = adapterOptions(mock, workspaceRoot, stateRoot, {
    approvalTools: [...new Set(calls.map(({ name }) => name))], env: TOOL_IDENTITY_ENV,
  });
  const first = createOpenAIHarnessAdapter(options);
  const adapters = [first];
  t.after(async () => {
    for (const adapter of adapters.reverse()) await adapter.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });
  await first.open();
  await first.submit("recovery", "start");
  await waitPending(first, 1, calls.length);
  await first.close();
  const store = new ConversationStore(workspaceRoot, stateRoot, "default");
  const checkpoint = (await store.readCheckpoint(1))!;
  const open = async (extra: Partial<OpenAIAdapterOptions> = {}) => {
    const adapter = createOpenAIHarnessAdapter({ ...options, ...extra });
    adapters.push(adapter);
    await adapter.open();
    return adapter;
  };
  const seed = (call: typeof calls[number], overrides: Partial<ToolExecutionStart> = {}, key: string | null = "persisted-key") => {
    const originalArguments = JSON.stringify(call.arguments);
    return store.startToolExecution(1, {
      requestId: "recovery", agentName: "vela", name: call.name, callId: call.id, arguments: call.arguments,
      originalArguments, originalArgumentsDigest: digestOriginalArguments(originalArguments),
      recoveryAttempts: 0, automaticReruns: 0, policy: "requiresManualResolution", ...overrides,
    }, () => ({ startedAt: 1, idempotencyKey: key }));
  };
  const arm = (pending: PendingEntry[], updates: Partial<RunCheckpoint> = {}) =>
    store.writeCheckpoint(1, { ...checkpoint, phase: "resuming", pending, ...updates });
  const outputs = () => (mock.calls.at(-1)?.body.messages as Array<{ role: string; tool_call_id?: string; content: string }>)
    .filter(({ role }) => role === "tool");
  return { checkpoint, open, arm, seed, store, mock, outputs, stateRoot };
}

for (const scenario of ["reject", "error", "too large", "missing key", "automatic", "legacy"] as const) {
  test(`tool recovery keeps the original result slot (${scenario})`, async (t) => {
    const read = ["missing key", "automatic"].includes(scenario);
    const call: { id: string; name: string; arguments: ProtocolObject } = read
      ? { id: "saved", name: "read", arguments: { path: "probe.txt" } }
      : { id: "saved", name: "bash", arguments: { command: "printf bad > marker.txt" } };
    const f = await recoveryFixture(t, [call]);
    await writeFile(join(f.store.cwd, "probe.txt"), "persisted file");
    await f.seed(call, {
      policy: scenario === "missing key" ? "retryable" : read ? "idempotent" : "requiresManualResolution",
      ...(scenario === "too large" ? { arguments: { command: "x".repeat(8500) } } : {}),
    }, scenario === "missing key" ? null : "persisted-key");
    await f.arm(f.checkpoint.pending.map((entry) => ({ ...entry, decision: recoveryDecision("approve") })));
    if (scenario === "legacy") {
      await f.store.writeRunState(1, f.checkpoint.runState);
      await f.store.upsertSubmission({ ...(await f.store.findBySubmissionId(1))!, status: "running" });
    }
    const adapter = await f.open(scenario === "legacy" ? { durablePending: false } : {});
    if (scenario === "legacy") await adapter.wake();
    if (["reject", "error", "missing key"].includes(scenario)) {
      const parked = await waitPending(adapter, 1);
      assert.deepEqual(parked.pendingInputs?.map(({ id, kind }) => [id, kind]), [["tr_saved", "tool_recovery"]]);
      assert.equal(f.mock.calls.length, 1);
      await assert.rejects(readFile(join(f.store.cwd, "marker.txt")), { code: "ENOENT" });
      await adapter.prepareSleep();
      await adapter.wake();
      await adapter.input(1, {
        target: "tr_saved", idempotencyKey: "resolution",
        ...(scenario === "error"
          ? { kind: "error", payload: { code: "expired", message: "timed out" } } as const
          : { kind: "reject", payload: { reason: "declined" } } as const),
      });
    }
    assert.equal((await waitTerminal(adapter, 1)).status, "done");
    const [result] = f.outputs();
    assert.equal(result?.tool_call_id, "saved");
    if (scenario === "automatic") assert.match(result!.content, /persisted file/);
    else assert.equal(JSON.parse(result!.content).error.code,
      scenario === "error" ? "expired" : scenario === "too large" ? "arguments_too_large"
        : ["reject", "missing key"].includes(scenario) ? "rejected" : "interrupted");
    assert.equal((await f.store.readToolExecutions(1))[0]?.automaticReruns,
      scenario === "automatic" ? 1 : 0);
    await assert.rejects(readFile(join(f.store.cwd, "marker.txt")), { code: "ENOENT" });
  });
}

test("retryable recovery requires a persisted key and a current verified retryable registration", () => {
  assert.equal(automaticRecovery("retryable", "retryable", "key"), true);
  assert.equal(automaticRecovery("retryable", "retryable", null), false);
  assert.equal(automaticRecovery("retryable", "idempotent", "key"), false);
});

test("an idempotent orphan is abandoned and model reissue allocates a distinct invocation", async (t) => {
  const call = { id: "first-read", name: "read", arguments: { path: "memo.txt" } };
  const fixtureCall = { id: "seed", name: "bash", arguments: { command: "true" } };
  const f = await recoveryFixture(t, [fixtureCall], ({ index }) => index === 2
    ? { toolCalls: [{ ...call, id: "second-read" }] }
    : { text: "continued" });
  await writeFile(join(f.store.cwd, "memo.txt"), "memo");
  await f.seed(call, { policy: "idempotent" });
  await f.arm([], { runState: new RunState(new RunContext(), "read the memo", new Agent({ name: "vela" }), 10).toString() });
  assert.equal((await waitTerminal(await f.open(), 1)).status, "done");
  const [original, replacement] = await f.store.readToolExecutions(1);
  assert.deepEqual([original?.status, replacement?.status], ["abandoned", "done"]);
  assert.deepEqual([original?.callIdentity, replacement?.callIdentity], ["first-read", "second-read"]);
  assert.notEqual(original?.idempotencyKey, replacement?.idempotencyKey);
  assert.match(f.outputs()[0]!.content, /memo/);
});

for (const durablePending of [false, true]) {
  test(`fail-closed orphan takes precedence over reissue and new recovery waits (${durablePending ? "durable" : "legacy"})`, async (t) => {
    const original = { id: "original", name: "bash", arguments: { command: "printf bad > marker.txt" } };
    const f = await recoveryFixture(t, [original]);
    await f.seed(original);
    await f.seed({ ...original, id: "unsafe" });
    await f.seed({ id: "read", name: "read", arguments: { path: "memo.txt" } }, { policy: "idempotent" });
    const old = f.checkpoint.pending.map((entry) => ({ ...entry, decision: recoveryDecision("approve") }));
    await f.arm(old);
    if (!durablePending) {
      await f.store.writeRunState(1, f.checkpoint.runState);
      await f.store.upsertSubmission({ ...(await f.store.findBySubmissionId(1))!, status: "running" });
    }
    const adapter = await f.open({ durablePending });
    if (!durablePending) await adapter.wake();
    const result = await adapter.status(1);
    assert.equal(result.status, durablePending ? "unanswered" : "interrupted");
    assert.match(result.error!, /no original result slot/);
    const view = frameworkSubmissionView(result, durablePending);
    assert.equal(view.status, "unanswered");
    assert.equal(view.reason, result.error);
    assert.equal(result.pendingInputs?.length ?? 0, 0);
    assert.equal(f.mock.calls.length, 1);
    assert.deepEqual((await f.store.readToolExecutions(1)).map(({ status }) => status), ["started", "started", "started"]);
    await assert.rejects(readFile(join(f.store.cwd, "marker.txt")), { code: "ENOENT" });
  });
}

test("a retained result repairs a reused call identity after a failed settle commit", async (t) => {
  const call = { id: "repeat", name: "bash", arguments: { command: "printf bad > marker.txt" } };
  const f = await recoveryFixture(t, [call]);
  await f.seed(call, { agentName: "other" });
  const original = await f.seed(call);
  assert.equal(original?.callIdentity, "repeat#2");
  const captured = await f.store.readToolExecutions(1);
  await f.store.settleToolExecution(1, captured[0]!.callIdentity, {
    callId: "repeat", name: "bash", arguments: call.arguments, status: "done",
    startedAt: 1, endedAt: 2, durationMs: 1, isError: false, error: null, output: [],
  });
  await f.store.appendToolRecord(1, {
    callId: "repeat", name: "bash", kind: "model", parentCallId: null, arguments: call.arguments, status: "done",
    startedAt: 1, endedAt: 2, durationMs: 1, isError: false, error: null, diagnostics: [], truncated: false,
    output: [{ type: "text", text: "retained #2" }],
  });
  await f.arm(f.checkpoint.pending.map((entry) => ({ ...entry, decision: recoveryDecision("approve") })));
  assert.equal((await waitTerminal(await f.open(), 1)).status, "done");
  assert.equal(f.outputs()[0]?.content, "retained #2");
  const settled = (await f.store.readToolExecutions(1)).find(({ callIdentity }) => callIdentity === "repeat#2");
  assert.equal(settled?.status, "done");
  await assert.rejects(readFile(join(f.store.cwd, "marker.txt")), { code: "ENOENT" });
});

test("a mixed checkpoint never settles a reused ID with the preceding invocation's output", async (t) => {
  const old = { id: "repeat", name: "bash", arguments: { command: "printf a >> effects.txt" } };
  const next = { ...old, arguments: { command: "printf b >> effects.txt" } };
  const f = await recoveryFixture(t, [next]);
  await writeFile(join(f.store.cwd, "effects.txt"), "a");
  await f.seed(old);
  assert.equal((await f.seed(next))?.callIdentity, "repeat#2");
  const agent = new Agent({
    name: "vela", tools: createLocalTools({ cwd: f.store.cwd, approvalTools: new Set(["bash"]), sink: { settle() {} } }),
  });
  const state = await RunState.fromString(agent, f.checkpoint.runState);
  state._generatedItems.unshift(
    new RunToolCallItem({ type: "function_call", name: old.name, callId: old.id, arguments: JSON.stringify(old.arguments) }, agent),
    new RunToolCallOutputItem({
      type: "function_call_result", name: old.name, callId: old.id, status: "completed", output: "old result",
    }, agent, "old result"),
  );
  await f.arm([], { runState: state.toString() });
  const adapter = await f.open();
  assert.deepEqual((await waitPending(adapter, 1)).pendingInputs?.map(({ id }) => id), ["tr_repeat#2"]);
  const parked = await RunState.fromString(agent, (await f.store.readCheckpoint(1))!.runState);
  assert.equal(parked._context.isToolApproved({ toolName: "bash", callId: "repeat" }), true);
  const [completed, waiting] = await f.store.readToolExecutions(1);
  assert.equal(completed?.status, "done");
  assert.deepEqual(completed.result.output, [{ type: "text", text: "old result" }]);
  assert.equal(waiting?.status, "started");
  assert.equal(await readFile(join(f.store.cwd, "effects.txt"), "utf8"), "a");
  assert.equal(f.mock.calls.length, 1);
});

for (const [policy, recovery] of [
  ["retryable", "undecided"],
  ["requiresManualResolution", "approve"],
  ["requiresManualResolution", "reject"],
  ["retryable", "user error"],
  ["requiresManualResolution", "missing pair"],
] as const) {
  test(`mixed checkpoint preserves ${recovery} recovery and SDK decisions (${policy} orphan)`, async (t) => {
    const original = { id: "original", name: "bash", arguments: { command: "printf yes >> reran.txt" } };
    const sdk = { id: "sdk", name: "bash", arguments: { command: "printf yes > sdk.txt" } };
    const orphan = { id: "orphan", name: "bash", arguments: { command: "printf bad > orphan.txt" } };
    const fallback = recovery === "user error" || recovery === "missing pair";
    const sdkOwed = recovery === "undecided" || fallback;
    const f = await recoveryFixture(t, sdkOwed ? [original, sdk] : [original],
      () => recovery === "missing pair" ? { badRequest: "No tool output found for function call orphan" } : { text: "continued" });
    await f.seed(original);
    await f.seed(orphan, { policy });
    const saved: PendingEntry = {
      ...f.checkpoint.pending[0]!, callId: original.id, id: "tr_original", kind: "tool_recovery",
      decision: recovery === "undecided" ? null : recoveryDecision(recovery === "approve" ? "approve" : "reject", { reason: "declined" }),
    };
    const originalPending = f.checkpoint.pending.find(({ callId }) => callId === original.id)!;
    const sdkPending = f.checkpoint.pending.find(({ callId }) => callId === sdk.id);
    await f.arm([
      { ...originalPending, decision: recoveryDecision("approve") },
      { ...originalPending, id: "pi_old", callId: "old", decision: recoveryDecision("approve") },
      ...(fallback ? [{ ...sdkPending!, decision: recoveryDecision("reject", { reason: "SDK declined" }) }] : []),
      saved,
    ]);
    if (fallback) t.mock.method(RunState.prototype, "addInput", () => { throw new UserError("injected"); });
    const adapter = await f.open(recovery === "undecided" ? { beforeResumeRun: () => new Promise(() => {}) } : {});
    let resumed = adapter;
    if (recovery === "undecided") {
      assert.deepEqual((await waitPending(adapter, 1, 2)).pendingInputs?.map(({ id }) => id).sort(), ["pi_sdk", "tr_original"]);
      await adapter.prepareSleep();
      await adapter.wake();
      await adapter.input(1, { target: "tr_original", kind: "approve", payload: {}, idempotencyKey: "recovery-ok" });
      await adapter.input(1, { target: "pi_sdk", kind: "reject", payload: { reason: "SDK declined" }, idempotencyKey: "sdk-no" });
      const staged = await eventually(async () => {
        const state = JSON.parse((await f.store.readCheckpoint(1))!.runState);
        return state.pendingInput?.length ? state : undefined;
      });
      assert.deepEqual(staged.pendingInput.map(({ callId }: { callId: string }) => callId), ["orphan", "orphan"]);
      await adapter.close();
      resumed = await f.open();
    }
    const terminal = await waitTerminal(resumed, 1);
    assert.equal(terminal.status, recovery === "missing pair" ? "error" : "done");
    if (recovery === "missing pair") assert.match(frameworkSubmissionView(terminal, true).reason!, /No tool output found/);
    const outputs = Object.fromEntries(f.outputs().map(({ tool_call_id, content }) => [tool_call_id, content]));
    if (sdkOwed) assert.match(outputs.sdk!, /SDK declined/);
    if (fallback) assert.equal(outputs.orphan, undefined);
    else assert.equal(JSON.parse(outputs.orphan!).error.code, "interrupted");
    assert.equal(f.outputs().filter(({ tool_call_id }) => tool_call_id === "orphan").length, fallback ? 0 : 1);
    if (recovery === "reject" || fallback) {
      assert.match(outputs.original!, /declined/);
      await assert.rejects(readFile(join(f.store.cwd, "reran.txt")), { code: "ENOENT" });
    } else assert.equal(await readFile(join(f.store.cwd, "reran.txt"), "utf8"), "yes");
    await assert.rejects(readFile(join(f.store.cwd, "orphan.txt")), { code: "ENOENT" });
    assert.equal((await f.store.readCheckpoint(1))!.pending.filter(({ id }) => id === "tr_original").length, 1);
  });
}

test("an orphan yields to saved SDK approval, rejection and expiry without a recovery pending", async (t) => {
  const calls = ["approve", "reject", "error"].map((id) => ({
    id, name: "bash", arguments: { command: `printf yes > ${id}.txt` },
  }));
  const f = await recoveryFixture(t, calls);
  await f.seed({ id: "orphan", name: "bash", arguments: { command: "printf bad > orphan.txt" } });
  const decisions = {
    approve: recoveryDecision("approve"),
    reject: recoveryDecision("reject", { reason: "declined" }),
    error: recoveryDecision("error", { code: "expired", message: "timed out" }),
  };
  await f.arm(f.checkpoint.pending.map((pending) => ({
    ...pending, decision: decisions[pending.callId as keyof typeof decisions],
  })));
  assert.equal((await waitTerminal(await f.open(), 1)).status, "done");
  const outputs = Object.fromEntries(f.outputs().map(({ tool_call_id, content }) => [tool_call_id, content]));
  assert.deepEqual(Object.keys(outputs).sort(), ["approve", "error", "orphan", "reject"]);
  assert.match(outputs.reject!, /declined/);
  assert.match(outputs.error!, /expired: timed out/);
  assert.equal(JSON.parse(outputs.orphan!).error.code, "interrupted");
  assert.equal(await readFile(join(f.store.cwd, "approve.txt"), "utf8"), "yes");
  for (const name of ["reject", "error", "orphan"]) {
    await assert.rejects(readFile(join(f.store.cwd, `${name}.txt`)), { code: "ENOENT" });
  }
});

for (const scenario of ["before body", "H3", "two crashes", "two crashes without key"] as const) {
  test(`H3 requires a separate approval (${scenario})`, { timeout: 20000 }, async (t) => {
    const crashAgain = scenario.startsWith("two crashes");
    const withoutKey = scenario === "two crashes without key";
    const root = await mkdtemp(join(tmpdir(), "vela-h3-"));
    const workspaceRoot = join(root, "workspace");
    const stateRoot = join(root, "state");
    const mock = await createMockModelServer(({ index }) => index === 1
      ? { toolCalls: [{ id: "h3", name: "bash", arguments: { command: "printf bad > wrong.txt" } }] }
      : { text: "continued" });
    const store = new ConversationStore(workspaceRoot, stateRoot, "default");
    const options = adapterOptions(mock, workspaceRoot, stateRoot, {
      env: { ...TOOL_IDENTITY_ENV, VELA_AGENT_ID: "restarted-agent" },
    });
    const crash = async (mode: string) => {
      const { child, stderr } = spawnPendingChild(mode, mock, workspaceRoot, stateRoot);
      t.after(() => terminate(child));
      const [code] = await once(child, "exit");
      assert.equal(code, 12, stderr());
      if (mode !== "recovery-before-body") return JSON.parse(await readFile(join(stateRoot, `${mode}.key.json`), "utf8"));
    };
    const adapter = createOpenAIHarnessAdapter(options);
    const resumed = createOpenAIHarnessAdapter(options);
    t.after(async () => {
      await adapter.close();
      await resumed.close();
      await mock.close();
      await rm(root, { recursive: true, force: true });
    });
    const beforeBody = scenario === "before body";
    const key = await crash(beforeBody ? "recovery-before-body" : withoutKey ? "recovery-first-no-key" : "recovery-first");
    const [initial] = await store.readToolExecutions(1);
    assert.equal(initial?.status, "started");
    if (withoutKey) assert.equal(initial.idempotencyKey, null);
    if (!beforeBody) assert.deepEqual(key, withoutKey ? null : { callId: "h3", idempotencyKey: initial.idempotencyKey });
    await adapter.open();
    const pending = (await waitPending(adapter, 1)).pendingInputs!;
    assert.deepEqual(pending.map(({ id, arguments: args }) => [id, args]), [
      ["tr_h3", { command: "printf x >> count.txt" }],
    ]);
    const count = () => readFile(join(store.cwd, "count.txt"), "utf8");
    if (beforeBody) await assert.rejects(count(), { code: "ENOENT" });
    else assert.equal(await count(), "x");
    assert.equal(mock.calls.length, 1);
    assert.equal((await store.readCheckpoint(1))!.pending.find(({ id }) => id === "pi_h3")?.decision?.kind, "approve");
    await assert.rejects(adapter.input(1, {
      target: "tr_h3", kind: "approve", payload: { arguments: {} }, idempotencyKey: "invalid",
    }), { status: 400 });
    await adapter.prepareSleep();
    await adapter.wake();
    assert.deepEqual((await waitPending(adapter, 1)).pendingInputs, pending);
    if (crashAgain) {
      await adapter.close();
      assert.deepEqual(await crash("recovery-second"), key);
      const [interrupted] = await store.readToolExecutions(1);
      assert.equal(interrupted?.status, "started");
      assert.equal(interrupted.recoveryAttempts, 1);
      assert.equal((await store.readCheckpoint(1))!.pending.find(({ id }) => id === "tr_h3")?.decision?.kind, "approve");
      assert.equal(await count(), "xx");
      await resumed.open();
    } else {
      const input = { target: "tr_h3", kind: "approve", payload: {}, idempotencyKey: "recovery" } as const;
      assert.deepEqual(await adapter.input(1, input), await adapter.input(1, input));
    }
    const terminal = await waitTerminal(crashAgain ? resumed : adapter, 1);
    assert.equal(terminal.status, "done");
    assert.equal(terminal.pendingInputs?.length ?? 0, 0);
    assert.equal(await count(), beforeBody ? "x" : "xx");
    await assert.rejects(readFile(join(store.cwd, "wrong.txt")), { code: "ENOENT" });
    const messages = mock.calls.at(-1)?.body.messages as Array<{ tool_call_id?: string; content: string }>;
    const [result] = messages.filter(({ tool_call_id }) => tool_call_id === "h3");
    assert.ok(result);
    if (crashAgain) assert.equal(JSON.parse(result.content).error.code, "interrupted");
    assert.deepEqual((await store.readCheckpoint(1))!.pending.map(({ id }) => id), ["pi_h3", "tr_h3"]);
  });
}

test("the fifth interrupted execution exhausts the automatic budget in the original slot", { timeout: 20000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), "vela-five-attempts-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const mock = await createMockModelServer(({ index }) => index === 1
    ? { toolCalls: [{ id: "h3", name: "read", arguments: { path: "memo.txt" } }] }
    : { text: "continued" });
  const store = new ConversationStore(workspaceRoot, stateRoot, "default");
  const adapter = createOpenAIHarnessAdapter(adapterOptions(mock, workspaceRoot, stateRoot, { approvalTools: ["read"] }));
  t.after(async () => {
    await adapter.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });
  await mkdir(store.cwd, { recursive: true });
  await writeFile(join(store.cwd, "memo.txt"), "read result");
  for (let attempt = 0; attempt < 5; attempt++) {
    const { child, stderr } = spawnPendingChild(attempt === 0 ? "recovery-read-first" : "recovery-read", mock, workspaceRoot, stateRoot);
    t.after(() => terminate(child));
    assert.equal((await once(child, "exit"))[0], 12, stderr());
    const [saved] = await store.readToolExecutions(1);
    assert.equal(saved?.status, "started");
    assert.equal(saved.automaticReruns, attempt);
  }
  assert.equal(mock.calls.length, 1);
  await adapter.open();
  assert.equal((await waitTerminal(adapter, 1)).status, "done");
  const output = (mock.calls.at(-1)?.body.messages as Array<{ tool_call_id?: string; content: string }>)
    .find(({ tool_call_id }) => tool_call_id === "h3");
  assert.equal(JSON.parse(output!.content).error.code, "interrupted");
  assert.equal((await store.readToolExecutions(1))[0]?.automaticReruns, 4);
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
  assert.equal(defaultAdapter.capabilities().features.artifacts, true);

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
  assert.equal(disabledAdapter.capabilities().features.artifacts, true);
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

test("OpenAI Agents keeps revision instructions across wake with a replaced mount", async (t) => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_config", name: "bash", arguments: { command: "echo config" } }] }
      : { text: "resumed with config" },
  );
  const root = await mkdtemp(join(tmpdir(), "vela-oa-recovery-config-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const configDir = join(root, "mount");
  const instructions = "process system instructions";
  const bytes = JSON.stringify({ instructions: "revision instructions", prompt: "revision prompt" });
  const hex = createHash("sha256").update(bytes).digest("hex");
  const ref = { revisionId: "original", digest: `sha256:${hex}` };
  const revision = join(configDir, "revisions", `sha256-${hex}`);
  const options = adapterOptions(mock, workspaceRoot, stateRoot, {
    env: { VELA_CONFIG_DIR: configDir, VELA_OPENAI_CONFIG_REVISION: "verify" },
    instructions,
  });
  const first = createOpenAIHarnessAdapter(options);
  const store = new ConversationStore(workspaceRoot, stateRoot, "default");
  t.after(async () => {
    await first.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });

  await mkdir(revision, { recursive: true });
  await writeFile(join(revision, "config.json"), bytes);
  await first.open();
  const { submissionId } = await first.submit("verified", "submitted user prompt", "default", ref);
  const waiting = await waitPending(first, submissionId);
  const snapshot = Buffer.from(bytes).toString("base64");
  assert.equal((await store.findBySubmissionId(submissionId))?.configBytesBase64, snapshot);
  assert.equal((await store.findBySubmissionId(submissionId))?.configApplicationVersion, 1);
  assert.deepEqual(waiting.config, ref);
  assert.equal((await first.prepareSleep()).state, "sleeping");
  await writeFile(join(revision, "config.json"), '{"instructions":"replacement"}');

  assert.equal((await first.wake()).state, "ready");
  const recovered = await waitPending(first, submissionId);
  assert.deepEqual(recovered.config, ref);
  assert.deepEqual(recovered.pendingInputs, waiting.pendingInputs);
  await first.input(submissionId, {
    kind: "approve",
    idempotencyKey: "verified-approve",
    target: recovered.pendingInputs![0]!.id,
    payload: {},
  });
  const done = await waitTerminal(first, submissionId);
  assert.equal(done.status, "done", done.error ?? undefined);
  assert.deepEqual(done.config, ref);
  assert.equal((await store.findBySubmissionId(submissionId))?.configBytesBase64, snapshot);
  assert.equal(mock.calls.length, 2);
  for (const call of mock.calls) {
    const messages = call.body.messages as Array<{ role: string; content: unknown }>;
    assert.deepEqual(messages.filter(({ role }) => role === "system"), [
      { role: "system", content: `${instructions}\n\nrevision instructions\n\nrevision prompt` },
    ]);
    assert.deepEqual(messages.find(({ role }) => role === "user")?.content, [
      { type: "text", text: "submitted user prompt" },
    ]);
  }
});

test("OpenAI Agents restores old verify, echo-only and unpinned runs with deployment instructions", async (t) => {
  const mock = await createMockModelServer((call) =>
    call.index <= 3
      ? { toolCalls: [{ id: `legacy_${call.index}`, name: "bash", arguments: { command: "echo config" } }] }
      : { text: "resumed" },
  );
  const root = await mkdtemp(join(tmpdir(), "vela-oa-old-config-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const configDir = join(root, "missing");
  const bytes = '{"prompt":"unused legacy revision"}';
  const config = { revisionId: "old", digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}` };
  const instructions = "deployment instructions";
  const options = adapterOptions(mock, workspaceRoot, stateRoot, {
    instructions, env: { VELA_OPENAI_CONFIG_REVISION: "echo" },
  });
  const first = createOpenAIHarnessAdapter(options);
  const reopened = createOpenAIHarnessAdapter({
    ...options, env: { VELA_OPENAI_CONFIG_REVISION: "verify", VELA_CONFIG_DIR: configDir },
  });
  t.after(async () => {
    await first.close();
    await reopened.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });

  await first.open();
  const submissions = [];
  for (const aggregateId of ["verify", "echo", "plain"]) {
    const ref = aggregateId === "plain" ? undefined : config;
    const { submissionId } = await first.submit(aggregateId, aggregateId, aggregateId, ref);
    const waiting = await waitPending(first, submissionId);
    submissions.push({ submissionId, ref, target: waiting.pendingInputs![0]!.id });
  }
  await first.close();
  const store = new ConversationStore(workspaceRoot, stateRoot, "verify");
  const record = await store.findBySubmissionId(submissions[0]!.submissionId);
  assert.ok(record);
  // Pre-upgrade verify had the canonical bytes but used the same instructions as echo.
  await store.upsertSubmission({ ...record, configBytesBase64: Buffer.from(bytes).toString("base64") });

  await reopened.open();
  for (const { submissionId, ref, target } of submissions) {
    assert.deepEqual((await waitPending(reopened, submissionId)).config, ref);
    await reopened.input(submissionId, { kind: "approve", idempotencyKey: "ok", target, payload: {} });
    const done = await waitTerminal(reopened, submissionId);
    assert.equal(done.status, "done", done.error ?? undefined);
    assert.deepEqual(done.config, ref);
  }
  assert.equal(mock.calls.length, 6);
  for (const call of mock.calls) {
    const messages = call.body.messages as Array<{ role: string; content: unknown }>;
    assert.deepEqual(messages.filter(({ role }) => role === "system"), [{ role: "system", content: instructions }]);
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
    VELA_OPENAI_CONFIG_REVISION: "verify",
    VELA_RUN_BUDGET_PRICING: "1",
    VELA_CONFIG_DIR: join(stateRoot, "mount"),
    VELA_APPROVAL_TOOLS: "bash",
    VELA_TENANT_ID: REQUEST_IDENTITY.tenantId,
    VELA_AGENT_ID: REQUEST_IDENTITY.agentId.toLowerCase(),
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
    assert.equal(caps.features.submissionIdentity, true);
    for (const identity of [
      { tenantId: REQUEST_IDENTITY.tenantId },
      { agentId: REQUEST_IDENTITY.agentId },
      { ...REQUEST_IDENTITY, tenantId: 123 },
      { ...REQUEST_IDENTITY, agentId: null },
      { ...REQUEST_IDENTITY, tenantId: "" },
      { ...REQUEST_IDENTITY, tenantId: "\u3000\t" },
      { ...REQUEST_IDENTITY, tenantId: "租".repeat(43) },
      { ...REQUEST_IDENTITY, agentId: "not-a-uuid" },
    ]) {
      await api("/submissions", { requestId: "invalid", aggregateId: "invalid", prompt: "run", ...identity }, 400);
    }
    assert.equal(existsSync(join(stateRoot, "openai-agents", "submissions-index.json")), false);
    const conversations = JSON.parse(await readFile(join(stateRoot, "openai-agents", "conversations.json"), "utf8"));
    assert.equal("invalid" in conversations, false);

    const identityWarnings = () => stderr.split("\n").filter((line) => line.includes('"event":"submission_identity_mismatch"'));
    const request = { requestId: "http-pending-1", prompt: "run" };
    assert.deepEqual(await api("/submissions", {
      ...request, config: null, tenantId: 123, runBudget: null,
    }, 400), { error: "invalid config" });
    const hex = createHash("sha256").update("{}").digest("hex");
    const config = { revisionId: "http-verify", digest: `sha256:${hex}` };
    const revision = join(stateRoot, "mount", "revisions", `sha256-${hex}`);
    await mkdir(revision, { recursive: true });
    await writeFile(join(revision, "config.json"), "{}");
    assert.match((await api("/submissions", { ...request, config, tenantId: 123, runBudget: null }, 400)).error, /tenantId/);
    assert.deepEqual(await api("/submissions", { ...request, config, runBudget: null }, 400), {
      error: "budget pricing snapshot unavailable",
    });
    const pricingBytes = Buffer.from('{"providers":{},"schemaVersion":1}');
    const priceHex = createHash("sha256").update(pricingBytes).digest("hex");
    const pricing = { version: "v1", digest: `sha256:${priceHex}` };
    const pricingDir = join(stateRoot, "mount", "pricing", pricing.version, `sha256-${priceHex}`);
    await mkdir(pricingDir, { recursive: true });
    await writeFile(join(pricingDir, "table.json"), pricingBytes);
    const submission = { ...request, ...REQUEST_IDENTITY, config, runBudget: { pricing } };
    const submitted = await api("/submissions", submission, 202);
    const id = submitted.submissionId as number;
    assert.equal(id, 1);
    await rm(revision, { recursive: true });
    await rm(pricingDir, { recursive: true });
    assert.deepEqual(await api("/submissions", submission, 202), submitted);
    assert.deepEqual(await api("/submissions", {
      ...submission, requestId: "fresh-after-removal",
    }, 409), { error: "config mismatch" });
    assert.deepEqual(await api("/submissions", { ...request, config: null }, 202), submitted);
    assert.deepEqual(await api("/submissions", { ...request, tenantId: 123 }, 202), submitted);
    const otherIdentity = { tenantId: REQUEST_IDENTITY.tenantId, agentId: OTHER_AGENT_ID };
    assert.deepEqual(await api("/submissions", { ...request, ...otherIdentity }, 202), submitted);
    const pendingRecord = await eventually(async () => {
      const record = await api(`/submissions/${id}`);
      return record.status === "placed" && (record.pendingInputs?.length ?? 0) > 0
        ? record
        : undefined;
    });
    assert.equal(pendingRecord.status, "placed");
    assert.deepEqual(pendingRecord.config, config);
    assert.equal(Object.hasOwn(pendingRecord, "configBytesBase64"), false);
    assert.equal(Object.hasOwn(pendingRecord, "pricingSnapshot"), false);
    assert.equal(pendingRecord.pendingInputs[0].id, "pi_call_b");
    assert.equal("tenantId" in pendingRecord || "agentId" in pendingRecord, false);
    assert.equal(identityWarnings().length, 0, "Agent UUID comparison ignores case");
    assert.equal((await api("/capabilities")).features.suspend, true);
    for (const input of [
      { kind: "message", payload: { text: "override" } },
      { kind: "approve", target: "pi_call_b", payload: {} },
    ]) {
      const rejected = await api(`/submissions/${id}/input`, {
        idempotencyKey: `identity-${input.kind}`, ...input, ...otherIdentity,
      }, 400);
      assert.match(rejected.error, /tenantId/);
    }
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
    assert.equal("tenantId" in done || "agentId" in done, false);
    const stored = await new ConversationStore(workspaceRoot, stateRoot, "default").findBySubmissionId(id);
    assert.deepEqual({ tenantId: stored?.tenantId, agentId: stored?.agentId }, REQUEST_IDENTITY);
    assert.equal(stored?.configBytesBase64, Buffer.from("{}").toString("base64"));
    assert.deepEqual(stored?.pricingSnapshot, { ...pricing, bytesBase64: pricingBytes.toString("base64") });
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

    for (const requestId of ["mismatch-1", "mismatch-2"]) {
      await api("/submissions", { requestId, prompt: "run", ...otherIdentity }, 202);
    }
    await eventually(async () => identityWarnings()[0]);
    await terminate(child, "SIGTERM");
    assert.equal(identityWarnings().length, 1);
  } finally {
    await terminate(child, "SIGTERM").catch(async () => {
      if (child.exitCode === null) await terminate(child, "SIGKILL");
    });
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("artifacts: result passthrough, call_agent normalization and published-only GET refs", async () => {
  const marker = `oa-art-${Date.now()}`;
  const inputArtifacts = [{
    uri: `s3://bucket/${marker}/input.txt`,
    mediaType: "text/plain",
    extra: "dropped",
  }];
  const normalizedInputArtifacts = [{ uri: inputArtifacts[0]!.uri, mediaType: "text/plain" }];
  const resultArtifacts = [{
    uri: `s3://bucket/${marker}/report.pdf`,
    mediaType: "application/pdf",
    name: "report.pdf",
    size: 1234,
    digest: "sha256:abc",
  }];
  const outputMarker = `result-${marker}`;
  const freeTextArtifact = `s3://bucket/${marker}/free-text.pdf`;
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
    if (call.index === 2) {
      const text = JSON.stringify(call.body.messages ?? []);
      return {
        text: text.includes(outputMarker) && text.includes(resultArtifacts[0]!.uri)
          ? `artifacts-seen-${marker}`
          : `artifacts-missing-${marker}`,
      };
    }
    if (call.index === 3) {
      return {
        toolCalls: [{
          id: `call_bad_${marker}`,
          name: "call_agent",
          arguments: {
            agent: "analyst",
            prompt: "bad artifacts",
            artifacts: [{ uri: `s3://bucket/${"a".repeat(2200)}` }],
          },
        }],
      };
    }
    if (call.index === 4) {
      const text = JSON.stringify(call.body.messages ?? []);
      return {
        text: text.includes("invalid_artifacts")
          ? `bad-artifacts-seen-${marker}`
          : `bad-artifacts-missing-${marker}`,
      };
    }
    return { text: JSON.stringify({ answer: "free text", artifacts: [{ uri: freeTextArtifact }] }) };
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
      artifacts: normalizedInputArtifacts,
    });
    assert.deepEqual(pending.artifacts, []);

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
    assert.deepEqual(stillPending.artifacts, []);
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
    assert.deepEqual(done.artifacts, [], "only published artifacts appear on GET");
    const resumedMessages = JSON.stringify(mock.calls[1]?.body?.messages ?? []);
    assert.match(resumedMessages, new RegExp(outputMarker));
    assert.match(resumedMessages, new RegExp(resultArtifacts[0]!.uri));
    const tools = await adapter.toolCalls(submissionId, 50);
    const toolRecord = tools.tools.find((record) => record.callId === `call_art_${marker}`);
    assert.ok(toolRecord);
    assert.match(JSON.stringify(toolRecord.output), new RegExp(resultArtifacts[0]!.uri));

    // Invalid call_agent artifacts return a tool error without parking.
    const bad = await adapter.submit(`bad-artifacts-${marker}`, "invalid call_agent artifacts");
    const badDone = await waitTerminal(adapter, bad.submissionId);
    assert.equal(badDone.status, "done");
    assert.equal(badDone.answer, `bad-artifacts-seen-${marker}`);
    assert.equal("pendingInputs" in badDone, false);
    assert.deepEqual(badDone.artifacts, []);
    const badTools = await adapter.toolCalls(bad.submissionId, 50);
    const badRecord = badTools.tools.find((entry) => entry.callId === `call_bad_${marker}`);
    assert.ok(badRecord);
    assert.equal(badRecord.isError, true);
    assert.match(JSON.stringify(badRecord.output), /invalid_artifacts/);

    // Model free text JSON that looks like artifact refs is never parsed into artifacts.
    const free = await adapter.submit(`free-text-${marker}`, "emit free text");
    const freeDone = await waitTerminal(adapter, free.submissionId);
    assert.equal(freeDone.status, "done");
    assert.deepEqual(freeDone.artifacts, []);
    assert.ok((freeDone.answer ?? "").includes(freeTextArtifact));
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});
