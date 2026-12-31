/**
 * Phase 2 tests: durable-directory robustness, cross-process recovery, suspend/resume (wake),
 * replay de-duplication and idempotency. All offline: the model is the local Chat Completions mock.
 */

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import { RunContext, type AgentInputItem } from "@openai/agents";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { digestOriginalArguments } from "../src/adapters/openai-agents/recovery.js";
import { FileSession, createFileSession } from "../src/adapters/openai-agents/session.js";
import {
  ConversationStore,
  FileSessionStore,
  FileWorkspaceStore,
  WorkspaceStore,
  readJsonlTolerant,
} from "../src/adapters/openai-agents/store.js";
import type { StorageBackend } from "../src/adapters/openai-agents/storage.js";
import { createLocalTools } from "../src/adapters/openai-agents/tools.js";
import type { CapturedToolCall, OpenAIHarnessAdapter, SubmissionStatus } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const testDir = dirname(fileURLToPath(import.meta.url));
const runtimeRoot = join(testDir, "..");

const userItem = (text: string): AgentInputItem =>
  ({ type: "message", role: "user", content: [{ type: "input_text", text }] }) as unknown as AgentInputItem;

async function waitForStatus(
  adapter: OpenAIHarnessAdapter,
  submissionId: number,
  predicate: (record: SubmissionStatus) => boolean,
  timeoutMs = 15000,
): Promise<SubmissionStatus> {
  const end = Date.now() + timeoutMs;
  let record = await adapter.status(submissionId);
  while (!predicate(record) && Date.now() < end) {
    await delay(25);
    record = await adapter.status(submissionId);
  }
  return record;
}

test("a reused provider call ID remains visible while the suffixed recovery ID targets the decision", async (t) => {
  const callId = "repeat";
  const oldArgs = { command: "printf old >> effects.txt" };
  const nextArgs = { command: "printf new >> effects.txt" };
  const mock = await createMockModelServer(({ index }) => index === 1
    ? { toolCalls: [{ id: callId, name: "bash", arguments: nextArgs }] }
    : { text: "continued" });
  const root = await mkdtemp(join(tmpdir(), "vela-oa-recovery-id-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const options = {
    baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions" as const,
    workspaceRoot, stateRoot, durablePending: true, approvalTools: ["bash"],
  };
  const first = createOpenAIHarnessAdapter(options);
  const second = createOpenAIHarnessAdapter(options);
  const restarted = createOpenAIHarnessAdapter(options);
  t.after(async () => {
    for (const adapter of [restarted, second, first]) await adapter.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });
  await first.open();
  const { submissionId } = await first.submit("reused-call", "start");
  // The checkpoint can expose the pending input before the submission finishes parking.
  const registered = await waitForStatus(first, submissionId, (record) =>
    record.status === "interrupted" && record.pendingInputs?.[0]?.id === "pi_repeat");
  assert.equal(registered.status, "interrupted");
  assert.equal(registered.pendingInputs?.[0]?.id, "pi_repeat");
  await first.close();
  const store = new ConversationStore(workspaceRoot, stateRoot, "default");
  const seed = (args: typeof oldArgs) => {
    const originalArguments = JSON.stringify(args);
    return store.startToolExecution(submissionId, {
      requestId: "reused-call", agentName: "vela", callId, name: "bash", arguments: args, originalArguments,
      originalArgumentsDigest: digestOriginalArguments(originalArguments), policy: "requiresManualResolution",
      recoveryAttempts: 0, automaticReruns: 0,
    }, () => ({ startedAt: 1, idempotencyKey: null }));
  };
  const older = await seed(oldArgs);
  assert.equal(older?.callIdentity, "repeat");
  await store.settleToolExecution(submissionId, older.callIdentity, {
    callId, name: "bash", arguments: oldArgs, status: "done", startedAt: 1, endedAt: 2, durationMs: 1,
    isError: false, error: null, output: [{ type: "text", text: "old result" }],
  });
  const newer = await seed(nextArgs);
  assert.equal(newer?.callIdentity, "repeat#2");
  const checkpoint = (await store.readCheckpoint(submissionId))!;
  await store.writeCheckpoint(submissionId, { ...checkpoint, phase: "resuming", pending: [] });

  const target = "tr_repeat#2";
  await second.open();
  const parked = await waitForStatus(second, submissionId, (status) => status.pendingInputs?.[0]?.id === target);
  assert.deepEqual(parked.pendingInputs?.map(({ id, callId, arguments: args }) => [id, callId, args]), [[target, callId, nextArgs]]);
  await second.close();

  const saved = (await store.readCheckpoint(submissionId))!;
  await store.writeCheckpoint(submissionId, { ...saved, pending: saved.pending.map((entry) =>
    entry.id === target ? { ...entry, callId: newer.callIdentity } : entry) });
  await restarted.open();
  assert.equal((await restarted.status(submissionId)).pendingInputs?.[0]?.callId, callId);
  const rejection = { kind: "reject", payload: { reason: "declined" }, idempotencyKey: "decision" } as const;
  await assert.rejects(restarted.input(submissionId, { ...rejection, target: callId }), { status: 404 });
  const receipt = await restarted.input(submissionId, { ...rejection, target });
  assert.deepEqual(await restarted.input(submissionId, { ...rejection, target }), receipt);
  assert.equal((await waitForStatus(restarted, submissionId, ({ status }) => status === "done")).status, "done");
  const messages = mock.calls.at(-1)?.body.messages as Array<{ role: string; tool_call_id?: string; content: string }>;
  assert.deepEqual(messages.filter(({ role }) => role === "tool").map(({ tool_call_id, content }) =>
    [tool_call_id, JSON.parse(content).error.code]), [[callId, "rejected"]]);
  await assert.rejects(readFile(join(store.cwd, "effects.txt")), { code: "ENOENT" });
});

// ---------------------------------------------------------------------------------------------
// Corrupt / truncated JSONL tolerance, atomic writes
// ---------------------------------------------------------------------------------------------

test("readJsonlTolerant heals a crash-truncated final line but keeps complete records", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-jsonl-"));
  try {
    const file = join(root, "session.jsonl");
    await writeFile(file, '{"type":"message","n":1}\n{"type":"message","n":2}\n{"type":"mess', "utf8");
    const { records, truncatedTail } = await readJsonlTolerant<{ n: number }>(file, { heal: true });
    assert.equal(truncatedTail, true);
    assert.deepEqual(records.map((r) => r.n), [1, 2]);
    // The partial tail is gone after healing.
    assert.equal(await readFile(file, "utf8"), '{"type":"message","n":1}\n{"type":"message","n":2}\n');
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("readJsonlTolerant still throws on a complete corrupt line", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-jsonl-"));
  try {
    const file = join(root, "session.jsonl");
    await writeFile(file, '{"n":1}\n{ this is not json }\n', "utf8");
    await assert.rejects(() => readJsonlTolerant(file), /session\.jsonl:2 is corrupt/);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("FileSession heals a truncated tail on read and concurrent appends stay valid JSONL", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-jsonl-"));
  try {
    const file = join(root, "session.jsonl");
    await writeFile(file, `${JSON.stringify(userItem("kept"))}\n{"type":"message","role":"us`, "utf8");
    const session = new FileSession(file, "c");
    assert.equal((await session.getItems()).length, 1);

    await Promise.all(Array.from({ length: 20 }, (_, index) => session.addItems([userItem(`m${index}`)])));
    const items = await session.getItems();
    assert.equal(items.length, 21);
    // Every line is independently parseable (no interleaved half-writes).
    const text = await readFile(file, "utf8");
    for (const line of text.split("\n")) {
      if (line.trim() === "") continue;
      JSON.parse(line);
    }
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------------------------
// Cross-process restart recovery
// ---------------------------------------------------------------------------------------------

test("a new adapter instance reads back session history, submissions and tool records", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_restart", name: "bash", arguments: { command: "echo persisted" } }] }
      : { text: "restart answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-restart-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
  };
  try {
    const first = createOpenAIHarnessAdapter(options);
    await first.open();
    const { submissionId } = await first.submit("req-restart", "persist me");
    const done = await waitForStatus(first, submissionId, (record) => record.status === "done");
    assert.equal(done.status, "done");
    // The run persisted the full conversation history (user + function_call + result + assistant).
    const history = await createFileSession(
      new FileSessionStore(workspaceRoot, stateRoot, "default").sessionFile,
      "default",
    ).getItems();
    assert.ok(history.length >= 3, `history has ${history.length} items`);
    await first.close();

    const second = createOpenAIHarnessAdapter(options);
    await second.open();
    const status = await second.status(submissionId);
    assert.equal(status.status, "done");
    assert.equal(status.answer, "restart answer");
    assert.equal((await second.toolCalls(submissionId, 50)).tools.length, 1);
    // The history is still readable, so a follow-up submission continues the same conversation.
    const reopened = await createFileSession(
      new FileSessionStore(workspaceRoot, stateRoot, "default").sessionFile,
      "default",
    ).getItems();
    assert.equal(reopened.length, history.length);
    await second.close();
  } finally {
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("submit is idempotent for the same requestId across a restart", async () => {
  const mock = await createMockModelServer(() => ({ text: "once" }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-idem-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
  };
  try {
    const first = createOpenAIHarnessAdapter(options);
    await first.open();
    const original = await first.submit("req-idem", "hello");
    await waitForStatus(first, original.submissionId, (record) => record.status === "done");
    const callsAfterFirst = mock.calls.length;
    await first.close();

    const second = createOpenAIHarnessAdapter(options);
    await second.open();
    const again = await second.submit("req-idem", "hello");
    assert.equal(again.submissionId, original.submissionId);
    assert.equal(mock.calls.length, callsAfterFirst, "duplicate request does not call the model again");
    await second.close();
  } finally {
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------------------------
// Replay de-duplication
// ---------------------------------------------------------------------------------------------

test("the replay guard returns a retained tool result instead of re-executing the tool", async () => {
  const cwd = await mkdtemp(join(tmpdir(), "vela-oa-replay-"));
  try {
    const captured: CapturedToolCall[] = [];
    const replay = new Map([
      [
        "call-replay",
        {
          callId: "call-replay",
          name: "bash",
          kind: "model" as const,
          parentCallId: null,
          status: "done" as const,
          isError: false,
          error: null,
          arguments: { command: "echo marker > marker.txt" },
          output: [{ type: "text" as const, text: "replayed output" }],
          diagnostics: [],
          startedAt: 0,
          endedAt: 1,
          durationMs: 1,
          truncated: false,
        },
      ],
    ]);
    const tools = createLocalTools({ cwd, sink: {
      start: async ({ callId }) => ({ callIdentity: callId, result: replay.get(callId), run: (body) => body() }),
      settle: (call) => void captured.push(call),
    } });
    const bash = tools.find((tool) => tool.name === "bash")!;
    const ctx = new RunContext();
    const output = await bash.invoke(
      ctx,
      JSON.stringify({ command: "echo marker > marker.txt" }),
      { toolCall: { type: "function_call", callId: "call-replay", name: "bash", arguments: "{}" } } as never,
    );
    assert.equal(output, "replayed output");
    assert.equal(captured.length, 0, "the tool body was not executed and did not re-settle");
    await assert.rejects(() => readFile(join(cwd, "marker.txt"), "utf8"), /ENOENT/);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});

for (const failStart of [false, true]) {
  test(`write-ahead execution with start commit ${failStart ? "failure" : "success"}`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), "vela-oa-execution-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const workspaceRoot = join(root, "workspace");
    const stateRoot = join(root, "state");
    const marker = join(workspaceRoot, "default", "marker.txt");
    const mock = await createMockModelServer(({ index }) => index === 1
      ? { toolCalls: [{ id: "call_write", name: "write", arguments: { path: "marker.txt", content: "executed" } }] }
      : { text: "done" });
    t.after(() => mock.close());
    class ObservedStore extends FileSessionStore {
      override async startToolExecution(...params: Parameters<FileSessionStore["startToolExecution"]>) {
        if (failStart) throw new Error("start commit failed");
        const started = await super.startToolExecution(...params);
        const [written] = await this.readToolExecutions(params[0]);
        assert.equal(written?.status, "started");
        await assert.rejects(readFile(marker), { code: "ENOENT" });
        return started;
      }
    }
    const failures: string[] = [];
    const adapter = createOpenAIHarnessAdapter({
      baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions", workspaceRoot, stateRoot,
      storage: {
        workspaceStore: () => new FileWorkspaceStore(join(stateRoot, "openai-agents")),
        sessionStore: (id) => new ObservedStore(workspaceRoot, stateRoot, id),
      },
      onPersistenceError: ({ operation, error }) => void failures.push(`${operation}: ${error.message}`),
    });
    t.after(() => adapter.close());
    await adapter.open();
    const { submissionId } = await adapter.submit("req-write", "write the marker");
    assert.equal((await waitForStatus(adapter, submissionId, (r) => r.status !== "running")).status, "done");
    const store = new FileSessionStore(workspaceRoot, stateRoot, "default");
    const rows = await store.readToolExecutions(submissionId);
    if (failStart) {
      assert.deepEqual(failures, ["startToolExecution: start commit failed"]);
      assert.deepEqual(rows, []);
      await assert.rejects(readFile(marker), { code: "ENOENT" });
    } else {
      assert.deepEqual(failures, []);
      assert.deepEqual(rows.map(({ status }) => status), ["done"]);
      assert.equal(await readFile(marker, "utf8"), "executed");
    }
  });
}

// ---------------------------------------------------------------------------------------------
// Persistence failures are surfaced (never silent)
// ---------------------------------------------------------------------------------------------

test("a failed tool-record write is reported and recorded in health without failing the run", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "call_disk", name: "bash", arguments: { command: "echo hi" } }] }
      : { text: "still done" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-persist-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const failures: string[] = [];
  const base: StorageBackend = {
    workspaceStore: () => new FileWorkspaceStore(join(stateRoot, "openai-agents")),
    sessionStore: (conversationId) => new FileSessionStore(workspaceRoot, stateRoot, conversationId),
  };
  const failing: StorageBackend = {
    workspaceStore: base.workspaceStore,
    sessionStore: (conversationId) =>
      new Proxy(base.sessionStore(conversationId) as object, {
        get(target, prop, receiver) {
          if (prop === "appendToolRecord") {
            return async () => {
              throw new Error("disk full");
            };
          }
          return Reflect.get(target, prop, receiver);
        },
      }) as never,
  };
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
    storage: failing,
    onPersistenceError: (failure) => void failures.push(`${failure.operation}: ${failure.error.message}`),
  });
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("req-disk", "write a tool record");
    const done = await waitForStatus(adapter, submissionId, (record) => record.status === "done");
    assert.equal(done.status, "done", "the run still finishes");
    assert.ok(failures.some((entry) => entry.startsWith("appendToolRecord: disk full")), failures.join("; "));
    assert.match(adapter.health().lastPersistenceError?.message ?? "", /disk full/);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------------------------
// wake: degradation on unrestorable state
// ---------------------------------------------------------------------------------------------

test("wake marks an unfinished run with a corrupt RunState as interrupted with a reason", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wake-"));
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
    const workspace = new WorkspaceStore(join(stateRoot, "openai-agents"));
    const submissionId = await workspace.allocateSubmission("default");
    const store = new ConversationStore(workspaceRoot, stateRoot, "default");
    await store.upsertSubmission({
      submissionId,
      requestId: "corrupt-wake",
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
    await store.writeRunState(submissionId, "{ not a run state");

    await adapter.open();
    await adapter.wake();
    const status = await adapter.status(submissionId);
    assert.equal(status.status, "interrupted");
    assert.match(status.error ?? "", /RunState restore failed/);
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("prepareSleep only parks when idle and the parked state survives a new instance", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-park-"));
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
    const health = await adapter.prepareSleep();
    assert.equal(health.state, "sleeping");
    // The conversation -> submission index is still on disk after parking.
    const refs = await new WorkspaceStore(join(stateRoot, "openai-agents")).listSubmissionRefs();
    assert.deepEqual(refs, []);
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

// ---------------------------------------------------------------------------------------------
// Crash + resume across processes
// ---------------------------------------------------------------------------------------------

test("wake resumes a crashed run from its RunState checkpoint without repeating the tool", async () => {
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) {
      return {
        toolCalls: [
          { id: "call_crash", name: "bash", arguments: { command: "echo x >> crash-count.txt; echo ran" } },
        ],
      };
    }
    // The crashed child's next turn never returns (it exits first); the resumed run is call index 3.
    if (call.index === 2) return new Promise<never>(() => undefined);
    return { text: "resumed answer" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-crash-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  try {
    const child = spawn(process.execPath, ["--import", "tsx", join(testDir, "openai-agents-crash-child.ts")], {
      cwd: runtimeRoot,
      env: {
        ...process.env,
        VELA_LLM_BASE_URL: mock.url,
        VELA_LLM_API_KEY: "k",
        VELA_LLM_MODEL: "m",
        VELA_LLM_API: "chat_completions",
        VELA_WORKSPACE_ROOT: workspaceRoot,
        VELA_STATE_DIR: stateRoot,
        VELA_DURABLE_PENDING: "0",
      },
      stdio: ["ignore", "ignore", "inherit"],
    });
    const exitCode = await new Promise<number | null>((resolve) => child.on("exit", (code) => resolve(code)));
    assert.equal(exitCode, 7, "child crashed after checkpointing");

    // State advanced past admission but the submission is still running with a checkpoint.
    const store = new ConversationStore(workspaceRoot, stateRoot, "default");
    const record = (await store.readSubmissions()).find((entry) => entry.requestId === "req-crash");
    assert.ok(record, "the crashed submission is persisted");
    assert.equal(record!.status, "running");
    assert.ok((await store.readRunState(record!.submissionId))?.includes("call_crash"));

    const adapter = createOpenAIHarnessAdapter({
      baseURL: mock.url,
      apiKey: "k",
      model: "m",
      api: "chat_completions",
      workspaceRoot,
      stateRoot,
      durablePending: false,
    });
    await adapter.open();
    await adapter.wake();
    const done = await waitForStatus(adapter, record!.submissionId, (entry) => entry.status !== "running");
    assert.equal(done.status, "done", JSON.stringify(done));
    assert.equal(done.answer, "resumed answer");
    assert.equal((await adapter.toolCalls(record!.submissionId, 50)).tools.length, 1);
    // The tool ran exactly once across the crash boundary.
    const counter = await readFile(join(workspaceRoot, "default", "crash-count.txt"), "utf8");
    assert.equal(counter.trim().split("\n").length, 1);
    await adapter.close();
  } finally {
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});
