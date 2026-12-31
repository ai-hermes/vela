import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  createOpenAIHarnessAdapter,
  computeConfigDigest,
} from "../src/adapters/openai-agents/adapter.js";
import { resolveConfig } from "../src/adapters/openai-agents/config.js";
import {
  AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS,
  RESEARCH_INSTRUCTIONS,
  agentTopologyFor,
  summarizeInstructions,
} from "../src/adapters/openai-agents/handoff.js";
import { stableStringify } from "../src/adapters/openai-agents/pending.js";
import { FileSessionStore } from "../src/adapters/openai-agents/store.js";
import { LOCAL_TOOL_NAMES } from "../src/adapters/openai-agents/tools.js";
import { CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME } from "../src/protocol.js";
import { boundToolCallRecord } from "../src/tool-audit.js";
import type { OpenAIHarnessAdapter, ProgressSnapshot } from "../src/adapters/openai-agents/types.js";
import type { ToolCallRecord } from "../src/protocol.js";
import { createMockModelServer, type MockModelCall } from "./openai-agents-mock.js";

function toolNames(call: MockModelCall): string[] {
  const tools = (call.body.tools ?? []) as Array<{ function?: { name?: string }; name?: string }>;
  return tools.map((entry) => entry.function?.name ?? entry.name).filter((name): name is string => typeof name === "string");
}

async function collectUntilEnd(adapter: OpenAIHarnessAdapter, submissionId: number, timeoutMs = 10000): Promise<ProgressSnapshot[]> {
  const feed = await adapter.progress(submissionId);
  const frames: ProgressSnapshot[] = [];
  let done = false;
  feed.start({ onSnapshot: (snapshot) => void frames.push(snapshot), onEnd: () => (done = true) });
  const end = Date.now() + timeoutMs;
  while (!done && Date.now() < end) await delay(20);
  await feed.stop();
  assert.ok(done, "progress stream ended");
  return frames;
}

test("handoff call/output items map to kind:handoff records with agent identity and parent chain", async () => {
  let step = 0;
  let firstHandoff = "";
  let secondHandoff = "";
  const mock = await createMockModelServer((call) => {
    step += 1;
    const names = toolNames(call);
    if (step === 1) {
      firstHandoff = names.find((name) => name.startsWith("transfer_to_")) ?? "";
      assert.ok(firstHandoff, `expected a handoff tool, got ${names.join(",")}`);
      return { toolCalls: [{ id: "call_h1", name: firstHandoff, arguments: {} }], delayMs: 40 };
    }
    if (step === 2) {
      secondHandoff = names.find((name) => name.startsWith("transfer_to_") && name !== firstHandoff) ?? "";
      assert.ok(secondHandoff, `expected a second handoff tool, got ${names.join(",")}`);
      return { toolCalls: [{ id: "call_h2", name: secondHandoff, arguments: {} }], delayMs: 40 };
    }
    if (step === 3) {
      return {
        toolCalls: [{ id: "call_review_bash", name: "bash", arguments: { command: "echo reviewer-ok" } }],
        delayMs: 40,
      };
    }
    return { text: "handoff complete" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-handoff-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-handoff-state-"));
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
    handoffDemo: true,
  };
  const adapter = createOpenAIHarnessAdapter(options);
  try {
    assert.equal(adapter.capabilities().features.handoff, "live+history");
    assert.equal(adapter.capabilities().features.agentIdentity, "live+history");
    await adapter.open();
    const { submissionId } = await adapter.submit("req-handoff", "research then review");
    const frames = await collectUntilEnd(adapter, submissionId);
    const status = await adapter.status(submissionId);
    assert.equal(status.status, "done");
    assert.equal(status.answer, "handoff complete");

    const records = (await adapter.toolCalls(submissionId, 50)).tools;
    assert.equal(records.length, 3);
    const [first, second, bash] = records as [ToolCallRecord, ToolCallRecord, ToolCallRecord];

    assert.equal(first.callId, "call_h1");
    assert.equal(first.name, "transfer_to_research");
    assert.equal(first.kind, "handoff");
    assert.equal(first.parentCallId, null);
    assert.equal(first.status, "done");
    assert.equal(first.agent?.id, "research");
    assert.equal(first.agent?.name, "research");
    assert.equal(first.agent?.handoffFrom, "vela");
    assert.ok((first.agent?.instructionsSummary ?? "").length > 0);
    assert.ok([...(first.agent?.instructionsSummary ?? "")].length <= AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS);
    assert.notEqual(first.agent?.instructionsSummary, RESEARCH_INSTRUCTIONS);

    assert.equal(second.callId, "call_h2");
    assert.equal(second.name, "transfer_to_reviewer");
    assert.equal(second.kind, "handoff");
    assert.equal(second.parentCallId, "call_h1");
    assert.equal(second.agent?.id, "reviewer");
    assert.equal(second.agent?.handoffFrom, "research");

    assert.equal(bash.callId, "call_review_bash");
    assert.equal(bash.kind, "model");
    assert.equal(bash.parentCallId, null, "decision M: non-nested model tools keep parentCallId null");
    assert.equal(bash.agent?.id, "reviewer");
    assert.equal(bash.agent?.handoffFrom, "research");
    assert.equal(bash.arguments.command, "echo reviewer-ok");

    // Live progress exposes handoff kind + agent identity, and the subsequent tool carries agent.
    const progressTools = frames.flatMap((frame) => frame.tools);
    const liveHandoff = progressTools.find((tool) => tool.callId === "call_h1" && tool.kind === "handoff");
    assert.ok(liveHandoff, "handoff tool must appear in progress");
    assert.equal(liveHandoff.agent?.id, "research");
    const liveReviewerTool = progressTools.find(
      (tool) => tool.callId === "call_review_bash" && tool.agent?.id === "reviewer",
    );
    assert.ok(liveReviewerTool, "handoff target tool must carry its agent in progress");
    assert.equal(liveReviewerTool.kind, "model");
    assert.equal(liveReviewerTool.parentCallId, null);

    // Pagination passes handoff records and agent fields through unchanged.
    const page1 = await adapter.toolCalls(submissionId, 1);
    assert.equal(page1.tools[0]?.callId, "call_h1");
    assert.ok(page1.nextCursor);
    const page2 = await adapter.toolCalls(submissionId, 1, page1.nextCursor!);
    assert.equal(page2.tools[0]?.callId, "call_h2");
    assert.equal(page2.tools[0]?.agent?.id, "reviewer");
    assert.ok(page2.nextCursor);
    const page3 = await adapter.toolCalls(submissionId, 1, page2.nextCursor!);
    assert.equal(page3.tools[0]?.callId, "call_review_bash");
    assert.equal(page3.nextCursor, null);

    // Persisted records survive a new adapter instance (restart).
    await adapter.close();
    const reopened = createOpenAIHarnessAdapter(options);
    await reopened.open();
    const persisted = (await reopened.toolCalls(submissionId, 50)).tools;
    assert.deepEqual(persisted, records);
    await reopened.close();
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("handoff agents can reuse provider call IDs even when a literal ID collides", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-reused-call-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const mock = await createMockModelServer(({ index }) => {
    if (index === 2) return { toolCalls: [{ id: "handoff", name: "transfer_to_research", arguments: {} }] };
    if (index === 1 || index === 3 || index === 4) {
      const name = { 1: "a", 3: "b", 4: "c" }[index];
      return { toolCalls: [{ id: index === 4 ? "x#2" : "x", name: "write", arguments: { path: `${name}.txt`, content: name } }] };
    }
    return { text: "done" };
  });
  t.after(() => mock.close());
  const options = {
    baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions" as const,
    workspaceRoot, stateRoot, handoffDemo: true,
    env: { VELA_TENANT_ID: "tenant", VELA_AGENT_ID: "agent" },
  };
  const adapter = createOpenAIHarnessAdapter(options);
  t.after(() => adapter.close());
  await adapter.open();
  const { submissionId } = await adapter.submit("req-reuse", "write three files");
  await collectUntilEnd(adapter, submissionId);
  assert.equal((await adapter.status(submissionId)).status, "done");
  assert.match(JSON.stringify(mock.calls[3]?.body.messages), /Successfully wrote to b\.txt/);
  const store = new FileSessionStore(workspaceRoot, stateRoot, "default");
  for (const name of ["a", "b", "c"]) assert.equal(await readFile(join(store.cwd, `${name}.txt`), "utf8"), name);
  const writes = (await adapter.toolCalls(submissionId, 50)).tools.filter(({ name }) => name === "write");
  assert.deepEqual(writes.map(({ agent, callId }) => [agent?.name, callId]), [["vela", "x"], ["research", "x"], ["research", "x#2"]]);
  const executions = await store.readToolExecutions(submissionId);
  assert.deepEqual(executions.map(({ callIdentity }) => callIdentity), ["x", "x#2", "x#2#2"]);
  for (const execution of executions) {
    assert.equal(execution.idempotencyKey, createHash("sha256").update(JSON.stringify(
      ["tenant", "agent", "default", "req-reuse", execution.callIdentity],
    )).digest("hex"));
  }
  await adapter.close();
  const reopened = createOpenAIHarnessAdapter(options);
  t.after(() => reopened.close());
  await reopened.open();
  const reopenedStore = new FileSessionStore(workspaceRoot, stateRoot, "default");
  const prior = await reopenedStore.startToolExecution(submissionId, executions[2]!,
    () => assert.fail("the stored identity and key are reused"));
  assert.deepEqual(prior, executions[2]);
  assert.deepEqual(await reopenedStore.readToolExecutions(submissionId), executions);
});

test("summarizeInstructions bounds long text and handoff summaries never expose full instructions", () => {
  const long = "a".repeat(AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS + 100);
  const summary = summarizeInstructions(long);
  assert.equal([...summary].length, AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS);
  assert.notEqual(summary, long);
  const topology = agentTopologyFor("primary", true);
  const root = topology.agents.find((agent) => agent.name === "vela")!;
  assert.ok([...root.summary].length <= AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS);
  assert.notEqual(root.summary, root.instructions);
  const research = topology.agents.find((agent) => agent.name === "research")!;
  assert.ok([...research.summary].length <= AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS);
  assert.notEqual(research.summary, research.instructions);

  const record: ToolCallRecord = {
    callId: "call_h",
    name: "transfer_to_research",
    kind: "handoff",
    parentCallId: null,
    status: "done",
    isError: false,
    error: null,
    arguments: {},
    output: [],
    diagnostics: [],
    startedAt: 1,
    endedAt: 2,
    durationMs: 1,
    truncated: false,
    agent: {
      id: "research",
      name: "research",
      handoffFrom: "vela",
      instructionsSummary: "s".repeat(AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS + 50),
    },
  };
  const bounded = boundToolCallRecord(record);
  assert.equal(bounded.truncated, true);
  assert.equal([...(bounded.agent?.instructionsSummary ?? "")].length, AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS);
});

test("config digest covers the handoff agent topology", () => {
  const config = resolveConfig(
    { baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m", env: {} },
    {},
  );
  const digest = computeConfigDigest(config);
  assert.match(digest, /^sha256:[0-9a-f]{64}$/);
  assert.notEqual(digest, computeConfigDigest({ ...config, instructions: "different" }));
  const demo = resolveConfig(
    { baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m", handoffDemo: true, env: {} },
    {},
  );
  assert.notEqual(digest, computeConfigDigest(demo));
});

test("default config digest stays compatible with pre-handoff checkpoints", () => {
  const expectedDigest = (config: ReturnType<typeof resolveConfig>) => {
    const toolNames = [
      ...LOCAL_TOOL_NAMES,
      ...(config.durablePending ? [CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME] : []),
    ];
    const payload = {
      agentName: "vela",
      toolNames,
      model: config.model,
      api: config.api,
      baseURL: config.baseURL,
      instructions: config.instructions,
      approvalTools: [...config.approvalTools].sort(),
    };
    return `sha256:${createHash("sha256").update(stableStringify(payload)).digest("hex")}`;
  };
  for (const durablePending of [false, true]) {
    const config = resolveConfig(
      { baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m", durablePending, env: {} },
      {},
    );
    assert.equal(config.handoffDemo, false);
    assert.equal(
      computeConfigDigest(config),
      expectedDigest(config),
      `default digest must not include handoff topology fields (durablePending=${durablePending})`,
    );
  }
});

test("default single-agent mode injects no handoff agents and omits handoff/agentIdentity capabilities", async () => {
  const mock = await createMockModelServer(() => ({ text: "single-agent ok" }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-single-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-single-state-"));
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
    instructions: "TENANT CUSTOM INSTRUCTIONS",
  };
  const adapter = createOpenAIHarnessAdapter(options);
  try {
    const caps = adapter.capabilities().features;
    assert.equal(caps.handoff, undefined);
    assert.equal(caps.agentIdentity, undefined);
    await adapter.open();
    const { submissionId } = await adapter.submit("req-single", "hello");
    const deadline = Date.now() + 10000;
    let status = await adapter.status(submissionId);
    while (status.status !== "done" && Date.now() < deadline) {
      await delay(20);
      status = await adapter.status(submissionId);
    }
    assert.equal(status.status, "done");
    assert.equal(mock.calls.length, 1);
    const messages = (mock.calls[0]?.body?.messages ?? []) as Array<{ role?: string; content?: unknown }>;
    assert.equal(messages[0]?.role, "system");
    assert.match(String(messages[0]?.content ?? ""), /TENANT CUSTOM INSTRUCTIONS/);
    const offered = toolNames(mock.calls[0]!);
    assert.ok(!offered.some((name) => name.startsWith("transfer_to_")), `unexpected handoff tools: ${offered.join(",")}`);
    const tools = (await adapter.toolCalls(submissionId, 50)).tools;
    assert.equal(tools.length, 0);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("handoff survives durable pending checkpoint, sleep/wake and /input resume", async () => {
  let step = 0;
  let handoffName = "";
  const mock = await createMockModelServer((call) => {
    step += 1;
    if (step === 1) {
      handoffName = toolNames(call).find((name) => name.startsWith("transfer_to_")) ?? "";
      assert.ok(handoffName, "expected a handoff tool");
      return { toolCalls: [{ id: "call_pending_h1", name: handoffName, arguments: {} }] };
    }
    if (step === 2) {
      return {
        toolCalls: [
          { id: "call_pending_sub", name: "call_agent", arguments: { agent: "analyst", prompt: "work" } },
        ],
      };
    }
    return { text: "resumed after handoff" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-handoff-pending-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-handoff-pending-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
    durablePending: true,
    handoffDemo: true,
  });
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("req-handoff-pending", "handoff then wait");
    let record = await adapter.status(submissionId);
    const deadline = Date.now() + 10000;
    while ((record.pendingInputs?.length ?? 0) === 0 && Date.now() < deadline) {
      await delay(20);
      record = await adapter.status(submissionId);
    }
    assert.equal(record.pendingInputs?.length, 1);
    const pending = record.pendingInputs![0]!;
    assert.equal(pending.kind, "subagent_call");
    assert.equal(pending.callId, "call_pending_sub");

    const beforeSleep = await adapter.status(submissionId);
    assert.equal(beforeSleep.state, "interrupted");
    let slept = false;
    const sleepDeadline = Date.now() + 3000;
    while (!slept && Date.now() < sleepDeadline) {
      try {
        await adapter.prepareSleep();
        slept = true;
      } catch (error) {
        if ((error as { status?: number }).status !== 409) throw error;
        await delay(20);
      }
    }
    assert.ok(slept, "adapter must become sleepable once the pending checkpoint is waiting");
    await adapter.wake();

    const accepted = await adapter.input(submissionId, {
      idempotencyKey: "handoff-pending-key",
      kind: "result",
      target: pending.id,
      payload: { output: { answer: "done" } },
    });
    assert.match(accepted.inputId, /^in_/);
    const end = Date.now() + 10000;
    while (record.status !== "done" && Date.now() < end) {
      await delay(20);
      record = await adapter.status(submissionId);
    }
    assert.equal(record.status, "done");
    assert.equal(record.answer, "resumed after handoff");

    const tools = (await adapter.toolCalls(submissionId, 50)).tools;
    const handoff = tools.find((tool) => tool.callId === "call_pending_h1");
    assert.ok(handoff);
    assert.equal(handoff.kind, "handoff");
    assert.equal(handoff.agent?.id, "research");
    const subagent = tools.find((tool) => tool.callId === "call_pending_sub");
    assert.ok(subagent);
    assert.equal(subagent.kind, "model");
    assert.equal(subagent.parentCallId, null, "decision M: non-nested model tools keep parentCallId null");
    assert.equal(subagent.agent?.id, "research");
    assert.equal(subagent.agent?.handoffFrom, "vela");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});
