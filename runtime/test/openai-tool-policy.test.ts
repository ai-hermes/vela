import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAISpikeHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import type { OpenAIAdapterOptions, OpenAIHarnessAdapter, ProgressSnapshot, SubmissionStatus } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer, type MockModelCall, type MockResponder } from "./openai-agents-mock.js";

async function fixture(t: TestContext, respond: MockResponder) {
  const mock = await createMockModelServer(respond);
  const root = await mkdtemp(join(tmpdir(), "vela-openai-policy-"));
  const configDir = join(root, "config");
  const adapters: OpenAIHarnessAdapter[] = [];
  t.after(async () => {
    await Promise.all(adapters.map((adapter) => adapter.close()));
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });
  return {
    mock, configDir,
    async open(overrides: OpenAIAdapterOptions = {}) {
      const adapter = createOpenAISpikeHarnessAdapter({
        baseURL: mock.url, apiKey: "test", model: "mock", api: "chat_completions",
        workspaceRoot: join(root, "work"), stateRoot: join(root, "state"), ...overrides,
        env: { VELA_CONFIG_DIR: configDir, VELA_OPENAI_CONFIG_REVISION: "verify", ...overrides.env },
      });
      adapters.push(adapter);
      await adapter.open();
      return adapter;
    },
    async revision(config: object) {
      const bytes = JSON.stringify(config);
      const hash = createHash("sha256").update(bytes).digest("hex");
      const dir = join(configDir, "revisions", `sha256-${hash}`);
      await mkdir(dir, { recursive: true });
      await writeFile(join(dir, "config.json"), bytes);
      return { revisionId: hash.slice(0, 12), digest: `sha256:${hash}` };
    },
  };
}

function names(call: MockModelCall) {
  return ((call.body.tools ?? []) as { function: { name: string } }[]).map((entry) => entry.function.name);
}

function result(call: MockModelCall, id: string) {
  const messages = call.body.messages as { role: string; tool_call_id?: string; content: string }[];
  return messages.find((message) => message.role === "tool" && message.tool_call_id === id)?.content;
}

async function until(adapter: OpenAIHarnessAdapter, id: number, predicate: (status: SubmissionStatus) => boolean) {
  for (let index = 0; index < 250; index++) {
    const status = await adapter.status(id);
    if (predicate(status) || ["done", "error", "unanswered"].includes(status.status)) return status;
    await delay(20);
  }
  assert.fail("submission did not reach expected status");
}

const terminal = (status: SubmissionStatus) => status.status === "done";
const parameters = { type: "object", properties: {}, required: [], additionalProperties: true } as {
  type: "object"; properties: Record<string, never>; required: string[]; additionalProperties: true;
};

test("verify filters each handoff agent's registrations and audits forced calls with their original ID", async (t) => {
  let executed = 0;
  const { open, revision, mock } = await fixture(t, ({ index }) => {
    if (index === 1) return { toolCalls: [{ id: "transfer", name: "transfer_to_research", arguments: {} }], delayMs: 70 };
    if (index === 2) return { toolCalls: [
      { id: "deny", name: "memory_delete", arguments: { path: "private-denied-argument" } },
      { id: "denied_alias", name: "memory_clear", arguments: {} },
      { id: "allowed", name: "memory_list", arguments: {} },
      { id: "unknown", name: "unregistered", arguments: {} },
      { id: "blocked_transfer", name: "transfer_to_reviewer", arguments: {} },
    ] };
    return { text: "continued" };
  });
  const register = (server: string, segment: string) => ({
    name: `memory_${segment}`, mcp: { server, segment }, parameters, description: segment,
    execute: async () => { executed++; return "ran"; },
  });
  const adapter = await open({ handoffDemo: true, localTools: {
    vela: [register("other", "delete")],
    research: [register("memory", "delete"), register("memory", "clear"), register("memory", "list")],
  } });
  const config = await revision({
    toolConfig: { allow: ["transfer_to_research", "mcp:memory/*"], deny: ["mcp:memory/delete", "memory_clear"] },
    approvalConfig: { tools: ["memory_delete"] },
  });
  const { submissionId } = await adapter.submit("handoff", "start", undefined, config);
  const feed = await adapter.progress(submissionId);
  const snapshots: ProgressSnapshot[] = [];
  feed.start({ onSnapshot: (snapshot) => { snapshots.push(snapshot); }, onEnd() {} });
  assert.equal((await until(adapter, submissionId, terminal)).answer, "continued");
  await feed.stop();
  assert.deepEqual(names(mock.calls[0]!), ["transfer_to_research"]);
  assert.deepEqual(names(mock.calls[1]!), ["memory_list"]);
  const output = { error: { code: "tool_denied", message: "Tool call denied by policy." } };
  assert.deepEqual(JSON.parse(result(mock.calls[2]!, "deny")!), output);
  assert.deepEqual(JSON.parse(result(mock.calls[2]!, "denied_alias")!), output);
  assert.deepEqual(JSON.parse(result(mock.calls[2]!, "blocked_transfer")!), output);
  assert.match(result(mock.calls[2]!, "unknown")!, /not found/i);
  assert.equal(executed, 1);
  assert.ok(snapshots.some(({ tools }) => tools.some(({ callId, diagnostics }) =>
    callId === "deny" && diagnostics?.[0]?.code === "tool_denied")));
  assert.doesNotMatch(JSON.stringify(snapshots), /private-denied-argument/);
  await adapter.close();
  const history = (await (await open()).toolCalls(submissionId, 100)).tools;
  const denied = history.find(({ callId }) => callId === "deny");
  assert.equal(denied?.name, "mcp:memory/delete");
  assert.equal(denied.agent?.name, "research");
  assert.equal(denied.status, "error");
  assert.equal(denied.isError, true);
  assert.deepEqual(denied.arguments, {});
  assert.deepEqual(denied.adapter?.ref, config);
  assert.equal(denied.diagnostics[0]?.code, "tool_denied");
});

test("denied tool progress, history, and restored waiting run match D5", async (t) => {
  const { open, revision, mock } = await fixture(t, ({ index }) => {
    if (index === 1) return { toolCalls: [{ id: "deny", name: "memory_delete", arguments: { path: "private-denied-argument" } }] };
    if (index === 2) return { toolCalls: [{ id: "wait", name: "memory_list", arguments: {} }] };
    return { text: "settled" };
  });
  const register = (segment: string) => ({
    name: `memory_${segment}`, mcp: { server: "memory", segment }, parameters, description: segment,
    execute: async () => "ran",
  });
  const options: OpenAIAdapterOptions = { durablePending: true, localTools: {
    vela: [register("delete"), register("list")],
  } };
  const config = await revision({
    toolConfig: { allow: ["mcp:memory/*"], deny: ["mcp:memory/delete"] },
    approvalConfig: { tools: ["mcp:memory/list"] },
  });
  const adapter = await open(options);
  const { submissionId } = await adapter.submit("denied-restore", "start", undefined, config);
  const snapshots: ProgressSnapshot[] = [];
  const feed = await adapter.progress(submissionId);
  feed.start({ onSnapshot: (snapshot) => { snapshots.push(snapshot); }, onEnd() {} });
  const waiting = await until(adapter, submissionId, (status) => status.status === "interrupted");
  await feed.stop();
  const assertDenied = (entry: {
    status: string; isError?: boolean; arguments?: Record<string, unknown>;
    diagnostics?: { code?: string }[];
  } | undefined, label: string) => {
    assert.ok(entry, `${label} must retain the denied call`);
    assert.equal(entry.status, "error", label);
    assert.equal(entry.isError, true, label);
    assert.deepEqual(entry.arguments, {}, label);
    assert.equal(entry.diagnostics?.[0]?.code, "tool_denied", label);
  };
  assertDenied(snapshots.flatMap(({ tools }) => tools).find(({ callId }) => callId === "deny"), "live progress");
  assertDenied((await adapter.toolCalls(submissionId, 100)).tools.find(({ callId }) => callId === "deny"), "persisted result");
  await adapter.close();

  const restored = await open(options);
  const restoredFrames: ProgressSnapshot[] = [];
  const restoredFeed = await restored.progress(submissionId);
  restoredFeed.start({ onSnapshot: (snapshot) => { restoredFrames.push(snapshot); }, onEnd() {} });
  await restoredFeed.stop();
  assertDenied(restoredFrames[0]?.tools.find(({ callId }) => callId === "deny"), "restored progress");
  const pending = waiting.pendingInputs![0]!;
  await restored.input(submissionId, { idempotencyKey: pending.id, target: pending.id, kind: "approve", payload: {} });
  assert.equal((await until(restored, submissionId, terminal)).answer, "settled");
  assertDenied((await restored.toolCalls(submissionId, 100)).tools.find(({ callId }) => callId === "deny"), "restored history");
  assert.doesNotMatch(JSON.stringify(restoredFrames), /private-denied-argument/);
});

test("verify pins the approval union across sleep, restart, and targeted input replay", async (t) => {
  let executed = 0;
  const { open, revision, configDir, mock } = await fixture(t, ({ index }) => {
    if (index === 1) return { toolCalls: [
      { id: "env", name: "read", arguments: { path: "missing" } },
      { id: "rev", name: "notes_append", arguments: {} },
    ] };
    if (index === 2) return { toolCalls: [{ id: "again", name: "read", arguments: { path: "missing" } }] };
    return { text: "settled" };
  });
  const options: OpenAIAdapterOptions = { durablePending: true, localTools: { vela: [{
    name: "notes_append", mcp: { server: "notes", segment: "append" }, parameters, description: "Append a note",
    execute: async () => { executed++; return "saved"; },
  }] } };
  const original = await open({ ...options, env: { VELA_APPROVAL_TOOLS: "read" } });
  const config = await revision({
    toolConfig: { allow: ["read", "notes_append"] },
    approvalConfig: { tools: ["mcp:notes/append"] },
  });
  const { submissionId } = await original.submit("approval", "start", undefined, config);
  const waiting = await until(original, submissionId, (status) => status.status === "interrupted");
  assert.deepEqual(waiting.pendingInputs?.map((entry) => [entry.kind, entry.callId]).sort(),
    [["tool_approval", "env"], ["tool_approval", "rev"]]);
  assert.equal(executed, 0);
  await original.prepareSleep();
  await original.wake();
  await original.close();
  await rm(configDir, { recursive: true });
  const adapter = await open({ ...options, env: { VELA_APPROVAL_TOOLS: "write", VELA_OPENAI_CONFIG_REVISION: "echo" } });
  assert.deepEqual((await adapter.submit("approval", "start")).submissionId, submissionId);
  for (const pending of waiting.pendingInputs!) {
    const input = { idempotencyKey: pending.id, target: pending.id, kind: "approve" as const, payload: {} };
    const receipt = await adapter.input(submissionId, input);
    assert.deepEqual(await adapter.input(submissionId, input), receipt);
  }
  const again = await until(adapter, submissionId, (status) => status.pendingInputs?.[0]?.callId === "again");
  const pending = again.pendingInputs?.[0];
  assert.equal(pending?.callId, "again");
  assert.deepEqual(names(mock.calls[1]!), ["read", "notes_append"]);
  await adapter.input(submissionId, { idempotencyKey: pending.id, target: pending.id, kind: "approve", payload: {} });
  assert.equal((await until(adapter, submissionId, terminal)).answer, "settled");
  assert.equal(executed, 1);
  assert.equal((await adapter.toolCalls(submissionId, 100)).tools.filter(({ callId }) => callId === "rev").length, 1);
});

test("empty and invalid policies close the baseline, echo and omitted revision keep it, and missing approvals fail closed", async (t) => {
  const { open, revision, mock } = await fixture(t, ({ index }) => index === 5 ? {
    toolCalls: [
      { id: "approval", name: "read", arguments: { path: "private" } },
      { id: "artifact", name: "publish_artifact", arguments: { path: "private" } },
    ],
  } : { text: "ok" });
  const adapter = await open();
  const empty = await revision({ toolConfig: { allow: [] } });
  const invalid = await revision({ toolConfig: { allow: null } });
  for (const [id, ref] of [["empty", empty], ["invalid", invalid], ["absent", undefined]] as const) {
    const { submissionId } = await adapter.submit(id, "start", id, ref);
    assert.equal((await until(adapter, submissionId, terminal)).answer, "ok");
  }
  await adapter.close();
  const echo = await open({ env: { VELA_OPENAI_CONFIG_REVISION: "echo" } });
  const echoRun = await echo.submit("echo", "start", "echo", empty);
  assert.equal((await until(echo, echoRun.submissionId, terminal)).answer, "ok");
  await echo.close();
  const verify = await open();
  const approval = await revision({ approvalConfig: { tools: ["read", "publish_artifact"] } });
  const { submissionId } = await verify.submit("missing-capability", "start", "approval", approval);
  assert.equal((await until(verify, submissionId, terminal)).answer, "ok");
  assert.deepEqual(mock.calls.slice(0, 5).map((call) => names(call).includes("read")), [false, false, true, true, true]);
  assert.equal(JSON.parse(result(mock.calls[5]!, "approval")!).error.code, "approval_required");
  assert.equal(JSON.parse(result(mock.calls[5]!, "artifact")!).error.code, "approval_required");
  assert.equal((await verify.toolCalls(submissionId, 10)).tools[0]?.diagnostics[0]?.code, "approval_required");
  assert.equal(Object.hasOwn(verify.capabilities().features, "toolPolicy"), false);
});

test("rejects duplicate canonical registrations within an agent", async (t) => {
  const { open } = await fixture(t, () => ({ text: "ok" }));
  const registration = { mcp: { server: "memory", segment: "read" }, parameters, description: "", execute: async () => "ok" };
  await assert.rejects(open({ localTools: { vela: [
    { ...registration, name: "memory_read" },
    { ...registration, name: "another_alias" },
  ] } }), /ambiguous local tool registration/);
});
