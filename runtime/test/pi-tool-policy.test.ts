import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";
import { fromPgPool } from "pi-durable-pg";
import { decideToolPolicy, snapshotToolPolicy } from "../src/adapters/pi-durable/tool-policy.js";
import { LOCAL_DATABASE } from "../src/config.js";
import { McpClient } from "../src/mcp.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import type { PendingInput } from "../src/protocol.js";
import { AgentRuntime, type ProgressSnapshot } from "../src/runtime.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const read = { name: "read" };
const mcp = { name: "mcp_my-memory_read_note", mcp: { server: "my-memory", segment: "read_note" } };

test("Pi tool policy preserves the distinction between absent and empty allow", () => {
  assert.equal(decideToolPolicy(snapshotToolPolicy({}, []), read), "allow");
  assert.equal(decideToolPolicy(snapshotToolPolicy({ toolConfig: { allow: [] } }, []), read), "deny");
  assert.equal(decideToolPolicy(snapshotToolPolicy({
    toolConfig: { Allow: null, deny: [], future: { allow: null } },
    approvalConfig: { future: ["*"] },
  }, []), read), "allow");
});

test("Pi matches MCP selectors and aliases through registered identities, with deny first", () => {
  for (const allow of [mcp.name, "mcp:my-memory/read_note", "mcp:my-memory/*"]) {
    assert.equal(decideToolPolicy(snapshotToolPolicy({ toolConfig: { allow: [allow] } }, []), mcp), "allow");
  }
  for (const deny of [mcp.name, "mcp:my-memory/read_note"]) {
    const policy = snapshotToolPolicy({ toolConfig: { allow: ["mcp:my-memory/*"], deny: [deny] } }, [mcp.name]);
    assert.equal(decideToolPolicy(policy, mcp), "deny");
  }
  const wildcard = snapshotToolPolicy({ toolConfig: { allow: ["mcp:my-memory/*"] } }, []);
  assert.equal(decideToolPolicy(wildcard, { name: mcp.name }), "deny");
  assert.equal(decideToolPolicy(wildcard, { ...mcp, mcp: { ...mcp.mcp, server: "my-memory-other" } }), "deny");
});

test("Pi snapshots environment approvals and unions them with exact revision approvals", () => {
  const environment = ["read", "mcp:my-memory/read_note"];
  const policy = snapshotToolPolicy({ approvalConfig: { tools: [mcp.name] } }, environment);
  environment.length = 0;
  assert.equal(decideToolPolicy(policy, read), "approval");
  assert.equal(decideToolPolicy(policy, mcp), "approval");
  assert.equal(decideToolPolicy(snapshotToolPolicy({
    approvalConfig: { tools: ["mcp:my-memory/read_note"] },
  }, []), mcp), "approval");
});

test("Pi fails closed for historical revisions with malformed known rules", () => {
  for (const config of [
    { toolConfig: null }, { toolConfig: { allow: null } },
    { toolConfig: { allow: ["read", "read"] } },
    { toolConfig: { allow: ["read"], deny: ["read"] } },
    { toolConfig: { deny: ["mcp:my_memory/*"] } }, { toolConfig: { deny: ["mcp:my-memory/read*"] } },
    { toolConfig: { deny: ["read\n"] } }, { toolConfig: { deny: ["x".repeat(129)] } },
    { toolConfig: { deny: Array.from({ length: 65 }, (_, i) => `tool${i}`) } },
    { approvalConfig: [] }, { approvalConfig: { tools: ["mcp:my-memory/*"] } }, { approvalConfig: { tools: [false] } },
    { approvalConfig: { tools: Array.from({ length: 64 }, (_, i) => `tool${i}`.padEnd(128, "x")) } },
  ]) {
    const policy = snapshotToolPolicy(config, []);
    assert.deepEqual(policy, { invalid: true });
    assert.equal(decideToolPolicy(policy, read), "deny");
  }
});

async function fixture(t: TestContext) {
  const connection = { connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 };
  const db = new Pool(connection);
  const schema = `vela_policy_${randomUUID().replaceAll("-", "")}`;
  const dir = await mkdtemp(join(tmpdir(), "vela-policy-"));
  const env = { ...process.env };
  let actor: AgentRuntime | undefined;
  t.after(async () => {
    await actor?.close();
    process.env = env;
    try { await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
    finally { await db.end(); await rm(dir, { recursive: true, force: true }); }
  });
  for (const key of Object.keys(env)) if (/^VELA_(LLM_|MODEL_)/.test(key)) delete process.env[key];
  process.env.VELA_WORKSPACE_ROOT = dir;
  await applyRuntimeMigrations(fromPgPool(db), schema);
  return {
    async open(options: Partial<ConstructorParameters<typeof AgentRuntime>[0]> = {}) {
      await actor?.close();
      actor = new AgentRuntime({ connection, schema, harnessId: schema, configVerificationDir: dir, ...options });
      await actor.open();
      return actor;
    },
    async revision(config: object, revisionId: string) {
      const bytes = JSON.stringify(config);
      const digest = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
      const file = join(dir, "revisions", digest.replace(":", "-"), "config.json");
      await mkdir(dirname(file), { recursive: true });
      await writeFile(file, bytes);
      return { ref: { revisionId, digest }, file };
    },
  };
}

async function until<T>(read: () => Promise<T | undefined>): Promise<T> {
  for (let attempt = 0; attempt < 200; attempt++) {
    const value = await read();
    if (value !== undefined) return value;
    await delay(25);
  }
  throw new Error("Pi submission did not reach the expected state");
}

test("Pi hides denied tools and reports force calls and unavailable approvals under the original IDs", async (t) => {
  const f = await fixture(t);
  t.mock.method(McpClient.prototype, "listTools", async () => ["Read.Item", "Remove.Item"].map((name) => ({ name })));
  const mock = await createMockModelServer(({ index }) => index === 1 ? { delayMs: 200, toolCalls: [
    { id: "denied", name: "mcp_notes_remove_item", arguments: { value: "private parameter" } },
    { id: "approval", name: "read", arguments: { path: "private path" } },
  ] } : { text: "continued" });
  t.after(() => mock.close());
  Object.assign(process.env, { VELA_LLM_BASE_URL: mock.url, VELA_LLM_MODEL: "mock-model", VELA_LLM_API_KEY: "test" });
  const actor = await f.open({ mcpServers: [{ name: "notes", url: "https://mock.invalid" }] });
  const { ref } = await f.revision({
    toolConfig: { allow: ["read", "codemode", "mcp:notes/*"], deny: ["mcp:notes/remove_item"] },
    approvalConfig: { tools: ["read"] },
  }, "limit");
  const { submissionId } = await actor.submit("limited", "test tools", undefined, ref);
  const snapshots: ProgressSnapshot[] = [];
  const feed = await actor.openProgress(submissionId);
  feed.start({ onSnapshot: (snapshot) => snapshots.push(snapshot), onEnd: () => {} });
  await until(async () => (await actor.query(submissionId)).status === "done" ? true : undefined);
  const offered = mock.calls[0]?.body.tools as { function: { name: string } }[];
  assert.deepEqual(offered.map((tool) => tool.function.name).sort(), ["codemode", "mcp_notes_read_item", "read"]);
  assert.doesNotMatch(JSON.stringify(mock.calls[0]?.body.messages), /\bbash\b|mcp_notes_remove_item/);
  const messages = mock.calls[1]?.body.messages as { role: string; tool_call_id: string; content: string }[];
  const history = await actor.listToolCalls(submissionId, 10, undefined);
  for (const [callId, code] of [["denied", "tool_denied"], ["approval", "approval_required"]]) {
    const message = messages.find((entry) => entry.role === "tool" && entry.tool_call_id === callId);
    assert.equal(JSON.parse(message!.content).error.code, code);
    const record = history.tools.find((tool) => tool.callId === callId);
    assert.deepEqual([record?.status, record?.isError, record?.arguments, record?.diagnostics[0]?.code], ["error", true, {}, code]);
  }
  await until(async () => snapshots.flatMap(({ tools }) => tools).find((tool) =>
    tool.callId === "denied" && tool.status === "error" && tool.diagnostics?.[0]?.code === "tool_denied"));
  await feed.stop();
});

test("Pi inherits the pinned approval union across reopen, even after the revision and environment change", async (t) => {
  const f = await fixture(t);
  let executions = 0;
  const options = { durablePending: true, event: (event: string) => { if (event === "tool-started") executions++; } };
  let actor = await f.open({ ...options, approvalTools: ["echo"] });
  const { file, ref } = await f.revision({ toolConfig: { allow: ["echo"] } }, "pinned");
  const { submissionId: parent } = await actor.submit("parent", "parent", undefined, ref);
  const pending = (id: number) => until(async () => ((await actor.query(id)).pendingInputs as PendingInput[] | undefined)?.[0]);
  const initial = await pending(parent);
  await rm(file);
  actor = await f.open(options);
  assert.equal((await pending(parent)).id, initial.id);
  const { createdSubmissionId: child } = await actor.input(parent, {
    kind: "message", idempotencyKey: "child", payload: { text: "child", mode: "followUp" },
  });
  assert.ok(child);
  const approve = { kind: "approve" as const, target: initial.id, idempotencyKey: "approval", payload: {} };
  assert.deepEqual(await actor.input(parent, approve), await actor.input(parent, approve));
  const next = await pending(child);
  assert.equal(executions, 1);
  await actor.input(child, { ...approve, target: next.id });
  const done = (id: number) => until(async () => (await actor.query(id)).status === "done" ? true : undefined);
  await done(child);
  assert.equal(executions, 2);
  const disabled = await f.revision({ toolConfig: { allow: [] } }, "disabled");
  await done((await actor.submit("disabled", "disabled", undefined, disabled.ref)).submissionId);
  assert.equal(executions, 2);
  await f.revision({ toolConfig: { allow: ["echo"] } }, ref.revisionId);
  await done((await actor.submit("rollback", "rollback", undefined, ref)).submissionId);
  assert.equal(executions, 3);
});
