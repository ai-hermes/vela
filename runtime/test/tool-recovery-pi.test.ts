import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, symlink, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import { BACKGROUND_CONTEXT as ctx, withAbortSignal } from "@earendil-works/chord/context";
import { defineExtension, defineTool, LiveDoc, ROOT_CONVERSATION_ID, type Harness, type TaskId, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { ExecutionError, type ShellExecOptions } from "@earendil-works/pi-durable/env";
import { obj } from "@earendil-works/pi-schema";
import { Pool } from "pg";
import { createPgSchema, createPostgresStoragePool, fromPgPool } from "pi-durable-pg";
import { PiToolExecutions, toolExecutionsTable } from "../src/adapters/pi-durable/tool-executions.js";
import { withPiToolContext } from "../src/adapters/pi-durable/tool-context.js";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { derivePendingInputs, expireNestedPendingInputs, PendingTombstoneDoc, PENDING_META_MEMO } from "../src/pending.js";
import { createExecutionEnvironments } from "../src/runtime.js";
import { currentToolContext, deriveToolContext } from "../src/tool-context.js";
import { createProductionRegistry } from "../src/tools.js";

const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = createPgSchema({ schema: `vela_recovery_${randomUUID().replaceAll("-", "")}` });
const driver = fromPgPool(db);
const pool = await createPostgresStoragePool(db, { schema: schema.schemaName, autoMigrate: false });
before(() => applyRuntimeMigrations(driver, schema.schemaName));
after(async () => {
  await pool.close();
  try { await db.query(`DROP SCHEMA IF EXISTS ${schema.quotedSchema} CASCADE`); }
  finally { await db.end(); }
});

const invocation = { submissionId: 42, durablePending: true, requestId: "request", tenantId: "tenant", agentId: "agent" };
function toolApi(taskId: number, callId: string, readSignal = async (): Promise<unknown> => undefined) {
  return {
    taskId: taskId as TaskId, conversationId: ROOT_CONVERSATION_ID, callId, readSignal,
    diagnostic() {}, async details() {}, output() {}, now: () => 100,
    retainedOutput: () => ({ text: "", truncated: false }),
  } as unknown as ToolExecutionApi;
}

const registration = defineTool({
  name: "test_tool", description: "Recovery fixture", parameters: obj({}),
  async execute() { return {}; },
});

test("codemode expiry uses the pending owner and settles waits with no submission owner", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const tasks = [
    { id: 11, state: { status: "sleeping", checkpoint: { phase: "call" } },
      memos: { [PENDING_META_MEMO]: { owner: 21, callId: "approval", name: "read", arguments: {} } } },
    { id: 12, state: { status: "sleeping", checkpoint: { phase: "parked", checkpoint: {
      phase: "parked", kind: "tool_recovery", callIdentity: "tool", callId: "tool", name: "bash", submissionId: 22,
    } } } },
    { id: 13, state: { status: "sleeping", checkpoint: { phase: "parked", checkpoint: {
      phase: "parked", kind: "event", submissionId: null,
    } } } },
  ].map((record) => ({ ...record, kind: "pi.tool", conversationId: ROOT_CONVERSATION_ID }));
  for (const liveOwner of [42, null]) {
    const live = {
      nestedTools: tasks.map(({ id }) => ({ taskId: id, parentTaskId: 10 })),
      ...(liveOwner === null ? {} : { run: { inputs: [liveOwner] } }),
    };
    const expected = [[21, "pi_11"], [22, "tr_tool"], ...(liveOwner === null ? [] : [[liveOwner, "pi_13"]])] as [number, string][];
    const tombstones: Record<string, Record<string, string>> = {};
    const harness = {
      inspect: async () => ({ tasks: tasks.map((record) => ({ record })) }),
      snapshot: async (token: unknown) => token === LiveDoc ? live : undefined,
    } as unknown as Harness;
    for (const [owner, target] of expected) {
      const pending = await derivePendingInputs(harness, owner, ROOT_CONVERSATION_ID, ctx);
      assert.deepEqual(pending.map((entry) => entry.pending.id), [target]);
    }
    const sent: [number, string, string][] = [];
    const waited: number[] = [];
    const tracked = { ids: [] as number[] };
    const tx = {
      task: async (id: number) => tasks.find((record) => record.id === id),
      signal: async (id: number, _token: unknown, key: string, value: { payload: { code: string } }) => {
        sent.push([id, key, value.payload.code]);
        return "delivered";
      },
      doc: async (token: unknown, key: string) => token === PendingTombstoneDoc
        ? { entries: tombstones[key] ??= {} } : tracked,
    };
    const api = {
      ...toolApi(10, "parent"),
      snapshot: async (token: unknown) => token === LiveDoc ? live : undefined,
      commit: async (write: (transaction: typeof tx) => Promise<unknown>) => write(tx),
      waitForTask: async (id: number) => { waited.push(id); },
    } as unknown as ToolExecutionApi;
    await expireNestedPendingInputs(api, ctx);
    assert.deepEqual(sent, [[11, "approval", "expired"], [12, "tool_recovery", "expired"], [13, "resolution", "expired"]]);
    assert.deepEqual(waited, [11, 12, 13]);
    assert.deepEqual(tracked.ids, waited);
    assert.deepEqual(Object.keys(tombstones).sort(), expected.map(([owner]) => String(owner)));
    for (const [owner, target] of expected) assert.deepEqual(Object.keys(tombstones[String(owner)]!), [target]);
  }
  assert.equal(warn.mock.callCount(), 1);
  assert.match(String(warn.mock.calls[0]?.arguments[0]), /nested_pending_expired_without_owner/);
});

test("Pi accepts only declared recovery policies with a verified path for retryable tools", () => {
  for (const recoveryPolicy of ["unknown", "retryable"]) {
    const extension = defineExtension({ name: "test", tools: [{ ...registration, recoveryPolicy }] });
    assert.throws(() => withPiToolContext(extension), /Invalid recoveryPolicy/);
  }
});

test("Pi applies workspace and bash guards to the saved arguments of approved recoveries", async (t) => {
  const harnessId = "recovery-hardening";
  const storage = await pool.open(harnessId);
  const executions = new PiToolExecutions(driver, schema, storage);
  const root = await mkdtemp(join(tmpdir(), "vela-recovery-hardening-"));
  const environments = createExecutionEnvironments(root);
  try {
    const registry = await createProductionRegistry({
      durablePending: true,
      toolScope: { durablePending: true, executions: () => executions, resolveAggregate: async () => "default" },
    });
    const env = await environments.get({ conversationId: ROOT_CONVERSATION_ID } as Parameters<typeof environments.get>[0]);
    const seed = async (name: "write" | "bash", id: number, args: object) => {
      const callId = `${name}-${id}`;
      const api = {
        ...toolApi(id, callId, async () => ({ kind: "value", value: { kind: "approve", payload: {} } })),
        env, snapshot: async () => undefined,
      } as ToolExecutionApi;
      const registration = registry.snapshot().tools().find(({ tool }) => tool.name === name);
      assert.ok(registration);
      await db.query(`INSERT INTO ${toolExecutionsTable(schema)}
        (harness_id, conversation_id, task_id, call_id, name, policy, arguments, submission_id, call_identity)
        VALUES ($1,$2,$3,$4,$5,'requiresManualResolution',$6,$7,$4)`,
      [harnessId, api.conversationId, api.taskId, callId, name, JSON.stringify(args), invocation.submissionId]);
      return { api, execute: (provided: unknown) => registration.tool.execute(provided as never, api, ctx) };
    };

    const outside = join(root, "outside.txt");
    const link = join(env.cwd, "link.txt");
    await writeFile(outside, "sentinel");
    await symlink(join(env.cwd, "original.txt"), link);
    const write = await seed("write", 60, { path: "@link.txt", content: "saved" });
    await unlink(link);
    await symlink(outside, link);
    await assert.rejects(() => write.execute({ path: "ignored.txt", content: "ignored" }), /outside the conversation workspace/);
    assert.equal(await readFile(outside, "utf8"), "sentinel");
    assert.equal(existsSync(join(env.cwd, "ignored.txt")), false);
    assert.equal((await executions.read(write.api))?.recovery_attempts, 1);

    t.mock.property(process, "env", { ...process.env, VELA_API_TOKEN: "fixture-secret" });
    const shell = t.mock.method(env, "exec", async (_command: unknown, _options: ShellExecOptions) =>
      ({ ok: false as const, error: new ExecutionError("timeout", "fixture") }));
    for (const [index, timeout] of [undefined, 5000].entries()) {
      const requested = { command: "printf saved", timeout };
      const bash = await seed("bash", 61 + index, requested);
      const expected = timeout === undefined ? 120 : 600;
      await assert.rejects(() => bash.execute({ command: "printf ignored", timeout: 1 }),
        new RegExp(`Command timed out after ${expected} seconds`));
      const [command, settings] = shell.mock.calls[index]!.arguments;
      assert.equal(command, requested.command);
      assert.ok(settings);
      assert.equal(settings.timeout, expected);
      assert.equal(settings.inheritEnv, false);
      assert.equal(settings.env?.VELA_API_TOKEN, undefined);
      assert.deepEqual(settings.spill, { afterBytes: 50 * 1024, afterLines: 2000 });
      assert.equal((await executions.read(bash.api))?.recovery_attempts, 1);
    }
    assert.equal(shell.mock.callCount(), 2);
    shell.mock.restore();
    const timed = await seed("bash", 63, { command: "sleep 5", timeout: 0.1 });
    await assert.rejects(() => timed.execute({ command: "printf ignored", timeout: 1 }), /Command timed out after 0.1 seconds/);
  } finally {
    await storage.close(ctx);
    await environments.cleanup(ctx);
    await rm(root, { recursive: true, force: true });
  }
});

test("Pi reserves distinct recovery IDs and keys concurrently and reuses them after restart", async () => {
  const harnessId = "duplicate-call-ids";
  let storage = await pool.open(harnessId);
  try {
    const calls = [toolApi(10, "reused-id"), toolApi(11, "reused-id"), toolApi(12, "reused-id#2")];
    const executions = new PiToolExecutions(driver, schema, storage);
    const stop = async (api: ToolExecutionApi) => {
      const abort = new AbortController();
      const tool = { ...registration, async execute() { abort.abort(new Error("cut off")); throw abort.signal.reason; } };
      await assert.rejects(executions.execute(tool, {}, api, withAbortSignal(abort.signal, ctx), invocation), /cut off/);
    };
    await Promise.all(calls.slice(0, 2).map(stop));
    await stop(calls[2]!);
    const before = await Promise.all(calls.map((api) => executions.read(api)));
    const identities = before.map((row) => row?.call_identity).sort();
    assert.deepEqual(identities, ["reused-id", "reused-id#2", "reused-id#2#2"]);
    assert.equal(before[2]?.call_identity, "reused-id#2#2");
    await storage.close(ctx);
    storage = await pool.open(harnessId);
    const recovered = new PiToolExecutions(driver, schema, storage);
    const tasks: { record: object }[] = [];
    for (const [index, api] of calls.entries()) {
      const row = before[index]!;
      assert.equal(row.idempotency_key, deriveToolContext({ ...invocation, callId: row.call_identity! })?.idempotencyKey);
      const wait = await recovered.execute(registration, { changed: true }, api, ctx, invocation);
      assert.equal(wait.kind, "sleep");
      assert.equal((wait.checkpoint as { callIdentity: string }).callIdentity, row.call_identity);
      tasks.push({ record: { id: api.taskId, kind: "pi.tool", conversationId: api.conversationId,
        state: { status: "sleeping", checkpoint: { phase: "parked", checkpoint: wait.checkpoint } } } });
      assert.deepEqual(await recovered.read(api), row);
    }
    const harness = { inspect: async () => ({ tasks }), snapshot: async (token: unknown) =>
      token === LiveDoc ? { run: { inputs: [invocation.submissionId] } } : undefined } as unknown as Harness;
    const pending = await derivePendingInputs(harness, invocation.submissionId, ROOT_CONVERSATION_ID, ctx);
    assert.deepEqual(pending.map(({ pending }) => pending.id).sort(), identities.map((id) => `tr_${id}`));
    const approved = toolApi(10, "reused-id", async () => ({
      kind: "value", value: { kind: "approve", payload: {} },
    }));
    await recovered.execute({ ...registration, async execute(args: unknown) {
      assert.deepEqual(args, {});
      assert.equal(currentToolContext()?.idempotencyKey, before[0]?.idempotency_key);
      assert.equal((await recovered.read(approved))?.recovery_attempts, 1);
      return {};
    } }, { changed: true }, approved, ctx, { ...invocation, agentId: "changed" });
  } finally { await storage.close(ctx); }
});

test("Pi applies recovery policy to started-only records and keeps committed results", async () => {
  const harnessId = "recovery-policy";
  const storage = await pool.open(harnessId);
  const executions = new PiToolExecutions(driver, schema, storage);
  try {
    for (const [i, recoveryPolicy] of (["idempotent", "retryable"] as const).entries()) {
      const api = toolApi(i + 20, recoveryPolicy);
      const abort = new AbortController();
      let invocations = 0;
      const tool = { ...registration, recoveryPolicy, verifiedIdempotencyKeyDelivery: true as const,
        async execute(args: unknown) {
          assert.deepEqual(args, { saved: true });
          assert.equal(currentToolContext()?.idempotencyKey,
            deriveToolContext({ ...invocation, callId: api.callId })?.idempotencyKey);
          if (++invocations === 1) { abort.abort(new Error("lost result")); throw abort.signal.reason; }
          return { details: { done: true } };
        },
      };
      await assert.rejects(executions.execute(tool, { saved: true }, api, withAbortSignal(abort.signal, ctx), invocation));
      const result = await executions.execute(tool, {}, api, ctx, { ...invocation, tenantId: "changed" });
      assert.deepEqual(result, { details: { done: true } });
      assert.deepEqual(await executions.execute(tool, {}, api, ctx, invocation), result);
      assert.equal(invocations, 2);
    }

    let bodies = 0;
    const tool = { ...registration, recoveryPolicy: "retryable" as const, verifiedIdempotencyKeyDelivery: true as const,
      async execute() { bodies += 1; return {}; } };
    for (const [i, expected] of ["sleep", "interrupted", "arguments_too_large", "rejected", "expired"].entries()) {
      const signal = expected === "rejected" ? { kind: "reject", payload: { reason: "declined" } }
        : expected === "expired" ? { kind: "error", payload: { code: "expired", message: "deadline passed" } } : undefined;
      const api = toolApi(i + 30, expected, async () => signal && { kind: "value", value: signal });
      const policy = expected === "sleep" ? "retryable" : "requiresManualResolution";
      const args = expected === "arguments_too_large" ? { value: "あ".repeat(3000) } : {};
      // This commit models a failure after the started write and before entering the body.
      await db.query(`INSERT INTO ${toolExecutionsTable(schema)}
        (harness_id, conversation_id, task_id, call_id, name, policy, arguments, submission_id, call_identity)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$4)`,
      [harnessId, api.conversationId, api.taskId, api.callId, tool.name, policy, JSON.stringify(args), invocation.submissionId]);
      const result = await executions.execute(tool, {}, api, ctx, { ...invocation, durablePending: expected !== "interrupted" });
      if (expected === "sleep") assert.equal(result.kind, expected);
      else assert.equal(result.kind === undefined && result.diagnostics?.[0]?.code, expected);
    }
    assert.equal(bodies, 0);
  } finally { await storage.close(ctx); }
});
