import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { syncBuiltinESMExports } from "node:module";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test, before, after } from "node:test";
import { Pool } from "pg";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import {
  defineTool, LiveDoc, ROOT_CONVERSATION_ID, type ConversationId, type TaskId, type ToolExecutionApi,
} from "@earendil-works/pi-durable";
import {
  applyPgMigrations, createPgSchema, fromPgPool, createPostgresStoragePool,
  PostgresStorageLeaseLostError, PostgresStorageLocked,
} from "pi-durable-pg";
import { obj } from "@earendil-works/pi-schema";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { AgentRuntime } from "../src/runtime.js";
import { createPiDurableHarnessAdapter } from "../src/adapters/pi-durable/adapter.js";
import type { StoredSubmissionPricing } from "../src/adapters/pi-durable/submission-pricing.js";
import { PiToolExecutions, toolExecutionsTable } from "../src/adapters/pi-durable/tool-executions.js";
import { lookupPrice } from "../src/run-budget-pricing.js";
import type { PendingInput } from "../src/protocol.js";
import { currentToolContext } from "../src/tool-context.js";
import { PendingInputSignal, PendingTombstoneDoc, PENDING_SIGNAL_KEY_RESOLUTION } from "../src/pending.js";
import { ArtifactStore } from "../src/artifact-store.js";
import { ArtifactDoc } from "../src/artifact-publish.js";
import type { Harness, Tx } from "@earendil-works/pi-durable";
import fs, { mkdir, readdir, readFile, unlink, writeFile } from "node:fs/promises";
import { EMPTY_CONFIG } from "./fixtures/submission-config.js";

// Hardcoded isolated Compose endpoint. Neither DATABASE_URL nor VELA_DATABASE_URL
// can redirect this suite to an existing business database.
const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_test_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const workspaceRoot = mkdtempSync(join(tmpdir(), "vela-runtime-workspaces-"));
const children = new Set<ChildProcess>();

const ARTIFACT_RETENTION_DAY_MS = 24 * 60 * 60 * 1000;

async function publishRetentionArtifact(
  store: ArtifactStore,
  h: Harness,
  submissionId: number,
  source: string,
  unpublished = false,
) {
  const published = await store.publish({
    submissionId, artifactId: "art_test", sourcePath: source, maxBytes: 100,
  });
  await h.commit(async (tx) => {
    const doc = await tx.doc(ArtifactDoc, String(submissionId), null);
    doc.artifacts = [{ ...published, artifactId: "art_test", invocationKey: `test-${submissionId}`,
      name: "source.txt", mediaType: "text/plain", createdAt: Date.now() }];
  }, ctx);
  if (unpublished) await writeFile(join(store.root, String(submissionId), "unpublished"), "keep");
  return {
    uri: "vela-runtime-artifact:art_test",
    name: "source.txt",
    mediaType: "text/plain",
    size: published.size,
    digest: published.digest,
  };
}

test("pi-durable retention removes expired terminal files only and preserves durable history", async () => {
  const names = [...MODEL_ENV, "VELA_SCHEMA", "VELA_WORKSPACE_ROOT", "VELA_ARTIFACT_DIR", "VELA_ARTIFACT_RETENTION_DAYS"];
  const saved = Object.fromEntries(names.map((name) => [name, process.env[name]]));
  const root = mkdtempSync(join(tmpdir(), "vela-pi-retention-"));
  try {
    for (const name of MODEL_ENV) delete process.env[name];
    process.env.VELA_SCHEMA = schema;
    process.env.VELA_WORKSPACE_ROOT = workspaceRoot;
    for (const days of [7, 0] as const) {
      const artifactDir = join(root, `artifacts-${days}`);
      process.env.VELA_ARTIFACT_DIR = artifactDir;
      process.env.VELA_ARTIFACT_RETENTION_DAYS = String(days);
      const store = new ArtifactStore(artifactDir);
      const source = join(root, `source-${days}.txt`);
      await writeFile(source, "published");

      const first = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema,
        harnessId: `retention-${days}`, artifactRetentionDays: days });
      try {
        await first.open();
        const done = await first.submit("done", "hello");
        const doneBefore = await eventually(async () => {
          const record = await first.query(done.submissionId);
          return record.status === "done" ? record : undefined;
        });
        const doneHistory = await first.listToolCalls(done.submissionId, 50, undefined);
        assert.ok(doneHistory.tools.length > 0);
        const h = (first as unknown as { harness: Harness }).harness;
        const doneRef = await publishRetentionArtifact(store, h, done.submissionId, source);
        await first.close();

        const adapter = createPiDurableHarnessAdapter({
          connection: { connectionString: LOCAL_DATABASE },
          harnessId: `retention-${days}`, env: { ...process.env, VELA_TEST_HOLD: "model" },
        });
        const runtime = (adapter as unknown as { runtime: AgentRuntime }).runtime;
        try {
          // Startup observes the legacy terminal publication without changing it yet.
          await runtime.open();
          const runtimeHarness = (runtime as unknown as { harness: Harness }).harness;
          const doneAtStartup = await store.open(`${done.submissionId}/art_test`);
          assert.ok(doneAtStartup);
          doneAtStartup.stream.destroy();

          const unanswered = await runtime.submit("unanswered", "hello");
          assert.notEqual(await runtime.cancel(unanswered.submissionId), "settled");
          const unansweredBefore = await runtime.query(unanswered.submissionId);
          assert.equal(unansweredBefore.status, "unanswered");
          const unansweredRef = await publishRetentionArtifact(
            store, runtimeHarness, unanswered.submissionId, source, true,
          );

          const active = await runtime.submit("active", "hello");
          const activeRef = await publishRetentionArtifact(store, runtimeHarness, active.submissionId, source);
          const conversationId = Number((await runtime.query(active.submissionId)).conversationId) as ConversationId;
          // The held model attempt is stable. Wait for its durable generation marker
          // before snapshotting so normal scheduler progress cannot race the sweep assertions.
          const liveBefore = await eventually(async () => {
            const live = await runtimeHarness.snapshot(LiveDoc, conversationId, ctx);
            return live?.generation && live.run?.inputs.some((id) => id === active.submissionId)
              ? live : undefined;
          });
          const activeBefore = await runtime.query(active.submissionId);
          assert.deepEqual(activeBefore.artifacts, [activeRef]);

          // Capture one terminal time now; future legacy observations use the sweep's clock.
          const observationCutoff = Date.now();
          await runtime.cleanupExpiredArtifacts(observationCutoff);

          const young = await runtime.submit("young", "hello");
          assert.notEqual(await runtime.cancel(young.submissionId), "settled");
          const youngBefore = await runtime.query(young.submissionId);
          assert.equal(youngBefore.status, "unanswered");
          const youngRef = await publishRetentionArtifact(store, runtimeHarness, young.submissionId, source);

          const future = observationCutoff + 8 * ARTIFACT_RETENTION_DAY_MS;
          await runtime.cleanupExpiredArtifacts(future);
          await runtime.cleanupExpiredArtifacts(future);

          const expectArtifact = async (submissionId: number, expected: boolean) => {
            const content = await store.open(`${submissionId}/art_test`);
            assert.equal(content !== undefined, expected, `submission ${submissionId}`);
            content?.stream.destroy();
          };
          await expectArtifact(done.submissionId, days === 0);
          await expectArtifact(unanswered.submissionId, days === 0);
          await expectArtifact(young.submissionId, true);
          await expectArtifact(active.submissionId, true);
          const content = await adapter.artifactContent(done.submissionId, "art_test");
          assert.equal(content === undefined, days === 7);
          content?.stream.destroy();
          if (days === 7) {
            await assert.rejects(
              readdir(join(store.root, String(done.submissionId))),
              (error: NodeJS.ErrnoException) => error.code === "ENOENT",
            );
            assert.equal(
              await readFile(join(store.root, String(unanswered.submissionId), "unpublished"), "utf8"),
              "keep",
            );
            assert.equal(
              (await store.submissionIds()).includes(done.submissionId),
              false,
            );
          }

          const doneAfter = await runtime.query(done.submissionId);
          const { artifacts: doneArtifactsAfter, ...doneStateAfter } = doneAfter;
          const { artifacts: _doneArtifactsBefore, ...doneStateBefore } = doneBefore;
          assert.deepEqual(doneStateAfter, doneStateBefore);
          assert.deepEqual(doneArtifactsAfter, [doneRef]);
          assert.deepEqual(
            await runtime.listToolCalls(done.submissionId, 50, undefined),
            doneHistory,
          );
          const unansweredAfter = await runtime.query(unanswered.submissionId);
          const { artifacts: unansweredArtifactsAfter, ...unansweredStateAfter } = unansweredAfter;
          const { artifacts: _unansweredArtifactsBefore, ...unansweredStateBefore } = unansweredBefore;
          assert.deepEqual(unansweredStateAfter, unansweredStateBefore);
          assert.deepEqual(unansweredArtifactsAfter, [unansweredRef]);
          const youngAfter = await runtime.query(young.submissionId);
          const { artifacts: youngArtifactsAfter, ...youngStateAfter } = youngAfter;
          const { artifacts: _youngArtifactsBefore, ...youngStateBefore } = youngBefore;
          assert.deepEqual(youngStateAfter, youngStateBefore);
          assert.deepEqual(youngArtifactsAfter, [youngRef]);
          assert.deepEqual(await runtime.query(active.submissionId), activeBefore);
          assert.deepEqual(
            await runtimeHarness.snapshot(LiveDoc, conversationId, ctx),
            liveBefore,
          );
          assert.equal((await runtime.submit("done", "hello")).submissionId, done.submissionId);

          await runtime.cancel(active.submissionId);
          await runtime.close();
          await runtime.open();
          // Query neither resets the persisted observation nor loses the public metadata.
          assert.deepEqual((await runtime.query(young.submissionId)).artifacts, [youngRef]);
          assert.deepEqual((await runtime.query(done.submissionId)).artifacts, [doneRef]);
          await runtime.cleanupExpiredArtifacts(future + 7 * ARTIFACT_RETENTION_DAY_MS - 1);
          await expectArtifact(young.submissionId, true);
          await runtime.cleanupExpiredArtifacts(future + 7 * ARTIFACT_RETENTION_DAY_MS);
          await expectArtifact(young.submissionId, days === 0);
          await expectArtifact(done.submissionId, days === 0);
          assert.deepEqual((await runtime.query(young.submissionId)).artifacts, [youngRef]);
        } finally { await runtime.close(); }
      } finally { await first.close(); }
    }
  } finally {
    for (const [name, value] of Object.entries(saved)) {
      if (value === undefined) delete process.env[name]; else process.env[name] = value;
    }
    rmSync(root, { recursive: true, force: true });
  }
});

test("pi-durable retains one hourly sweep across open and stops it on sleep or close", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const scan = t.mock.method(ArtifactStore.prototype, "submissionIds", async () => []);
  const runtime = new AgentRuntime({
    connection: { connectionString: LOCAL_DATABASE }, schema,
    harnessId: "retention-lifecycle", artifactRetentionDays: 7,
  });
  const hour = 60 * 60 * 1000;
  try {
    await runtime.open();
    await runtime.open();
    assert.equal(scan.mock.callCount(), 1);
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 2);
    assert.equal((await runtime.prepareSleep()).state, "sleeping");
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 2);
    await runtime.open();
    assert.equal(scan.mock.callCount(), 3);
    await runtime.close();
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 3);
  } finally {
    await runtime.close();
  }
});

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(50);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

before(async () => {
  await applyRuntimeMigrations(fromPgPool(db), schema);
});
after(async () => {
  for (const child of children) await terminate(child, "SIGKILL");
  // Exactly the randomly generated schema this suite created, never public/business data.
  try { await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await db.end(); }
  rmSync(workspaceRoot, { recursive: true, force: true });
});

async function terminate(child: ChildProcess, signal: NodeJS.Signals = "SIGTERM") {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill(signal);
  const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
  try { await exited; }
  finally { clearTimeout(killTimer); children.delete(child); }
}

// Model selection must never leak in from the caller's shell: this suite
// asserts deterministic answers and must not call a real model.
const MODEL_ENV = [
  "AGENTGATEWAY_API_KEY",
  "VELA_MODEL_PROVIDER",
  "VELA_MODEL_ID",
  "VELA_LLM_BASE_URL",
  "VELA_LLM_PROVIDER",
  "VELA_LLM_MODEL",
  "VELA_LLM_API_KEY",
  "VELA_LLM_API",
  "VELA_LLM_CONTEXT_WINDOW",
  "VELA_LLM_MAX_TOKENS",
];

async function launch(harnessId: string, hold = "", overrides: NodeJS.ProcessEnv = {}) {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    DATABASE_URL: "",
    VELA_DATABASE_URL: LOCAL_DATABASE,
    VELA_PG_DIRECT_TLS: "0",
    VELA_SCHEMA: schema,
    VELA_API_TOKEN: token,
    VELA_HARNESS_ID: harnessId,
    VELA_TENANT_ID: "tenant-1",
    VELA_AGENT_ID: "agent-1",
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_LEASE_MS: "2000",
    VELA_TEST_HOLD: hold,
    // Keep deterministic tool runs out of the real $HOME/workspace.
    VELA_WORKSPACE_ROOT: workspaceRoot,
    ...overrides,
  };
  for (const name of MODEL_ENV) delete env[name];
  const child = spawn(process.execPath, ["dist/server.js"], {
    cwd: new URL("..", import.meta.url),
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.add(child);
  const events: any[] = [];
  let buffer = "";
  let stderr = "";
  child.stderr!.on("data", (chunk) => { stderr += chunk; });
  child.stdout!.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop()!;
    for (const line of lines) {
      try { events.push(JSON.parse(line)); } catch { /* unrelated library logging */ }
    }
  });
  const ready = await eventually(async () => {
    if (child.exitCode !== null) throw new Error(`Child exited: ${stderr}`);
    return events.find((event) => event.event === "listening");
  });
  const base = `http://127.0.0.1:${ready.address.port}`;
  async function api(path: string, data?: unknown, expected = 200) {
    const res = await fetch(base + path, {
      method: data === undefined ? "GET" : "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
      signal: AbortSignal.timeout(10000),
    });
    const result: any = await res.json();
    assert.equal(res.status, expected, JSON.stringify(result));
    return result;
  }
  const identityWarnings = () => stderr.split("\n").filter((line) => line.includes('"event":"submission_identity_mismatch"'));
  return { child, base, events, api, ready, identityWarnings, stop: () => terminate(child) };
}

async function done(actor: Awaited<ReturnType<typeof launch>>, id: number) {
  return eventually(async () => {
    const record = await actor.api(`/submissions/${id}`);
    assert.notEqual(record.status, "unanswered", JSON.stringify(record));
    return record.status === "done" ? record : undefined;
  });
}

function answer(record: any) {
  return record.answerEntry.model.flatMap((message: any) => message.content)
    .filter((item: any) => item.type === "text").map((item: any) => item.text).join("");
}

test("Pi runtime refuses a version 1 schema and opens after the runtime migrations", async () => {
  const upgrade = createPgSchema({ schema: `${schema}_upgrade` });
  const driver = fromPgPool(db);
  const runtime = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE },
    schema: upgrade.schemaName, harnessId: "migration-check" });
  try {
    await applyPgMigrations(driver, upgrade);
    await db.query(`INSERT INTO ${upgrade.tables.durableMetadata} (harness_id, next_id, next_seq) VALUES ('existing', 7, 9)`);
    await assert.rejects(runtime.open(), /migration 002.*npm run migrate/);
    assert.equal(runtime.health().state, "failed");
    await Promise.all([1, 2].map(() => applyRuntimeMigrations(driver, upgrade.schemaName)));
    const versions = await db.query(`SELECT version FROM ${upgrade.tables.durableSchema} ORDER BY version`);
    assert.deepEqual(versions.rows, [{ version: 1 }, { version: 2 }, { version: 3 }, { version: 4 }]);
    const metadata = await db.query(`SELECT next_id, next_seq FROM ${upgrade.tables.durableMetadata} WHERE harness_id = 'existing'`);
    assert.deepEqual(metadata.rows, [{ next_id: "7", next_seq: "9" }]);
    await db.query(`SELECT task_id FROM ${toolExecutionsTable(upgrade)}`);
    assert.equal((await runtime.open()).state, "ready");
  } finally {
    await runtime.close();
    await db.query(`DROP SCHEMA IF EXISTS ${upgrade.quotedSchema} CASCADE`);
  }
});

test("Pi execution records expose started state in the body and settle before return or throw", async () => {
  const driver = fromPgPool(db);
  const pgSchema = createPgSchema({ schema });
  await db.query(`ALTER TABLE ${toolExecutionsTable(pgSchema)} ADD CHECK (
    harness_id <> 'record-order' OR task_id <> 4 OR settled_at IS NULL)`);
  const pool = await createPostgresStoragePool(db, { schema, autoMigrate: false });
  const storage = await pool.open("record-order");
  const executions = new PiToolExecutions(driver, pgSchema, storage);
  try {
    for (const scenario of [
      { taskId: 2, shouldThrow: false, failsSettle: false },
      { taskId: 3, shouldThrow: true, failsSettle: false },
      { taskId: 4, shouldThrow: true, failsSettle: true },
    ]) {
      const { taskId, shouldThrow, failsSettle } = scenario;
      const api: Pick<ToolExecutionApi, "conversationId" | "taskId" | "callId" | "retainedOutput" | "diagnostic" | "details"> = {
        conversationId: ROOT_CONVERSATION_ID,
        taskId: taskId as TaskId,
        callId: "call-1",
        retainedOutput: () => ({ text: "streamed", truncated: false }),
        diagnostic() {},
        async details() {},
      };
      const failure = new Error("tool threw");
      const diagnostic = { severity: "info", message: "tool report" } as const;
      const result = { details: { status: "done" } };
      const tool = defineTool({
        name: "custom",
        description: "Test tool",
        parameters: obj({}),
        async execute(_args, call, context) {
          const started = await executions.read(api);
          assert.ok(started);
          assert.equal(started.policy, "requiresManualResolution");
          assert.equal(started.recovery_attempts, 0);
          assert.equal(started.idempotency_key, null);
          assert.equal(started.settled_at, null);
          assert.equal(started.outcome, null);
          call.diagnostic(diagnostic);
          await call.details({ status: "running" }, context);
          if (shouldThrow) throw failure;
          return result;
        },
      });
      const running = executions.execute(tool, {}, api as ToolExecutionApi, ctx);
      if (shouldThrow) await assert.rejects(running, (error) => error === failure);
      else assert.equal(await running, result);
      const settled = await executions.read(api);
      if (failsSettle) {
        assert.equal(settled?.settled_at, null);
        assert.equal(settled?.outcome, null);
        continue;
      }
      assert.ok(settled?.settled_at);
      assert.deepEqual(settled.outcome, {
        ...(shouldThrow ? { kind: "threw", message: failure.message } : { kind: "returned", result }),
        retainedOutput: { text: "streamed", truncated: false },
        details: { status: "running" },
        diagnostics: [diagnostic],
      });
    }
  } finally {
    try { await storage.close(ctx); }
    finally { await pool.close(); }
  }
});

test("a failed started-record commit prevents Pi from entering the tool body", { timeout: 30000 }, async () => {
  const table = toolExecutionsTable(createPgSchema({ schema }));
  await db.query(`ALTER TABLE ${table} ADD CHECK (harness_id <> 'started-write-failure')`);
  const actor = await launch("started-write-failure");
  try {
    const run = await actor.api("/submissions", { requestId: "write-failure", prompt: "hello" }, 202);
    await done(actor, run.submissionId);
    assert.ok(!actor.events.some((event) => event.event === "tool-started"));
    const history = await actor.api(`/submissions/${run.submissionId}/tools`);
    assert.equal(history.tools[0].isError, true);
    const records = await db.query(`SELECT task_id FROM ${table} WHERE harness_id = 'started-write-failure'`);
    assert.deepEqual(records.rows, []);
  } finally { await actor.stop(); }
});

test("Pi receives the original output on a missed settle and repairs the execution record at startup", { timeout: 30000 }, async () => {
  const table = toolExecutionsTable(createPgSchema({ schema }));
  await db.query(`ALTER TABLE ${table} ADD CONSTRAINT fixture_deny_settle
    CHECK (harness_id <> 'settled-write-failure' OR settled_at IS NULL)`);
  const actor = await launch("settled-write-failure");
  let id: number;
  try {
    const run = await actor.api("/submissions", { requestId: "settled-write-failure", prompt: "hello" }, 202);
    id = run.submissionId;
    assert.equal(answer(await done(actor, run.submissionId)), "length=5");
    const records = await db.query(`SELECT settled_at, outcome FROM ${table} WHERE harness_id = 'settled-write-failure'`);
    assert.deepEqual(records.rows, [{ settled_at: null, outcome: null }]);
  } finally { await actor.stop(); }
  await db.query(`ALTER TABLE ${table} DROP CONSTRAINT fixture_deny_settle`);
  await db.query(`INSERT INTO ${table} (harness_id, conversation_id, task_id, call_id, name, policy, arguments)
    SELECT harness_id, conversation_id, task_id + 1000000, 'pruned', name, policy, arguments FROM ${table}
    WHERE harness_id = 'settled-write-failure'`);
  const restarted = await launch("settled-write-failure");
  try {
    assert.equal(answer(await done(restarted, id)), "length=5");
    const read = async () => (await db.query(`SELECT settled_at, outcome, abandoned_at FROM ${table}
      WHERE harness_id = 'settled-write-failure' ORDER BY task_id`)).rows;
    const [repaired, pruned] = await read();
    assert.ok(repaired.settled_at instanceof Date);
    assert.equal(repaired.abandoned_at, null);
    assert.deepEqual(repaired.outcome.result.output, [{ type: "text", text: "length=5" }]);
    assert.ok(pruned.abandoned_at instanceof Date);
    assert.equal(pruned.settled_at, null);
    assert.equal(pruned.outcome, null);
    assert.equal(restarted.events.some((event) => event.event === "tool-started"), false);
    await restarted.api("/prepare-sleep", {});
    await restarted.api("/wake", {});
    assert.deepEqual(await read(), [repaired, pruned]);
  } finally { await restarted.stop(); }
});

test("Pi resumes with a Vela-settled outcome when the Pi result never committed", { timeout: 30000 }, async () => {
  const harnessId = "settled-before-pi";
  const actor = await launch(harnessId, "tool");
  let id: number;
  try {
    const run = await actor.api("/submissions", { requestId: harnessId, prompt: "hello" }, 202);
    id = run.submissionId;
    await eventually(async () => actor.events.find((event) => event.event === "tool-started"));
  } finally { await actor.stop(); }
  const result = { output: [{ type: "text", text: "committed-once" }] };
  const outcome = { kind: "returned", result, retainedOutput: { text: "", truncated: false }, diagnostics: [] };
  const { rowCount } = await db.query(`UPDATE ${toolExecutionsTable(createPgSchema({ schema }))}
    SET settled_at = NOW(), outcome = $1 WHERE harness_id = $2 AND settled_at IS NULL`, [outcome, harnessId]);
  assert.equal(rowCount, 1);
  const restarted = await launch(harnessId);
  try {
    assert.equal(answer(await done(restarted, id)), "committed-once");
    assert.equal(restarted.events.some((event) => event.event === "tool-started"), false);
  } finally { await restarted.stop(); }
});

test("HTTP guards, concurrent duplicate admission, isolation, sleep/reopen preserves history", { timeout: 30000 }, async () => {
  const a = await launch("actor-a");
  const b = await launch("actor-b");
  try {
    assert.equal((await fetch(a.base + "/health")).status, 401);
    await a.api("/submissions", { prompt: "missing request ID" }, 400);
    const submissions = await Promise.all(Array.from({ length: 8 }, () =>
      a.api("/submissions", { requestId: "same-request", prompt: "你好🙂" }, 202)));
    assert.equal(new Set(submissions.map((s) => s.submissionId)).size, 1);
    const id = submissions[0].submissionId;
    assert.equal(answer(await done(a, id)), "length=3");
    const other = await b.api("/submissions", { requestId: "same-request", prompt: "abcd" }, 202);
    assert.equal(answer(await done(b, other.submissionId)), "length=4");
    assert.equal(answer(await a.api(`/submissions/${id}`)), "length=3");
    await eventually(async () => {
      // After answer persistence, scheduler may still be retiring the run.
      const res = await fetch(a.base + "/prepare-sleep", {
        method: "POST", headers: { authorization: `Bearer ${token}` },
      });
      if (res.status === 409) return undefined;
      assert.equal(res.status, 200);
      return true;
    });
    await a.api("/submissions", { requestId: "while-asleep", prompt: "no" }, 503);
    const next = await a.api("/wake", {});
    assert.ok(next.epoch > a.ready.epoch);
    assert.equal(answer(await a.api(`/submissions/${id}`)), "length=3");
    const replay = await a.api("/submissions", { requestId: "same-request", prompt: "你好🙂" }, 202);
    assert.equal(replay.submissionId, id);
    const later = await a.api("/submissions", { requestId: "next-turn", prompt: "xyz" }, 202);
    assert.equal(answer(await done(a, later.submissionId)), "length=3");
  } finally { await a.stop(); await b.stop(); }
});

const mixedCaseIdentity = { tenantId: "tenant-1", agentId: "9AbCdEf0-1234-4567-8aBb-0123456789AB" };
const otherIdentity = { tenantId: "tenant-1", agentId: "9abcdef0-1234-4567-8abb-0123456789ac" };

function toolKey(tenantId: string, agentId: string, aggregateId: string, requestId: string, callId: string): string {
  return createHash("sha256").update(JSON.stringify([tenantId, agentId, aggregateId, requestId, callId])).digest("hex");
}

async function storedIdentities(harnessId: string) {
  const { rows } = await db.query(`SELECT d.key_value AS submission_id, r.content
    FROM "${schema}".documents d JOIN "${schema}".document_revisions r
      ON d.harness_id = r.harness_id AND d.id = r.document_id
    WHERE d.harness_id = $1 AND d.kind = 'vela.submission-identity'
    ORDER BY d.created_at`, [harnessId]);
  return rows.map(({ submission_id, content }) => ({
    submissionId: Number(submission_id),
    tenantId: JSON.parse(content.tenantIdJson),
    agentId: content.agentId,
  }));
}

test("Pi admits identity once and scopes tool keys for two Agents sharing a template", { timeout: 30000 }, async () => {
  const tenantId = ` ${"é".repeat(63)} `;
  const env = { VELA_TENANT_ID: tenantId, VELA_AGENT_ID: mixedCaseIdentity.agentId.toLowerCase(), VELA_DURABLE_PENDING: "1" };
  const a = await launch("identity-a", "", env);
  const b = await launch("identity-b", "", env);
  try {
    const request = { requestId: "shared", prompt: "hello", aggregateId: "team" };
    const aIdentity = { tenantId, agentId: mixedCaseIdentity.agentId };
    const bIdentity = { tenantId, agentId: otherIdentity.agentId };
    const first = await a.api("/submissions", { ...request, ...aIdentity,
      config: { revisionId: "rev-1", digest: "sha256:1" } }, 202);
    const second = await b.api("/submissions", { ...request, ...bIdentity }, 202);
    const firstRecord = await done(a, first.submissionId);
    await done(b, second.submissionId);
    assert.equal("tenantId" in firstRecord, false);
    assert.equal("agentId" in firstRecord, false);
    assert.deepEqual(firstRecord.config, { revisionId: "rev-1", digest: "sha256:1" });

    const firstTool = a.events.find((event) => event.event === "tool-started");
    const secondTool = b.events.find((event) => event.event === "tool-started");
    assert.ok(firstTool && secondTool);
    assert.equal(firstTool.callId, secondTool.callId);
    assert.equal(firstTool.idempotencyKey, toolKey(tenantId, aIdentity.agentId, "team", "shared", firstTool.callId));
    assert.equal(secondTool.idempotencyKey, toolKey(tenantId, bIdentity.agentId, "team", "shared", secondTool.callId));
    assert.notEqual(firstTool.idempotencyKey, secondTool.idempotencyKey);
    assert.deepEqual(a.identityWarnings(), []);

    const input = { idempotencyKey: "identity-input", kind: "message", payload: { text: "hello" } };
    for (const field of [{ tenantId }, { agentId: bIdentity.agentId }]) {
      await a.api(`/submissions/${first.submissionId}/input`, { ...input, ...field }, 400);
      await a.api(`/submissions/${first.submissionId}/input`, { ...input, payload: { ...input.payload, ...field } }, 400);
    }
    for (const identity of [bIdentity, { tenantId: null }, { agentId: "invalid" }]) {
      assert.deepEqual(await a.api("/submissions", { ...request, ...identity }, 202), first);
    }
    assert.deepEqual(a.identityWarnings(), []);
    assert.deepEqual(await storedIdentities("identity-a"), [{ submissionId: first.submissionId, ...aIdentity }]);

    const thirdIdentity = { tenantId: "tenant\0\ud800", agentId: bIdentity.agentId };
    const third = await b.api("/submissions", { ...request, requestId: "another", ...thirdIdentity }, 202);
    await done(b, third.submissionId);
    assert.equal(b.identityWarnings().length, 1);
    assert.deepEqual(await storedIdentities("identity-b"), [
      { submissionId: second.submissionId, ...bIdentity },
      { submissionId: third.submissionId, ...thirdIdentity },
    ]);
  } finally { await a.stop(); await b.stop(); }
});

test("Pi rejects invalid identities before creating a new submission", { timeout: 30000 }, async () => {
  const actor = await launch("identity-invalid");
  try {
    for (const identity of [
      { tenantId: "tenant-1" }, { agentId: otherIdentity.agentId },
      { ...otherIdentity, tenantId: null }, { ...otherIdentity, agentId: 123 },
      { ...otherIdentity, tenantId: "" }, { ...otherIdentity, tenantId: "\t\n\u00a0" },
      { ...otherIdentity, tenantId: "é".repeat(65) }, { ...otherIdentity, agentId: "" },
      { ...otherIdentity, agentId: "not-a-uuid" }, { ...otherIdentity, agentId: `${otherIdentity.agentId} ` },
    ]) {
      await actor.api("/submissions", { requestId: "invalid", prompt: "hello", ...identity }, 400);
    }
    const { rows } = await db.query(`SELECT id FROM "${schema}".submissions WHERE harness_id = $1`, ["identity-invalid"]);
    assert.deepEqual(rows, []);
    assert.deepEqual(await storedIdentities("identity-invalid"), []);
  } finally { await actor.stop(); }
});

const pricingJcs = '{"providers":{"example":{"text-v1":{"inputNanoUsdPerMillion":1,"outputNanoUsdPerMillion":2}}},"schemaVersion":1}';
const emptyPricingJcs = '{"providers":{},"schemaVersion":1}';
const pricingUnavailable = { error: "budget pricing snapshot unavailable" };

async function mountPricing(configDir: string, version: string, jcs: string,
  digest = `sha256:${createHash("sha256").update(jcs).digest("hex")}`,
) {
  const pricing = { version, digest };
  const path = join(configDir, "pricing", version, digest.replace(":", "-"), "table.json");
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, jcs);
  return { pricing, path };
}

async function storedPricing(harnessId: string) {
  const { rows } = await db.query<{ submission_id: string; content: StoredSubmissionPricing }>(`
    SELECT d.key_value AS submission_id, r.content
    FROM "${schema}".documents d JOIN "${schema}".document_revisions r
      ON d.harness_id = r.harness_id AND d.id = r.document_id
    WHERE d.harness_id = $1 AND d.kind = 'vela.submission-pricing'
  `, [harnessId]);
  return new Map(rows.map(({ submission_id, content }) => [Number(submission_id), content]));
}

async function admissionRowCounts(harnessId: string) {
  const tables = ["conversations", "submissions", "documents", "document_revisions", "entries", "tasks"];
  const counts = tables.map((table) =>
    `SELECT '${table}' AS table_name, count(*) FROM "${schema}"."${table}" WHERE harness_id = $1`);
  const { rows } = await db.query(counts.join(" UNION ALL ") + " ORDER BY table_name", [harnessId]);
  return rows;
}

test("Pi verify rejects config before admission and keeps readiness healthy", { timeout: 30000 }, async () => {
  const harnessId = "verify-config";
  const configDir = join(workspaceRoot, "verify-config");
  const actor = await launch(harnessId, "", {
    VELA_PI_CONFIG_REVISION: "verify", VELA_CONFIG_DIR: configDir, VELA_RUN_BUDGET_PRICING: "1",
  });
  try {
    const config = { revisionId: "rev-1", digest: EMPTY_CONFIG.digest };
    const request = { requestId: "first", prompt: "hello", aggregateId: "verify", config };
    const baseline = await admissionRowCounts(harnessId);
    assert.deepEqual(await actor.api("/submissions", { ...request, runBudget: {},
      config: { ...config, digest: "sha256:bad" },
    }, 400), { error: "invalid config" });
    assert.deepEqual(await actor.api("/submissions", request, 409), { error: "config mismatch" });
    const file = join(configDir, "revisions", EMPTY_CONFIG.digest.replace(":", "-"), "config.json");
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, EMPTY_CONFIG.bytes + "\n");
    assert.deepEqual(await actor.api("/submissions", request, 409), { error: "config mismatch" });
    const corrupt = "{";
    const corruptDigest = `sha256:${createHash("sha256").update(corrupt).digest("hex")}`;
    const corruptPath = join(configDir, "revisions", corruptDigest.replace(":", "-"), "config.json");
    await mkdir(dirname(corruptPath), { recursive: true });
    await writeFile(corruptPath, corrupt);
    assert.deepEqual(await actor.api("/submissions", { ...request,
      config: { ...config, digest: corruptDigest },
    }, 409), { error: "config mismatch" });
    assert.deepEqual(await admissionRowCounts(harnessId), baseline);
    assert.equal((await actor.api("/readyz")).state, "ready");
    assert.equal((await actor.api("/capabilities")).features.configRevision, "verify");

    await writeFile(file, EMPTY_CONFIG.bytes);
    const first = await actor.api("/submissions", request, 202);
    const alias = { ...config, revisionId: "../audit-only" };
    const second = await actor.api("/submissions", { ...request, requestId: "second", config: alias }, 202);
    assert.deepEqual((await done(actor, first.submissionId)).config, config);
    assert.deepEqual((await done(actor, second.submissionId)).config, alias);
    await unlink(file);
    await mkdir(file);
    assert.deepEqual(await actor.api("/submissions", request, 202), first);
    assert.deepEqual(await actor.api("/submissions", { ...request, config: null, runBudget: {} }, 202), first);
    assert.deepEqual(await actor.api("/submissions", { ...request, requestId: "unreadable" }, 409),
      { error: "config mismatch" });
  } finally { await actor.stop(); }
});

test("Pi opens no config file for malformed digests or duplicate requests", async (t) => {
  const configDir = join(workspaceRoot, "no-config-read");
  const runtime = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema,
    harnessId: "no-config-read", configVerificationDir: configDir });
  const open = fs.open;
  const reads: unknown[] = [];
  const spy = t.mock.method(fs, "open", (...args: Parameters<typeof open>) => {
    if (String(args[0]).startsWith(configDir)) reads.push(args[0]);
    return open(...args);
  });
  syncBuiltinESMExports();
  try {
    await runtime.open();
    await assert.rejects(runtime.submit("invalid", "hello", "default", {
      revisionId: "rev", digest: EMPTY_CONFIG.digest + "\n",
    }), { message: "invalid config", status: 400 });
    assert.deepEqual(reads, []);
    await assert.rejects(runtime.submit("missing", "hello", "default", {
      revisionId: "rev", digest: EMPTY_CONFIG.digest,
    }), { message: "config mismatch", status: 409 });
    assert.equal(reads.length, 1);

    const path = join(configDir, "revisions", EMPTY_CONFIG.digest.replace(":", "-"), "config.json");
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, EMPTY_CONFIG.bytes);
    const config = { revisionId: "rev", digest: EMPTY_CONFIG.digest };
    const [first, replay] = await Promise.all([
      runtime.submit("concurrent", "first", "default", config),
      runtime.submit("concurrent", "ignored", "default", null),
    ]);
    assert.deepEqual(replay, first);
    assert.deepEqual((await runtime.query(first.submissionId)).config, config);
    assert.equal(reads.length, 2);
  } finally {
    spy.mock.restore();
    syncBuiltinESMExports();
    await runtime.close();
  }
});

test("Pi pricing rejects invalid snapshots without writes or conversation allocation", { timeout: 30000 }, async () => {
  const harnessId = "pricing-rejected";
  const configDir = mkdtempSync(join(workspaceRoot, "pricing-rejected-"));
  const legacyRequest = { requestId: "legacy", prompt: "old run", aggregateId: "legacy-aggregate" };
  const legacy = await launch(harnessId, "", { VELA_RUN_BUDGET_PRICING: undefined });
  let admitted: { submissionId: number };
  try {
    admitted = await legacy.api("/submissions", legacyRequest, 202);
    await done(legacy, admitted.submissionId);
  } finally { await legacy.stop(); }
  // Simulate a conversation recorded before the reverse mapping was introduced.
  const removed = await db.query(`WITH removed AS (
      DELETE FROM "${schema}".documents WHERE harness_id = $1 AND kind = 'vela.conversation-aggregate'
      RETURNING id
    )
    DELETE FROM "${schema}".document_revisions WHERE harness_id = $1 AND document_id IN (SELECT id FROM removed)
  `, [harnessId]);
  assert.equal(removed.rowCount, 1);

  const actor = await launch(harnessId, "", { VELA_RUN_BUDGET_PRICING: "1", VELA_CONFIG_DIR: configDir });
  try {
    const valid = await mountPricing(configDir, "p-1", pricingJcs);
    const tampered = await mountPricing(configDir, "p-2", pricingJcs, valid.pricing.digest);
    await writeFile(tampered.path, pricingJcs.replace(":1,", ":3,"));
    const nonJcs = await mountPricing(configDir, "p-3", pricingJcs + "\n");
    const mismatched = await mountPricing(configDir, "p-4", emptyPricingJcs, valid.pricing.digest);
    const badSchema = await mountPricing(configDir, "p-5", '{"providers":{},"schemaVersion":2}');
    const oversized = await mountPricing(configDir, "p-6", " ".repeat(65_537));
    const unreadable = await mountPricing(configDir, "p-7", pricingJcs);
    await unlink(unreadable.path);
    await mkdir(unreadable.path);
    const before = await admissionRowCounts(harnessId);
    for (const [label, runBudget] of Object.entries({
      missing_ref: {},
      null_budget: null,
      wrong_version_format: { pricing: { ...valid.pricing, version: "../p-1" } },
      wrong_digest_format: { pricing: { ...valid.pricing, digest: "sha256:abc" } },
      missing_file: { pricing: { ...valid.pricing, version: "p-missing" } },
      tampered_byte: { pricing: tampered.pricing },
      non_jcs: { pricing: nonJcs.pricing },
      digest_mismatch: { pricing: mismatched.pricing },
      invalid_schema: { pricing: badSchema.pricing },
      too_large: { pricing: oversized.pricing },
      unreadable: { pricing: unreadable.pricing },
    })) {
      assert.deepEqual(await actor.api("/submissions", {
        requestId: label, prompt: "bad", aggregateId: "new-aggregate", runBudget,
      }, 400), pricingUnavailable, label);
      assert.deepEqual(await admissionRowCounts(harnessId), before, label);
    }
    assert.deepEqual(await actor.api("/submissions", {
      ...legacyRequest, requestId: "invalid-on-existing", runBudget: {},
    }, 400), pricingUnavailable);
    assert.deepEqual(await actor.api("/submissions", { ...legacyRequest, runBudget: null }, 202), admitted);
    assert.deepEqual(await admissionRowCounts(harnessId), before);
    assert.equal((await storedPricing(harnessId)).size, 0);
  } finally { await actor.stop(); }
});

test("Pi persists each pricing snapshot with admission and recovers without the mount", { timeout: 30000 }, async (t) => {
  const harnessId = "pricing-recovery";
  const configDir = mkdtempSync(join(workspaceRoot, "pricing-recovery-"));
  const mounted = await mountPricing(configDir, "p-1", pricingJcs);
  const empty = await mountPricing(configDir, "p-2", emptyPricingJcs);
  const overrides = { VELA_RUN_BUDGET_PRICING: "1", VELA_CONFIG_DIR: configDir };
  const request = { requestId: "priced", prompt: "recover", runBudget: { pricing: mounted.pricing } };
  const actor = await launch(harnessId, "model", overrides);
  let first: { submissionId: number };
  let second: { submissionId: number };
  let plain: { submissionId: number };
  const expectedSnapshot = (pricing: typeof mounted.pricing, bytes: string) => ({
    ...pricing, bytesBase64: Buffer.from(bytes).toString("base64"),
  });
  try {
    const { features } = await actor.api("/capabilities");
    assert.equal(Object.hasOwn(features, "runBudget"), false);
    first = await actor.api("/submissions", request, 202);
    const firstStored = await storedPricing(harnessId);
    assert.deepEqual(firstStored.get(first.submissionId), expectedSnapshot(mounted.pricing, pricingJcs));
    // The held run cannot settle and update its submission row before this read.
    const { rows } = await db.query(`SELECT s.xmin = r.xmin AS same_transaction
      FROM "${schema}".submissions s JOIN "${schema}".documents d
        ON d.harness_id = s.harness_id AND d.key_value = s.id::text
      JOIN "${schema}".document_revisions r ON r.harness_id = d.harness_id AND r.document_id = d.id
      WHERE s.harness_id = $1 AND s.id = $2 AND d.kind = 'vela.submission-pricing'`,
    [harnessId, first.submissionId]);
    assert.deepEqual(rows, [{ same_transaction: true }]);

    second = await actor.api("/submissions", {
      requestId: "empty-priced", aggregateId: "other", prompt: "empty", runBudget: { pricing: empty.pricing },
    }, 202);
    plain = await actor.api("/submissions", { requestId: "plain", prompt: "plain" }, 202);
    const before = await storedPricing(harnessId);
    assert.deepEqual(before, new Map([
      [first.submissionId, expectedSnapshot(mounted.pricing, pricingJcs)],
      [second.submissionId, expectedSnapshot(empty.pricing, emptyPricingJcs)],
    ]));
    const status = await actor.api(`/submissions/${first.submissionId}`);
    for (const field of ["pricing", "runBudget", "bytesBase64"]) assert.equal(Object.hasOwn(status, field), false);
    assert.ok(!JSON.stringify(status).includes(expectedSnapshot(mounted.pricing, pricingJcs).bytesBase64));
    await eventually(async () => actor.events.find((event) => event.event === "model-started"));
    await unlink(mounted.path);
    assert.deepEqual(await actor.api("/submissions", request, 202), first);
    assert.deepEqual(await actor.api("/submissions", { ...request, runBudget: { pricing: empty.pricing } }, 202), first);
    assert.deepEqual(await actor.api("/submissions", { ...request, requestId: "removed" }, 400), pricingUnavailable);
    assert.deepEqual(await storedPricing(harnessId), before);
    await unlink(empty.path);
  } finally { await actor.stop(); }

  const env: NodeJS.ProcessEnv = { ...process.env, VELA_WORKSPACE_ROOT: workspaceRoot };
  for (const name of MODEL_ENV) delete env[name];
  t.mock.property(process, "env", env);
  const runtime = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema,
    harnessId, runBudgetPricing: { configDir } });
  try {
    await runtime.open();
    assert.deepEqual(await runtime.submit(request.requestId, request.prompt, "default", undefined, {}, request.runBudget), first);
    const table = await runtime.pricingTable(first.submissionId);
    assert.deepEqual(table, JSON.parse(pricingJcs));
    assert.ok(table);
    assert.deepEqual(lookupPrice(table, "example", "text-v1"), {
      inputNanoUsdPerMillion: 1, outputNanoUsdPerMillion: 2, cachedInputNanoUsdPerMillion: 1,
    });
    assert.deepEqual(await runtime.pricingTable(second.submissionId), JSON.parse(emptyPricingJcs));
    assert.equal(await runtime.pricingTable(plain.submissionId), undefined);
    for (const [id, length] of [[first.submissionId, 7], [second.submissionId, 5], [plain.submissionId, 5]]) {
      const terminal = await eventually(async () => {
        const status = await runtime.query(id);
        assert.notEqual(status.status, "unanswered", JSON.stringify(status));
        return status.status === "done" ? status : undefined;
      });
      assert.equal(answer(terminal), `length=${length}`);
    }
  } finally { await runtime.close(); }
});

test("Pi concurrent priced retries admit one submission and preserve the winning snapshot", { timeout: 30000 }, async () => {
  const harnessId = "pricing-race";
  const configDir = mkdtempSync(join(workspaceRoot, "pricing-race-"));
  const a = await mountPricing(configDir, "p-1", pricingJcs);
  const b = await mountPricing(configDir, "p-22", emptyPricingJcs);
  const actor = await launch(harnessId, "", { VELA_RUN_BUDGET_PRICING: "1", VELA_CONFIG_DIR: configDir });
  try {
    const results = await Promise.all([a, b].map(({ pricing }) => actor.api("/submissions", {
      requestId: "concurrent", aggregateId: "new-aggregate", prompt: pricing.version, runBudget: { pricing },
    }, 202)));
    assert.deepEqual(results[0], results[1]);
    const { submissionId } = results[0];
    const { rows } = await db.query(`SELECT id FROM "${schema}".submissions WHERE harness_id = $1`, [harnessId]);
    assert.deepEqual(rows.map(({ id }) => Number(id)), [submissionId]);
    const snapshots = await storedPricing(harnessId);
    assert.equal(snapshots.size, 1);
    const persisted = snapshots.get(submissionId);
    assert.ok(persisted);
    const winner = persisted.version === a.pricing.version ? a : b;
    assert.deepEqual(persisted, {
      ...winner.pricing, bytesBase64: (await readFile(winner.path)).toString("base64"),
    });
    assert.equal(answer(await done(actor, submissionId)), `length=${winner.pricing.version.length}`);
  } finally { await actor.stop(); }
});

test("Pi with pricing off ignores runBudget and retains ordinary config and identity admission", { timeout: 30000 }, async () => {
  for (const [name, toggle] of [["default", undefined], ["off", "0"]] as const) {
    const harnessId = `pricing-${name}`;
    const actor = await launch(harnessId, "", { VELA_RUN_BUDGET_PRICING: toggle });
    try {
      const config = { revisionId: "pricing-off-config", digest: "sha256:example" };
      const request = { requestId: "ignored-budget", aggregateId: "regular", prompt: "unchanged",
        config, ...mixedCaseIdentity, runBudget: null };
      const admitted = await actor.api("/submissions", request, 202);
      const terminal = await done(actor, admitted.submissionId);
      assert.equal(answer(terminal), "length=9");
      assert.deepEqual(terminal.config, config);
      assert.deepEqual(await storedIdentities(harnessId), [{ submissionId: admitted.submissionId, ...mixedCaseIdentity }]);
      assert.equal((await storedPricing(harnessId)).size, 0);
      assert.deepEqual(await actor.api("/submissions", { ...request, runBudget: {} }, 202), admitted);
    } finally { await actor.stop(); }
  }
});

for (const { phase, suffix, identity, noEnv } of [
  { phase: "model", suffix: "" },
  { phase: "tool", suffix: "" },
  { phase: "tool", suffix: "-submission-identity", identity: mixedCaseIdentity },
  { phase: "tool", suffix: "-no-env", noEnv: true },
]) {
  test(`SIGKILL during ${phase}${suffix}: new process resumes without resubmit; request ID survives`, { timeout: 30000 }, async () => {
    const harnessId = `crash-${phase}${suffix}`;
    const request = { requestId: "crash-request", prompt: "restart", aggregateId: "team-crash", ...identity };
    const beforeEnv = noEnv || identity ? { VELA_AGENT_ID: " " } : {};
    const afterEnv = identity ? { VELA_AGENT_ID: "different-after-restart" } : beforeEnv;
    const table = toolExecutionsTable(createPgSchema({ schema }));
    const records = () => db.query(`SELECT task_id, arguments, call_id, idempotency_key, started_at, settled_at, outcome
      FROM ${table} WHERE harness_id = $1`, [harnessId]);
    const a = await launch(harnessId, phase, beforeEnv);
    const submitted = await a.api("/submissions", request, 202);
    const before = await eventually(async () => a.events.find((event) => event.event === `${phase}-started`));
    const beforeCrash = await records();
    if (phase === "tool") {
      assert.equal(beforeCrash.rowCount, 1);
      const started = beforeCrash.rows[0];
      if (!noEnv) assert.equal(started.call_id, before.callId);
      assert.equal(started.idempotency_key, before.idempotencyKey ?? null);
      assert.deepEqual(started.arguments, { text: "restart" });
      assert.equal(started.settled_at, null);
      assert.equal(started.outcome, null);
    } else {
      assert.equal(beforeCrash.rowCount, 0);
    }
    assert.deepEqual(await a.api("/submissions", { ...request, ...otherIdentity }, 202), submitted);
    await a.api("/prepare-sleep", {}, 409);
    await terminate(a.child, "SIGKILL");
    await eventually(async () => {
      const result = await db.query(
        `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = $1`,
        [harnessId],
      );
      return result.rows[0]?.expired ? true : undefined;
    });
    const b = await launch(harnessId, "", afterEnv);
    try {
      assert.ok(b.ready.epoch > a.ready.epoch);
      assert.equal(answer(await done(b, submitted.submissionId)), "length=7");
      const duplicate = await b.api("/submissions", request, 202);
      assert.equal(duplicate.submissionId, submitted.submissionId);
      const after = b.events.find((event) => event.event === "tool-started");
      assert.ok(after);
      const callId = noEnv ? beforeCrash.rows[0].call_id : after.callId;
      const expected = noEnv ? undefined : toolKey(identity?.tenantId ?? "tenant-1",
        identity?.agentId ?? "agent-1", request.aggregateId, request.requestId, callId);
      assert.equal(after.idempotencyKey, expected);
      const history = await b.api(`/submissions/${submitted.submissionId}/tools`);
      assert.equal(history.tools[0].callId, callId);
      const afterCrash = await records();
      assert.equal(afterCrash.rowCount, 1);
      const settled = afterCrash.rows[0];
      assert.equal(settled.idempotency_key, expected ?? null);
      assert.deepEqual(await storedIdentities(harnessId), identity ? [{ submissionId: submitted.submissionId, ...identity }] : []);
      assert.ok(settled.settled_at instanceof Date);
      assert.deepEqual(settled.outcome.result.output, [{ type: "text", text: "length=7" }]);
      if (phase === "tool") {
        if (!noEnv) assert.equal(after.callId, before.callId);
        assert.equal(after.idempotencyKey, before.idempotencyKey);
        assert.equal(settled.task_id, beforeCrash.rows[0].task_id);
        assert.deepEqual(settled.started_at, beforeCrash.rows[0].started_at);
      }
    } finally { await b.stop(); }
  });
}

test("Pi reuses the submission key and execution record when a parked tool wakes", { timeout: 30000 }, async (t) => {
  const original = PiToolExecutions.prototype.execute;
  const observed: ReturnType<typeof currentToolContext>[] = [];
  // Make the deterministic tool wait on a durable signal after entering its tracked body.
  t.mock.method(PiToolExecutions.prototype, "execute", function (
    this: PiToolExecutions, ...[tool, args, api, context, invocation]: Parameters<typeof original>
  ) {
    return original.call(this, {
      ...tool,
      async execute(callArgs, call, ctx) {
        observed.push(currentToolContext());
        if (await call.readSignal(PendingInputSignal, PENDING_SIGNAL_KEY_RESOLUTION, ctx)) {
          return tool.execute(callArgs, call, ctx);
        }
        return {
          kind: "sleep",
          signals: [PendingInputSignal.key(PENDING_SIGNAL_KEY_RESOLUTION)],
          checkpoint: { phase: "parked", kind: "event" },
        };
      },
    }, args, api, context, invocation);
  });
  const env: NodeJS.ProcessEnv = { ...process.env, VELA_WORKSPACE_ROOT: workspaceRoot };
  for (const name of MODEL_ENV) delete env[name];
  t.mock.property(process, "env", env);
  const harnessId = "parked-execution-identity";
  const runtime = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema,
    harnessId, durablePending: true });
  const table = toolExecutionsTable(createPgSchema({ schema }));
  const readRecord = async () => {
    const { rows } = await db.query(`SELECT task_id, started_at, settled_at, idempotency_key FROM ${table}
      WHERE harness_id = $1`, [harnessId]);
    assert.equal(rows.length, 1);
    return rows[0];
  };
  try {
    await runtime.open();
    const { submissionId } = await runtime.submit("park-request", "park", "default", undefined, mixedCaseIdentity);
    const pending = await eventually(async () => {
      const status = await runtime.query(submissionId);
      const pending = status.pendingInputs as { id: string }[] | undefined;
      return status.state === "interrupted" ? pending?.[0] : undefined;
    });
    assert.ok(observed[0]);
    const key = toolKey(mixedCaseIdentity.tenantId, mixedCaseIdentity.agentId, "default", "park-request", observed[0].callId);
    const before = await readRecord();
    assert.equal(before.idempotency_key, key);
    assert.equal(before.settled_at, null);
    assert.equal((await runtime.prepareSleep()).state, "sleeping");
    await runtime.open();
    await runtime.input(submissionId, { idempotencyKey: "wake", kind: "result", target: pending.id,
      payload: { output: "ready" } });
    await eventually(async () => (await runtime.query(submissionId)).status === "done" ? true : undefined);
    assert.ok(observed.length >= 2);
    for (const invocation of observed) assert.deepEqual(invocation, { callId: observed[0].callId, idempotencyKey: key });
    const { settled_at, ...after } = await readRecord();
    assert.ok(settled_at instanceof Date);
    assert.deepEqual(after, { task_id: before.task_id, started_at: before.started_at, idempotency_key: key });
  } finally { await runtime.close(); }
});

test("Pi input returns 409 if a pending task disappears after lookup with a tombstone", async (t) => {
  const env: NodeJS.ProcessEnv = { ...process.env, VELA_WORKSPACE_ROOT: workspaceRoot };
  for (const name of MODEL_ENV) delete env[name];
  t.mock.property(process, "env", env);
  const runtime = new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema,
    harnessId: "pending-input-expiry-race", durablePending: true, approvalTools: ["echo"] });
  try {
    await runtime.open();
    const { submissionId } = await runtime.submit("approval-request", "park");
    const pending = await eventually(async () =>
      ((await runtime.query(submissionId)).pendingInputs as PendingInput[] | undefined)?.[0]);
    const { harness } = runtime as unknown as { harness: Harness };
    const commit = harness.commit.bind(harness);
    const race = t.mock.method(harness, "commit", async (deliver: (tx: Tx) => Promise<unknown>) => {
      // The input has already seen the pending. Its signal now loses to expiry and task removal.
      await commit(async (tx) => {
        const tombstones = await tx.doc(PendingTombstoneDoc, String(submissionId), null);
        tombstones.entries[pending.id] = pending.kind;
      }, ctx);
      return commit(async (tx) => {
        t.mock.method(tx, "signal", async (taskId: TaskId) => {
          assert.equal(pending.id, `pi_${taskId}`);
          return "not_found" as const;
        }, { times: 1 });
        return deliver(tx);
      }, ctx);
    }, { times: 1 });
    await assert.rejects(runtime.input(submissionId, {
      idempotencyKey: "late", target: pending.id, kind: "approve", payload: {},
    }), { status: 409, message: "input already resolved" });
    assert.equal(race.mock.callCount(), 1);
  } finally { await runtime.close(); }
});

test("SIGTERM during a tool releases the lease; another process recovers queued turns", { timeout: 30000 }, async () => {
  const a = await launch("graceful-recovery", "tool");
  const first = await a.api("/submissions", { requestId: "first", prompt: "aa" }, 202);
  await eventually(async () => a.events.find((event) => event.event === "tool-started"));
  const second = await a.api("/submissions", { requestId: "second", prompt: "bbbbb" }, 202);
  assert.notEqual(first.submissionId, second.submissionId);
  await a.stop();
  assert.equal(a.child.exitCode, 0);
  const lease = await db.query(`SELECT owner_id FROM "${schema}".durable_leases WHERE harness_id = 'graceful-recovery'`);
  assert.equal(lease.rows[0].owner_id, "");
  const b = await launch("graceful-recovery");
  try {
    assert.equal(answer(await done(b, first.submissionId)), "length=2");
    assert.equal(answer(await done(b, second.submissionId)), "length=5");
  } finally { await b.stop(); }
});

test("frozen old process cannot write or release its replacement's lease", { timeout: 30000 }, async () => {
  const a = await launch("freeze-takeover", "model");
  let b: Awaited<ReturnType<typeof launch>> | undefined;
  try {
    const submitted = await a.api("/submissions", { requestId: "before-freeze", prompt: "abc" }, 202);
    await eventually(async () => a.events.find((event) => event.event === "model-started"));
    a.child.kill("SIGSTOP");
    await eventually(async () => {
      const lease = await db.query(
        `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = 'freeze-takeover'`,
      );
      return lease.rows[0]?.expired ? true : undefined;
    });
    b = await launch("freeze-takeover");
    assert.equal(answer(await done(b, submitted.submissionId)), "length=3");
    a.child.kill("SIGCONT");
    await a.api("/submissions", { requestId: "stale-write", prompt: "must-not-write" }, 503);
    await a.stop();
    const next = await b.api("/submissions", { requestId: "new-owner", prompt: "abcd" }, 202);
    assert.equal(answer(await done(b, next.submissionId)), "length=4");
  } finally {
    a.child.kill("SIGCONT");
    await a.stop();
    await b?.stop();
  }
});

test("real PG fencing: exclusion, 1→2→3, stale commit/close, shared pool remains usable", async () => {
  const pool = await createPostgresStoragePool(LOCAL_DATABASE, {
    schema, autoMigrate: false, leaseRenewIntervalMs: 0, leaseDurationMs: 60000,
  });
  const opened: Awaited<ReturnType<typeof pool.open>>[] = [];
  const open = async () => {
    const s = await pool.open("aba"); opened.push(s); return s;
  };
  try {
    const a = await open();
    await assert.rejects(pool.open("aba"), PostgresStorageLocked);
    await db.query(`UPDATE "${schema}".durable_leases SET expires_at = CLOCK_TIMESTAMP() - INTERVAL '1 second' WHERE harness_id = 'aba'`);
    const b = await open();
    await b.close(ctx);
    const c = await open();
    assert.deepEqual([a.fencingToken, b.fencingToken, c.fencingToken], [1, 2, 3]);
    await assert.rejects(a.commit([[{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }]], () => {}, ctx),
      PostgresStorageLeaseLostError);
    await a.close(ctx);
    const lease = await db.query(`SELECT fencing_token, owner_id FROM "${schema}".durable_leases WHERE harness_id = 'aba'`);
    assert.equal(Number(lease.rows[0].fencing_token), 3);
    assert.ok(lease.rows[0].owner_id);
    await c.commit([[{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }]], () => {}, ctx);
    assert.ok(await c.conversation(ROOT_CONVERSATION_ID, ctx));
  } finally {
    for (const s of opened) await s.close(ctx);
    await pool.close();
  }
});

test("real PG owner fencing rejects old owner even if generation is reset by deletion", async () => {
  const pool = await createPostgresStoragePool(LOCAL_DATABASE, {
    schema, autoMigrate: false, leaseRenewIntervalMs: 0,
  });
  const a = await pool.open("generation-reset");
  let b: typeof a | undefined;
  try {
    // Fault injection in this test's isolated schema only.
    await db.query(`DELETE FROM "${schema}".durable_leases WHERE harness_id = 'generation-reset'`);
    b = await pool.open("generation-reset");
    assert.equal(a.fencingToken, b.fencingToken);
    await assert.rejects(a.commit([[{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }]], () => {}, ctx),
      PostgresStorageLeaseLostError);
    await a.close(ctx);
    await b.commit([[{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }]], () => {}, ctx);
  } finally { await a.close(ctx); await b?.close(ctx); await pool.close(); }
});

async function submissionRows(harnessId: string, ...ids: number[]) {
  const result = await db.query(
    `SELECT id, conversation_id FROM "${schema}".submissions WHERE harness_id = $1 AND id = ANY($2::bigint[])`,
    [harnessId, ids],
  );
  return new Map(result.rows.map((row) => [Number(row.id), Number(row.conversation_id)]));
}

async function conversationText(harnessId: string, conversationId: number) {
  const result = await db.query(
    `SELECT record FROM "${schema}".entries WHERE harness_id = $1 AND conversation_id = $2 ORDER BY id`,
    [harnessId, conversationId],
  );
  return result.rows.map((row) => {
    const messages = Array.isArray(row.record?.model) ? row.record.model : [];
    return messages.map((message: any) => typeof message.content === "string"
      ? message.content
      : Array.isArray(message.content)
        ? message.content.map((item: any) => item.text ?? "").join("")
        : "").join("");
  }).join("\n");
}

test("aggregateId: default uses root; other values isolate conversations and share history", { timeout: 30000 }, async () => {
  const harnessId = "aggregate-isolation";
  const actor = await launch(harnessId);
  try {
    for (const [index, aggregateId] of ["Bad", "", "-bad", "bad-", "a_b", "a.b", "a/b", "a".repeat(64), 123, null].entries()) {
      const result = await actor.api("/submissions", {
        requestId: `invalid-${index}`, prompt: "x", aggregateId,
      }, 400);
      assert.match(result.error, /aggregateId/);
    }

    const rootImplicit = await actor.api("/submissions", { requestId: "root-implicit", prompt: "aa" }, 202);
    const rootExplicit = await actor.api("/submissions", {
      requestId: "root-explicit", prompt: "bbbbb", aggregateId: "default",
    }, 202);
    assert.equal(answer(await done(actor, rootImplicit.submissionId)), "length=2");
    assert.equal(answer(await done(actor, rootExplicit.submissionId)), "length=5");
    const rootRows = await submissionRows(harnessId, rootImplicit.submissionId, rootExplicit.submissionId);
    assert.deepEqual([...rootRows.values()], [Number(ROOT_CONVERSATION_ID), Number(ROOT_CONVERSATION_ID)]);

    const alphaFirst = await actor.api("/submissions", {
      requestId: "alpha-1", prompt: "alpha-one", aggregateId: "alpha",
    }, 202);
    assert.equal(answer(await done(actor, alphaFirst.submissionId)), "length=9");
    const alphaSecond = await actor.api("/submissions", {
      requestId: "alpha-2", prompt: "alpha-two", aggregateId: "alpha",
    }, 202);
    assert.equal(answer(await done(actor, alphaSecond.submissionId)), "length=9");
    const alphaRows = await submissionRows(harnessId, alphaFirst.submissionId, alphaSecond.submissionId);
    const [alphaFirstConv, alphaSecondConv] = [...alphaRows.values()];
    assert.equal(alphaFirstConv, alphaSecondConv);
    assert.notEqual(alphaFirstConv, Number(ROOT_CONVERSATION_ID));

    const gammaRequests = await Promise.all(Array.from({ length: 6 }, (_, index) =>
      actor.api("/submissions", { requestId: `gamma-${index}`, prompt: "g", aggregateId: "gamma" }, 202)));
    for (const request of gammaRequests) await done(actor, request.submissionId);
    const gammaRows = await submissionRows(harnessId, ...gammaRequests.map((item) => item.submissionId));
    assert.equal(new Set(gammaRows.values()).size, 1);
    const gammaConv = [...gammaRows.values()][0];
    assert.notEqual(gammaConv, Number(ROOT_CONVERSATION_ID));
    assert.notEqual(gammaConv, alphaFirstConv);

    const beta = await actor.api("/submissions", {
      requestId: "beta-1", prompt: "beta-one", aggregateId: "beta",
    }, 202);
    assert.equal(answer(await done(actor, beta.submissionId)), "length=8");
    const betaConv = (await submissionRows(harnessId, beta.submissionId)).get(beta.submissionId)!;
    assert.notEqual(betaConv, alphaFirstConv);
    assert.notEqual(betaConv, gammaConv);
    assert.notEqual(betaConv, Number(ROOT_CONVERSATION_ID));

    const alphaText = await conversationText(harnessId, alphaFirstConv);
    assert.match(alphaText, /alpha-one/);
    assert.match(alphaText, /alpha-two/);
    assert.doesNotMatch(alphaText, /beta-one/);
    const betaText = await conversationText(harnessId, betaConv);
    assert.match(betaText, /beta-one/);
    assert.doesNotMatch(betaText, /alpha-one|alpha-two/);

    const long63 = `a${"b".repeat(61)}c`;
    const longRequest = await actor.api("/submissions", {
      requestId: "long-label", prompt: "ccc", aggregateId: long63,
    }, 202);
    assert.equal(answer(await done(actor, longRequest.submissionId)), "length=3");

    const duplicate = await Promise.all(Array.from({ length: 4 }, () =>
      actor.api("/submissions", { requestId: "alpha-dup", prompt: "dup", aggregateId: "alpha" }, 202)));
    assert.equal(new Set(duplicate.map((item) => item.submissionId)).size, 1);
    assert.equal(
      (await submissionRows(harnessId, duplicate[0].submissionId)).get(duplicate[0].submissionId),
      alphaFirstConv,
    );
  } finally { await actor.stop(); }
});

test("reverse aggregate mapping persists across a runtime rebuild and fails closed", { timeout: 30000 }, async () => {
  // In-process AgentRuntime reads the model from process.env; force the
  // deterministic provider and a sandboxed workspace like `launch` does.
  const savedEnv: Record<string, string | undefined> = {};
  const savedWorkspaceRoot = process.env.VELA_WORKSPACE_ROOT;
  for (const name of MODEL_ENV) { savedEnv[name] = process.env[name]; delete process.env[name]; }
  process.env.VELA_WORKSPACE_ROOT = workspaceRoot;
  const harnessId = "reverse-aggregate-mapping";
  const make = () => new AgentRuntime({ connection: { connectionString: LOCAL_DATABASE }, schema, harnessId });
  try {
    const a = make();
    await a.open();
    const submitted = await a.submit("reverse-1", "hello", "team-a");
    const rows = await db.query(
      `SELECT conversation_id FROM "${schema}".submissions WHERE harness_id = $1 AND id = $2`,
      [harnessId, submitted.submissionId],
    );
    const conversationId = Number(rows.rows[0].conversation_id);
    assert.notEqual(conversationId, Number(ROOT_CONVERSATION_ID));
    // The durable reverse mapping is available immediately (in-memory or persisted).
    assert.equal(await a.resolveAggregate(conversationId), "team-a");
    await eventually(async () => {
      const record = await a.query(submitted.submissionId);
      return record.status === "done" ? record : undefined;
    });
    await a.close();

    // Rebuild the runtime (Actor wake / process restart): the in-memory cache
    // is empty, so resolution must come from the persisted reverse mapping.
    const b = make();
    await b.open();
    try {
      assert.equal(await b.resolveAggregate(conversationId), "team-a");
      assert.equal(await b.resolveAggregate(Number(ROOT_CONVERSATION_ID)), "default");
      await assert.rejects(() => b.resolveAggregate(999999999), /no submission aggregate mapping/);
    } finally {
      await b.close();
    }
  } finally {
    for (const name of MODEL_ENV) {
      if (savedEnv[name] === undefined) delete process.env[name];
      else process.env[name] = savedEnv[name];
    }
    if (savedWorkspaceRoot === undefined) delete process.env.VELA_WORKSPACE_ROOT;
    else process.env.VELA_WORKSPACE_ROOT = savedWorkspaceRoot;
  }
});

test("aggregateId conversation mapping survives a hard restart", { timeout: 30000 }, async () => {
  const harnessId = "aggregate-restart";
  const first = await launch(harnessId);
  let before: number;
  try {
    const submitted = await first.api("/submissions", {
      requestId: "before-restart", prompt: "first-prompt", aggregateId: "sticky",
    }, 202);
    assert.equal(answer(await done(first, submitted.submissionId)), "length=12");
    before = (await submissionRows(harnessId, submitted.submissionId)).get(submitted.submissionId)!;
    assert.notEqual(before, Number(ROOT_CONVERSATION_ID));
    await terminate(first.child, "SIGKILL");
    await eventually(async () => {
      const result = await db.query(
        `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = $1`,
        [harnessId],
      );
      return result.rows[0]?.expired ? true : undefined;
    });
  } finally { await first.stop(); }

  const second = await launch(harnessId);
  try {
    assert.ok(second.ready.epoch > first.ready.epoch);
    const submitted = await second.api("/submissions", {
      requestId: "after-restart", prompt: "second-prompt", aggregateId: "sticky",
    }, 202);
    assert.equal(answer(await done(second, submitted.submissionId)), "length=13");
    const after = (await submissionRows(harnessId, submitted.submissionId)).get(submitted.submissionId)!;
    assert.equal(after, before);
    const text = await conversationText(harnessId, before);
    assert.match(text, /first-prompt/);
    assert.match(text, /second-prompt/);

    const fresh = await second.api("/submissions", {
      requestId: "after-restart-fresh", prompt: "fresh", aggregateId: "fresh",
    }, 202);
    assert.equal(answer(await done(second, fresh.submissionId)), "length=5");
    const freshConv = (await submissionRows(harnessId, fresh.submissionId)).get(fresh.submissionId)!;
    assert.notEqual(freshConv, before);
    assert.notEqual(freshConv, Number(ROOT_CONVERSATION_ID));
  } finally { await second.stop(); }
});


async function* sseFrames(response: Response) {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let boundary: number;
      while ((boundary = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        let event = "";
        let data = "";
        for (const line of block.split("\n")) {
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) data += line.slice(5).trim();
        }
        if (event && data) yield { event, data };
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
}

test("progress stream: auth required and unknown submission returns 404", { timeout: 30000 }, async () => {
  const actor = await launch("stream-404");
  try {
    const unauthorized = await fetch(actor.base + "/submissions/999999/stream");
    assert.equal(unauthorized.status, 401);
    const missing = await fetch(actor.base + "/submissions/999999/stream", {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(10000),
    });
    assert.equal(missing.status, 404);
    assert.deepEqual(await missing.json(), { error: "Unknown submission" });
  } finally { await actor.stop(); }
});

test("progress stream: running tool reports elapsedMs, waiting is empty, disconnect cleans up", { timeout: 30000 }, async () => {
  const actor = await launch("stream-hold", "tool");
  try {
    const first = await actor.api("/submissions", { requestId: "stream-hold-1", prompt: "你好🙂" }, 202);
    const controller = new AbortController();
    const response = await fetch(`${actor.base}/submissions/${first.submissionId}/stream`, {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(15000)]),
    });
    assert.equal(response.status, 200);
    assert.match(response.headers.get("content-type") ?? "", /text\/event-stream/);
    assert.equal(response.headers.get("cache-control"), "no-cache");
    const frames: any[] = [];
    for await (const frame of sseFrames(response)) {
      assert.equal(frame.event, "progress");
      const snapshot = JSON.parse(frame.data);
      frames.push(snapshot);
      assert.equal(snapshot.submissionId, first.submissionId);
      assert.ok(["running", "waiting"].includes(snapshot.state));
      assert.equal(typeof snapshot.updatedAt, "string");
      assert.ok(!Number.isNaN(Date.parse(snapshot.updatedAt)));
      const tool = snapshot.tools.find((item: any) => item.name === "echo");
      if (snapshot.state === "running" && tool?.status === "running") {
        assert.equal(typeof tool.elapsedMs, "number");
        assert.ok(tool.elapsedMs >= 0);
        // The additive arguments are mapped from the generation's tool calls by call id. A single-shot
        // provider has already cleared the partial message by the time the tool runs, so they may be absent;
        // when present they must be the model's arguments.
        if (tool.arguments !== undefined) assert.deepEqual(tool.arguments, { text: "你好🙂" });
        for (const key of Object.keys(tool)) {
          assert.ok(
            [
              "callId", "name", "status", "output", "droppedBytes", "droppedLines", "elapsedMs",
              "arguments", "details", "diagnostics",
            ].includes(key),
            `unexpected tool field ${key}`,
          );
        }
        break;
      }
    }
    controller.abort();
    assert.ok(frames.length >= 1);
    for (let index = 1; index < frames.length; index++) {
      assert.ok(frames[index].seq > frames[index - 1].seq, JSON.stringify(frames.map((item) => item.seq)));
    }
    assert.equal(frames[0].seq, 1);
    assert.ok(frames.some((snapshot) => snapshot.state === "running"
      && snapshot.tools.some((tool: any) => tool.name === "echo" && tool.status === "running")));

    const health = await actor.api("/health");
    assert.equal(health.state, "ready");

    const second = await actor.api("/submissions", { requestId: "stream-hold-2", prompt: "queued" }, 202);
    assert.notEqual(second.submissionId, first.submissionId);
    const waitingResponse = await fetch(`${actor.base}/submissions/${second.submissionId}/stream`, {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(10000),
    });
    assert.equal(waitingResponse.status, 200);
    for await (const frame of sseFrames(waitingResponse)) {
      const snapshot = JSON.parse(frame.data);
      assert.equal(snapshot.seq, 1);
      assert.equal(snapshot.submissionId, second.submissionId);
      assert.equal(snapshot.state, "waiting");
      assert.equal(snapshot.thinking, "");
      assert.equal(snapshot.text, "");
      assert.deepEqual(snapshot.tools, []);
      break;
    }
  } finally { await actor.stop(); }
});

test("progress stream: emits snapshots and closes after submission completes", { timeout: 30000 }, async () => {
  const actor = await launch("stream-done");
  try {
    const submitted = await actor.api("/submissions", { requestId: "stream-done-1", prompt: "abcd" }, 202);
    const response = await fetch(`${actor.base}/submissions/${submitted.submissionId}/stream`, {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(15000),
    });
    assert.equal(response.status, 200);
    const frames: any[] = [];
    for await (const frame of sseFrames(response)) {
      assert.equal(frame.event, "progress");
      const snapshot = JSON.parse(frame.data);
      frames.push(snapshot);
      assert.equal(snapshot.submissionId, submitted.submissionId);
      assert.deepEqual(
        Object.keys(snapshot).sort(),
        ["seq", "state", "submissionId", "text", "thinking", "tools", "updatedAt"],
      );
      assert.ok(["running", "waiting"].includes(snapshot.state));
      assert.ok(Array.isArray(snapshot.tools));
    }
    assert.ok(frames.length >= 1);
    for (let index = 1; index < frames.length; index++) {
      assert.ok(frames[index].seq > frames[index - 1].seq);
    }
    assert.equal(frames[0].seq, 1);
    // The stream ends once the submission completes; after the followed run
    // finishes no trailing "waiting" snapshot is emitted.
    assert.ok(frames.every((frame) => frame.state === "running"));
    assert.deepEqual(frames.at(-1).tools, []);
    const record = await done(actor, submitted.submissionId);
    assert.equal(answer(record), "length=4");
  } finally { await actor.stop(); }
});
