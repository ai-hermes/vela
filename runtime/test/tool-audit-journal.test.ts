import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { createNodePgDriver, createPgSchema } from "pi-durable-pg";
import { databaseConfig } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { memoryToolAuditStore, postgresToolAuditStore, ToolAuditJournal } from "../src/tool-audit-journal.js";

const token = "tool-audit-fixture-token";
const route = "/submissions/1/tool-audit";
const done = { name: "bash", status: "done", isError: false, endedAt: 1 } as const;
test("HTTP journal recovers unconfirmed entries, capacity gaps and the durable failure count", { timeout: 30000 }, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "vela-audit-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const adapter = join(dir, "adapter.mjs");
  await writeFile(adapter, `
    import { fileToolAuditStore, ToolAuditJournal } from ${JSON.stringify(new URL("../dist/tool-audit-journal.js", import.meta.url).href)};
    export function createOpenAIHarnessAdapter({ harnessId, env }) {
      const journal = new ToolAuditJournal(fileToolAuditStore(env.VELA_STATE_DIR, harnessId), env);
      const health = () => ({ harnessId, state: "ready" });
      return { harnessId, health, open: async () => { await journal.page(1, 0n, 50); return health(); },
        close() {}, ready() {}, toolCalls() {}, progress() {}, prepareSleep() {}, wake() {},
        capabilities() { return { features: {} }; },
        status(id) { if (id <= 2) return { submissionId: id, status: "placed" }; },
        async submit({ prompt }) {
          if (prompt === "finalize") await journal.finalize(1);
          else await journal.settle(1, prompt, { ...${JSON.stringify(done)}, arguments: { secret: "excluded" } });
          return { submissionId: 1, status: "placed" };
        },
      };
    }
  `);
  async function launch(fault?: string) {
    const child = spawn(process.execPath, ["dist/server.js"], {
      cwd: new URL("..", import.meta.url), stdio: ["ignore", "pipe", "inherit"],
      env: { PATH: process.env.PATH, VELA_API_TOKEN: token, VELA_HARNESS_ID: "audit-test", VELA_PORT: "0",
        VELA_HARNESS_ADAPTER: "openai-agents", VELA_OPENAI_ADAPTER_MODULE: adapter, VELA_STATE_DIR: dir,
        VELA_TEST_AUDIT_JOURNAL_CAP: "1", VELA_TEST_AUDIT_FAULT: fault },
    });
    const exited = once(child, "exit");
    async function stop() { child.kill("SIGTERM"); await exited; }
    t.after(stop);
    const lines = createInterface({ input: child.stdout });
    for await (const line of lines) {
      if (!line.startsWith('{"event":"listening"')) continue;
      const base = `http://127.0.0.1:${JSON.parse(line).address.port}`;
      const request = async (path: string, expected: number, body?: unknown, auth = true) => {
        const res = await fetch(base + path, { method: body === undefined ? "GET" : "POST",
          headers: auth ? { authorization: `Bearer ${token}` } : {}, signal: AbortSignal.timeout(5000),
          body: body === undefined ? undefined : JSON.stringify(body) });
        const result = await res.json();
        assert.equal(res.status, expected, JSON.stringify(result));
        return result;
      };
      return { request, stop, exited, submit: (prompt: string, status = 202) => request("/submissions", status, { prompt, requestId: prompt }) };
    }
    throw new Error("Fixture exited before listening");
  }

  let actor = await launch("fail_next_write");
  await actor.request(route, 401, undefined, false);
  await actor.request(route + "/ack", 401, {}, false);
  await actor.submit("first", 503);
  const empty = await actor.request(route, 200);
  assert.deepEqual([empty.highWatermark, empty.writeFailures], ["0", "1"]);
  await actor.submit("first");
  await actor.submit("second");
  const page = await actor.request(route + "?limit=1", 200);
  const { journalId, highWatermark } = page;
  assert.equal(journalId, empty.journalId);
  assert.deepEqual(page.events, [{ seq: "1", callId: page.events[0].callId, name: "bash", endedAt: 1, status: "done", result: "success" }]);
  assert.deepEqual([highWatermark, page.finalSeq, page.capacity, page.retained, page.droppedSinceSeq, page.droppedCount],
    ["2", null, "1", "1", "2", "1"]);
  await actor.stop();

  actor = await launch("crash_before_failure_flush");
  await assert.rejects(actor.submit("third"));
  assert.deepEqual(await actor.exited, [1, null]);
  actor = await launch();
  const { request } = actor;
  assert.deepEqual(await request(route + "?limit=1", 200), page);
  assert.equal((await request("/capabilities", 200)).features.toolAuditJournal, undefined);
  for (const path of [route + "?after=3", route + "/ack"]) {
    assert.deepEqual(await request(path, 409, path.endsWith("/ack") ? { journalId, through: "3" } : undefined),
      { error: "tool audit sequence exceeds high watermark", journalId, highWatermark });
  }
  const other = await request("/submissions/2/tool-audit", 200);
  assert.deepEqual(await request(route + "/ack", 409, { journalId: other.journalId, through: "0" }),
    { error: "tool audit journal mismatch", journalId });
  await request(route + "/ack", 400, { journalId, through: 2 });
  await request("/submissions/3/tool-audit", 404);
  for (const through of ["2", "2", "1"]) {
    assert.deepEqual(await request(route + "/ack", 200, { journalId, through }), { ackedThrough: "2" });
  }
  assert.deepEqual(await request(route, 409), { error: "tool audit cursor was compacted" });
  await actor.submit("second");
  await actor.submit("third");
  await actor.submit("finalize");
  const tail = await request(route + "?after=2", 200);
  assert.deepEqual([tail.events.map((event: { seq: string }) => event.seq), tail.finalSeq, tail.writeFailures], [["3"], "3", "1"]);
});

test("memory journal filters unsettled and out-of-scope calls and preserves a readable prefix", async () => {
  const store = memoryToolAuditStore();
  const journal = new ToolAuditJournal(store);
  for (const status of ["pending", "running", "sleeping", "waiting", "interrupted", "unavailable"] as const) {
    await journal.settle(1, status, { ...done, status });
  }
  await journal.settle(1, "mcp", { ...done, name: "mcp_example" });
  assert.equal((await journal.page(1, 0n, 1)).highWatermark, "0");
  await journal.settle(1, "interrupted", { ...done, status: "interrupted" }, true);
  await journal.settle(1, "denied", { ...done, status: "blocked" });
  const page = await journal.page(1, 0n, 1);
  assert.deepEqual(page.events.map((event) => event.result), ["failure"]);
  assert.deepEqual((await journal.page(1, 1n, 1)).events.map((event) => event.result), ["denied"]);
  await store.update(1, (state) => ({ ...state!, slots: state!.slots.slice(0, 1) }));
  assert.deepEqual((await journal.page(1, 0n, 200)).events, page.events);
  await assert.rejects(journal.page(1, 1n, 200), { message: "tool audit journal gap", metadata: { journalId: page.journalId, writeFailures: "0" } });
});

test("PostgreSQL serializes concurrent writers and preserves the journal across connections", async (t) => {
  const schema = createPgSchema({ schema: `audit_${randomUUID().replaceAll("-", "")}` });
  const writer = await createNodePgDriver(databaseConfig());
  const second = await createNodePgDriver(databaseConfig());
  t.after(async () => {
    try { await second.reader.query(`DROP SCHEMA IF EXISTS ${schema.quotedSchema} CASCADE`); }
    finally { await second.close(); }
  });
  const journals = [writer, second].map((db) => new ToolAuditJournal(postgresToolAuditStore(db, schema, "test")));
  const page = await (async () => {
    await applyRuntimeMigrations(writer, schema.schemaName);
    await Promise.all(journals.map((journal, index) => journal.settle(1, String(index), done)));
    return journals[0].page(1, 0n, 200);
  })().finally(() => writer.close());
  assert.deepEqual(page.events.map((event) => event.seq), ["1", "2"]);
  assert.deepEqual(await journals[1].page(1, 0n, 200), page);
});
