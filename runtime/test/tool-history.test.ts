import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { test, before, after } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";
import {
  fromPgPool,
} from "pi-durable-pg";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { CAPABILITIES_FEATURES } from "../src/protocol.js";

// Hardcoded isolated Compose endpoint, exactly like the main runtime suite.
const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_tool_history_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const children = new Set<ChildProcess>();

const MODEL_ENV = [
  "AGENTGATEWAY_API_KEY", "VELA_MODEL_PROVIDER", "VELA_MODEL_ID",
  "VELA_LLM_BASE_URL", "VELA_LLM_PROVIDER", "VELA_LLM_MODEL", "VELA_LLM_API_KEY",
  "VELA_LLM_API", "VELA_LLM_CONTEXT_WINDOW", "VELA_LLM_MAX_TOKENS",
];

before(async () => {
  await applyRuntimeMigrations(fromPgPool(db), schema);
});
after(async () => {
  for (const child of children) await terminate(child, "SIGKILL");
  try { await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await db.end(); }
});

async function terminate(child: ChildProcess, signal: NodeJS.Signals = "SIGTERM") {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill(signal);
  const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
  try { await exited; } finally { clearTimeout(killTimer); children.delete(child); }
}

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(50);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

async function launch(harnessId: string) {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    DATABASE_URL: "",
    VELA_DATABASE_URL: LOCAL_DATABASE,
    VELA_PG_DIRECT_TLS: "0",
    VELA_SCHEMA: schema,
    VELA_API_TOKEN: token,
    VELA_HARNESS_ID: harnessId,
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_LEASE_MS: "2000",
  };
  for (const name of MODEL_ENV) delete env[name];
  const child = spawn(process.execPath, ["dist/server.js"], {
    cwd: new URL("..", import.meta.url),
    env, stdio: ["ignore", "pipe", "pipe"],
  });
  children.add(child);
  let buffer = "";
  let stderr = "";
  const events: any[] = [];
  child.stderr!.on("data", (chunk) => { stderr += chunk; });
  child.stdout!.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop()!;
    for (const line of lines) { try { events.push(JSON.parse(line)); } catch { /* library logging */ } }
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
  async function done(id: number) {
    return eventually(async () => {
      const record = await api(`/submissions/${id}`);
      assert.notEqual(record.status, "unanswered", JSON.stringify(record));
      return record.status === "done" ? record : undefined;
    });
  }
  return { child, base, events, api, ready, done, stop: () => terminate(child) };
}

test("GET /capabilities: auth, exact frozen v1 shape", { timeout: 30000 }, async () => {
  const actor = await launch("tool-history-capabilities");
  try {
    const unauthorized = await fetch(actor.base + "/capabilities");
    assert.equal(unauthorized.status, 401);
    const capabilities = await actor.api("/capabilities");
    assert.deepEqual(capabilities, {
      protocolVersion: "2",
      harness: "pi-durable",
      features: { ...CAPABILITIES_FEATURES, cancel: "cooperative", artifacts: true, modelSelection: true },
    });
  } finally { await actor.stop(); }
});

test("GET /submissions/:id/tools: records, filtering, pagination, guards", { timeout: 40000 }, async () => {
  const actor = await launch("tool-history-endpoint");
  try {
    const prompts = ["alpha", "bbbbb", "cc", "dddddddd", "eeeee"];
    const submissions: number[] = [];
    for (const [index, prompt] of prompts.entries()) {
      const submitted = await actor.api("/submissions", { requestId: `req-${index}`, prompt }, 202);
      await actor.done(submitted.submissionId);
      submissions.push(submitted.submissionId);
    }

    // Unknown submission is a 404 with the frozen error body.
    assert.deepEqual(await actor.api("/submissions/999999/tools", undefined, 404), { error: "submission not found" });

    // Pagination bounds and an unreadable cursor are rejected.
    await actor.api(`/submissions/${submissions[0]}/tools?limit=0`, undefined, 400);
    await actor.api(`/submissions/${submissions[0]}/tools?limit=201`, undefined, 400);
    await actor.api(`/submissions/${submissions[0]}/tools?limit=abc`, undefined, 400);
    await actor.api(`/submissions/${submissions[0]}/tools?cursor=%7B%7D`, undefined, 400);

    // Per-submission filtering: each run's tool record routes only to its submission.
    for (const [index, id] of submissions.entries()) {
      const page = await actor.api(`/submissions/${id}/tools`);
      assert.equal(page.nextCursor, null);
      assert.equal(page.tools.length, 1, JSON.stringify(page));
      assert.equal(page.tools[0].name, "echo");
      assert.equal(page.tools[0].kind, "model");
      assert.equal(page.tools[0].parentCallId, null);
      assert.equal(page.tools[0].status, "done");
      assert.equal(page.tools[0].isError, false);
      assert.deepEqual(page.tools[0].arguments, { text: prompts[index] });
      assert.deepEqual(page.tools[0].output, [{ type: "text", text: `length=${Array.from(prompts[index]).length}` }]);
      assert.equal(typeof page.tools[0].startedAt, "number");
      assert.equal(typeof page.tools[0].durationMs, "number");
    }

    // One submission with two rounds of `echo` exercises cursor pagination end to end.
    const multi = await actor.api("/submissions", { requestId: "multi", prompt: "multi-round" }, 202);
    await actor.done(multi.submissionId);

    const calls: any[] = [];
    let cursor: string | null = null;
    let guard = 0;
    do {
      const query = `limit=1${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
      const page = await actor.api(`/submissions/${multi.submissionId}/tools?${query}`);
      calls.push(...page.tools);
      cursor = page.nextCursor;
      guard += 1;
      assert.ok(guard < 10, "pagination did not terminate");
    } while (cursor !== null);
    assert.equal(calls.length, 2, JSON.stringify(calls));
    assert.equal(new Set(calls.map((tool) => tool.callId)).size, 2);
    const started = calls.map((tool) => tool.startedAt as number);
    assert.deepEqual(started, [...started].sort((a, b) => a - b));
    for (const call of calls) assert.deepEqual(call.arguments, { text: "multi-round" });

    // Every record for the other submissions still routes only to its own submission.
    for (const id of submissions) {
      const page = await actor.api(`/submissions/${id}/tools`);
      assert.equal(page.tools.length, 1);
    }
  } finally { await actor.stop(); }
});
