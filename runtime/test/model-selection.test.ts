import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test, before, after } from "node:test";
import { Pool } from "pg";
import { fromPgPool } from "pi-durable-pg";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { createMockModelServer, type MockModelServer } from "./openai-agents-mock.js";

const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_model_selection_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const workspaceRoot = mkdtempSync(join(tmpdir(), "vela-model-selection-workspaces-"));
const stateRoots: string[] = [];
const children = new Set<ChildProcess>();
const mocks: MockModelServer[] = [];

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
  await Promise.all(mocks.map((mock) => mock.close().catch(() => {})));
  try { await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await db.end(); }
  rmSync(workspaceRoot, { recursive: true, force: true });
  for (const root of stateRoots) rmSync(root, { recursive: true, force: true });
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

interface LaunchOptions {
  harnessId: string;
  mockUrl?: string;
  extraModel?: string;
  adapter?: "pi-durable" | "openai-agents";
  overrides?: Record<string, string>;
}

async function launch({ harnessId, mockUrl, extraModel, adapter = "pi-durable", overrides = {} }: LaunchOptions) {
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
    VELA_WORKSPACE_ROOT: workspaceRoot,
  };
  for (const name of [
    ...MODEL_ENV, "VELA_TEST_HOLD", "VELA_HARNESS_ADAPTER", "VELA_OPENAI_ADAPTER_MODULE",
    "VELA_STATE_DIR", "VELA_ACTOR_METADATA_DIR", "VELA_HARNESS_PREFIX", "VELA_TEST_LLM_EXTRA_MODEL_ID",
    "VELA_DURABLE_PENDING", "VELA_APPROVAL_TOOLS",
  ]) delete env[name];
  if (mockUrl !== undefined) {
    Object.assign(env, {
      VELA_LLM_BASE_URL: mockUrl,
      VELA_LLM_API_KEY: "test-key",
      VELA_LLM_MODEL: "mock-model",
      VELA_LLM_API: "openai-completions",
    });
  }
  if (extraModel !== undefined) env.VELA_TEST_LLM_EXTRA_MODEL_ID = extraModel;
  if (adapter === "openai-agents") {
    env.VELA_HARNESS_ADAPTER = "openai-agents";
    const stateRoot = mkdtempSync(join(tmpdir(), "vela-model-selection-oa-state-"));
    stateRoots.push(stateRoot);
    env.VELA_STATE_DIR = stateRoot;
  }
  Object.assign(env, overrides);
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
      signal: AbortSignal.timeout(15000),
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
  return { base, events, api, done, stop: () => terminate(child) };
}

async function mock(responder: Parameters<typeof createMockModelServer>[0]): Promise<MockModelServer> {
  const server = await createMockModelServer(responder);
  mocks.push(server);
  return server;
}

const MODEL_REF = { provider: "openai-compatible", id: "mock-model" } as const;
const EXTRA_REF = { provider: "openai-compatible", id: "mock-extra" } as const;

test("pi-durable: model validation, availability, dedup-first and GET echo", { timeout: 60000 }, async () => {
  const server = await mock(() => ({ text: "ok" }));
  const actor = await launch({ harnessId: `model-echo-${randomUUID().slice(0, 8)}`, mockUrl: server.url });
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.modelSelection, true, "pi-durable declares modelSelection");

    // Invalid shapes are 400 before any admission, with the fixed error string.
    for (const bad of [
      null, 7, [], "x",
      { provider: "openai-compatible" },
      { id: "mock-model" },
      { provider: "", id: "mock-model" },
      { provider: "openai-compatible", id: "" },
      { provider: "openai-compatible", id: "mock-model", extra: true },
      { provider: "openai-compatible", id: "m".repeat(200) },
    ]) {
      const result = await actor.api(
        "/submissions",
        { requestId: `bad-${JSON.stringify(bad).slice(0, 20)}-${Math.random()}`, prompt: "x", model: bad },
        400,
      );
      assert.equal(result.error, "invalid model", JSON.stringify(bad));
    }

    // A model outside the runtime's available set is rejected loudly.
    assert.deepEqual(
      await actor.api("/submissions", { requestId: "unavailable", prompt: "x", model: EXTRA_REF }, 400),
      { error: "model not available" },
    );

    // Valid explicit model is accepted, persisted and echoed on GET; the answer uses it.
    const submitted = await actor.api("/submissions", { requestId: "explicit", prompt: "aa", model: MODEL_REF }, 202);
    const record = await actor.done(submitted.submissionId);
    assert.deepEqual(record.model, MODEL_REF);
    assert.equal(record.answerEntry.model[0].provider, "openai-compatible");
    assert.equal(record.answerEntry.model[0].model, "mock-model");
    assert.equal(record.usage[0].model, "mock-model");
    assert.deepEqual(await actor.api(`/submissions/${submitted.submissionId}`).then((r) => r.model), MODEL_REF);

    // Dedup by requestId first: a replay ignores `model` entirely and returns the original.
    const replay = await actor.api(
      "/submissions",
      { requestId: "explicit", prompt: "ignored", model: EXTRA_REF },
      202,
    );
    assert.equal(replay.submissionId, submitted.submissionId);
    assert.deepEqual((await actor.api(`/submissions/${submitted.submissionId}`)).model, MODEL_REF);

    // A submission without `model` uses the runtime default and echoes it.
    const plain = await actor.api("/submissions", { requestId: "plain", prompt: "bb" }, 202);
    const plainRecord = await actor.done(plain.submissionId);
    assert.deepEqual(plainRecord.model, MODEL_REF);
    assert.equal(plainRecord.answerEntry.model[0].model, "mock-model");
  } finally {
    await actor.stop();
    await server.close();
  }
});

test("openai-agents declares modelSelection, validates and echoes the effective model", { timeout: 40000 }, async () => {
  const server = await mock(() => ({ text: "ok" }));
  const actor = await launch({
    harnessId: `model-oa-${randomUUID().slice(0, 8)}`,
    mockUrl: server.url,
    adapter: "openai-agents",
    extraModel: "mock-extra",
  });
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.modelSelection, true, "openai-agents declares modelSelection");
    assert.deepEqual(
      await actor.api("/submissions", { requestId: "oa-bad", prompt: "x", model: { provider: "", id: "mock-model" } }, 400),
      { error: "invalid model" },
    );
    // EXTRA_REF is configured through VELA_TEST_LLM_EXTRA_MODEL_ID, so use a genuinely
    // unconfigured id/provider for the negative case.
    assert.deepEqual(
      await actor.api(
        "/submissions",
        { requestId: "oa-missing", prompt: "x", model: { provider: "openai-compatible", id: "mock-not-configured" } },
        400,
      ),
      { error: "model not available" },
    );
    assert.deepEqual(
      await actor.api(
        "/submissions",
        { requestId: "oa-missing", prompt: "x", model: { provider: "unconfigured-provider", id: "mock-model" } },
        400,
      ),
      { error: "model not available" },
    );
    const selected = await actor.api(
      "/submissions",
      { requestId: "oa-model", prompt: "x", model: EXTRA_REF },
      202,
    );
    const record = await actor.done(selected.submissionId);
    assert.deepEqual(record.model, EXTRA_REF);
    assert.equal(record.answerEntry.model[0].provider, "openai-compatible");
    assert.equal(record.answerEntry.model[0].model, "mock-extra");
    // The rejected admission left no row behind: the same requestId is still fresh.
    const fresh = await actor.api("/submissions", { requestId: "oa-missing", prompt: "x", model: MODEL_REF }, 202);
    const freshRecord = await actor.done(fresh.submissionId);
    assert.deepEqual(freshRecord.model, MODEL_REF);
    // The plain path is unchanged and uses the deployment default.
    const plain = await actor.api("/submissions", { requestId: "oa-plain", prompt: "x" }, 202);
    const plainRecord = await actor.done(plain.submissionId);
    assert.deepEqual(plainRecord.model, MODEL_REF);
  } finally {
    await actor.stop();
    await server.close();
  }
});

test("per-submission switching within one conversation, queued switch and restart recovery", { timeout: 60000 }, async () => {
  const requested: string[] = [];
  const server = await mock((call) => {
    requested.push(String(call.body.model));
    return call.index === 1 ? { text: "first", delayMs: 300 } : { text: "ok" };
  });
  const harnessId = `model-switch-${randomUUID().slice(0, 8)}`;
  let actor = await launch({ harnessId, mockUrl: server.url, extraModel: "mock-extra" });
  try {
    // First submission pins mock-model and stays busy so the second queues.
    const first = await actor.api("/submissions", { requestId: "s1", prompt: "hold", model: MODEL_REF }, 202);
    await server.waitForCalls(1);
    const second = await actor.api("/submissions", { requestId: "s2", prompt: "next", model: EXTRA_REF }, 202);

    const firstDone = await actor.done(first.submissionId);
    assert.deepEqual(firstDone.model, MODEL_REF);
    // The queued submission ran with its own model: the afterRun switch applied before its run.
    const secondDone = await actor.done(second.submissionId);
    assert.deepEqual(secondDone.model, EXTRA_REF);
    assert.deepEqual(requested, ["mock-model", "mock-extra"]);
    assert.equal(secondDone.answerEntry.model[0].model, "mock-extra");

    // Restart: recovery uses the persisted model, not the deployment default.
    await actor.stop();
    actor = await launch({ harnessId, mockUrl: server.url, extraModel: "mock-extra" });
    const reopened = await actor.api(`/submissions/${second.submissionId}`);
    assert.deepEqual(reopened.model, EXTRA_REF);

    // A later submission without `model` uses the runtime default again (no cross-turn lock).
    const third = await actor.api("/submissions", { requestId: "s3", prompt: "plain" }, 202);
    const thirdDone = await actor.done(third.submissionId);
    assert.deepEqual(thirdDone.model, MODEL_REF);
    assert.equal(thirdDone.answerEntry.model[0].model, "mock-model");
  } finally {
    await actor.stop();
    await server.close();
  }
});

test("pi-durable: explicit model applies to the first idle admission and after idle conversation", { timeout: 60000 }, async () => {
  const requested: string[] = [];
  const server = await mock((call) => {
    requested.push(String(call.body.model));
    return { text: "ok" };
  });
  const actor = await launch({
    harnessId: `model-idle-${randomUUID().slice(0, 8)}`, mockUrl: server.url, extraModel: "mock-extra",
  });
  try {
    // First submission on a fresh idle conversation with a non-default explicit model.
    const first = await actor.api("/submissions", { requestId: "idle-1", prompt: "first", model: EXTRA_REF }, 202);
    const firstDone = await actor.done(first.submissionId);
    assert.deepEqual(firstDone.model, EXTRA_REF);
    assert.equal(firstDone.answerEntry.model[0].model, "mock-extra");

    // Conversation is idle again: a later explicit model must also configure the next run.
    const second = await actor.api("/submissions", { requestId: "idle-2", prompt: "second", model: MODEL_REF }, 202);
    const secondDone = await actor.done(second.submissionId);
    assert.deepEqual(secondDone.model, MODEL_REF);
    assert.equal(secondDone.answerEntry.model[0].model, "mock-model");

    assert.deepEqual(requested, ["mock-extra", "mock-model"]);
  } finally {
    await actor.stop();
    await server.close();
  }
});

test("/input message-created submissions inherit the target submission's model", { timeout: 60000 }, async () => {
  const server = await mock((call) =>
    call.index === 1 ? { text: "held", delayMs: 400 } : { text: "ok" },
  );
  const actor = await launch({
    harnessId: `model-input-${randomUUID().slice(0, 8)}`, mockUrl: server.url, extraModel: "mock-extra",
    overrides: { VELA_DURABLE_PENDING: "1" },
  });
  try {
    const target = await actor.api("/submissions", { requestId: "t1", prompt: "held", model: EXTRA_REF }, 202);
    await server.waitForCalls(1);
    const input = await actor.api(
      `/submissions/${target.submissionId}/input`,
      { idempotencyKey: "inherit-1", kind: "message", payload: { text: "follow" } },
      202,
    );
    assert.equal(typeof input.createdSubmissionId, "number");
    const created = await actor.done(input.createdSubmissionId);
    assert.deepEqual(created.model, EXTRA_REF, "/input child inherits the addressed model");
    assert.equal(created.answerEntry.model[0].model, "mock-extra");
  } finally {
    await actor.stop();
    await server.close();
  }
});
