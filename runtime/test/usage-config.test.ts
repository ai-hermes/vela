import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { after, before, test } from "node:test";
import { Pool } from "pg";
import { fromPgPool } from "pi-durable-pg";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { CAPABILITIES_FEATURES } from "../src/protocol.js";
import { aggregatePiUsage } from "../src/runtime.js";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { normalizeStoredSubmission } from "../src/adapters/openai-agents/store.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_usage_config_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const workspaceRoot = mkdtempSync(join(tmpdir(), "vela-usage-config-workspaces-"));
const stateRoots: string[] = [];
const children = new Set<ChildProcess>();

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

const MODEL_ENV = [
  "AGENTGATEWAY_API_KEY", "VELA_MODEL_PROVIDER", "VELA_MODEL_ID",
  "VELA_LLM_BASE_URL", "VELA_LLM_PROVIDER", "VELA_LLM_MODEL", "VELA_LLM_API_KEY",
  "VELA_LLM_API", "VELA_LLM_CONTEXT_WINDOW", "VELA_LLM_MAX_TOKENS",
];

function tempStateRoot(): string {
  const root = mkdtempSync(join(tmpdir(), "vela-usage-config-state-"));
  stateRoots.push(root);
  return root;
}

async function launch(harnessId: string, overrides: Record<string, string> = {}) {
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
    "VELA_STATE_DIR", "VELA_ACTOR_METADATA_DIR", "VELA_HARNESS_PREFIX",
  ]) delete env[name];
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
  return { base, events, api, done, stop: () => terminate(child) };
}

function openaiOverrides(mockUrl: string, stateRoot: string): Record<string, string> {
  return {
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_LLM_BASE_URL: mockUrl,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "chat_completions",
    VELA_STATE_DIR: stateRoot,
  };
}

const INVALID_CONFIGS: unknown[] = [
  null,
  [],
  "rev",
  7,
  {},
  { revisionId: "", digest: "sha256:abc" },
  { revisionId: "rev_1", digest: "" },
  { revisionId: "rev_1" },
  { revisionId: 7, digest: "sha256:abc" },
  { revisionId: "rev_1", digest: "sha256:abc", extra: true },
  { revisionId: "r".repeat(257), digest: "sha256:abc" },
  { revisionId: "rev_1", digest: "d".repeat(257) },
];

test("capabilities declare runUsage final and configRevision echo for both adapters", { timeout: 30000 }, async () => {
  const suffix = randomUUID().slice(0, 8);
  const mock = await createMockModelServer(() => ({ text: "ok" }));
  const stateRoot = tempStateRoot();
  const pi = await launch(`caps-pi-${suffix}`);
  const oa = await launch(`caps-oa-${suffix}`, openaiOverrides(mock.url, stateRoot));
  try {
    const piCaps = await pi.api("/capabilities");
    assert.deepEqual(piCaps, {
      protocolVersion: "2",
      harness: "pi-durable",
      features: { ...CAPABILITIES_FEATURES, cancel: "cooperative", artifacts: true, modelSelection: true },
    });
    assert.equal(piCaps.features.runUsage, "final");
    assert.equal(piCaps.features.configRevision, "echo");
    assert.equal(piCaps.features.artifacts, true);
    assert.equal(piCaps.features.handoff ?? false, false);
    assert.equal(piCaps.features.agentIdentity ?? false, false);

    const oaCaps = await oa.api("/capabilities");
    assert.equal(oaCaps.protocolVersion, "2");
    assert.equal(oaCaps.harness, "openai-agents");
    assert.equal(oaCaps.features.runUsage, "final");
    assert.equal(oaCaps.features.configRevision, "echo");
    assert.equal(oaCaps.features.cancel, "cooperative");
    assert.deepEqual(oaCaps.features, {
      toolCallArguments: "live+history",
      toolCallDetails: "live+history",
      toolCallOutput: "live+history",
      nestedToolCalls: false,
      toolCallHistory: true,
      toolCallPagination: true,
      toolCallFullOutput: "path-only",
      thinking: "live",
      images: false,
      usage: true,
      cancel: "cooperative",
      suspend: true,
      durableResume: true,
      modelSelection: true,
      artifacts: true,
      runUsage: "final",
      configRevision: "echo",
      submissionIdentity: true,
    });
    assert.equal(oaCaps.features.artifacts, true);
    assert.equal(oaCaps.features.handoff ?? false, false);
    assert.equal(oaCaps.features.agentIdentity ?? false, false);
  } finally {
    await pi.stop();
    await oa.stop();
    await mock.close();
  }
});

test("pi-durable: config validation, durable echo, final usage and submission isolation", { timeout: 40000 }, async () => {
  const harnessId = `usage-pi-${randomUUID().slice(0, 8)}`;
  let actor = await launch(harnessId);
  try {
    for (const [index, config] of INVALID_CONFIGS.entries()) {
      const result = await actor.api(
        "/submissions",
        { requestId: `bad-config-${index}`, prompt: "bad", config },
        400,
      );
      assert.equal(typeof result.error, "string");
    }
    const invalidJson = await fetch(actor.base + "/submissions", {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      body: "{",
    });
    assert.equal(invalidJson.status, 400);

    const plain = await actor.api("/submissions", { requestId: "no-config", prompt: "aa" }, 202);
    const plainDone = await actor.done(plain.submissionId);
    assert.equal("config" in plainDone, false);
    assert.ok(Array.isArray(plainDone.usage));
    assert.equal(plainDone.usage.length, 1);
    assert.equal(plainDone.usage[0].model, "deterministic");
    assert.equal(plainDone.usage[0].inputTokens, 0);
    assert.equal(plainDone.usage[0].outputTokens, 0);
    assert.equal(plainDone.usage[0].requests, 2);
    assert.equal("cachedInputTokens" in plainDone.usage[0], false);
    assert.equal("reasoningTokens" in plainDone.usage[0], false);

    const config = { revisionId: "rev_01H", digest: "sha256:abc123" };
    const submitted = await actor.api(
      "/submissions",
      { requestId: "with-config", prompt: "bbbb", config },
      202,
    );
    const immediate = await actor.api(`/submissions/${submitted.submissionId}`);
    assert.deepEqual(immediate.config, config);
    const record = await actor.done(submitted.submissionId);
    assert.deepEqual(record.config, config);
    assert.ok(Array.isArray(record.usage));
    assert.equal(record.usage.length, 1);
    assert.equal(record.usage[0].model, "deterministic");
    assert.equal(record.usage[0].requests, 2, "previous submission's model calls are excluded");
    assert.equal(record.usage[0].inputTokens, 0);
    assert.equal(record.usage[0].outputTokens, 0);

    // Duplicate requestId returns the existing submission and keeps the first config.
    const duplicate = await actor.api("/submissions", {
      requestId: "with-config", prompt: "ignored",
      config: { revisionId: "rev_other", digest: "sha256:other" },
    }, 202);
    assert.equal(duplicate.submissionId, submitted.submissionId);
    assert.deepEqual((await actor.api(`/submissions/${submitted.submissionId}`)).config, config);

    await actor.stop();
    actor = await launch(harnessId);
    const reopened = await actor.api(`/submissions/${submitted.submissionId}`);
    assert.equal(reopened.status, "done");
    assert.deepEqual(reopened.config, config);
    assert.deepEqual(reopened.usage, record.usage);
  } finally {
    await actor.stop();
  }
});

test("openai-agents legacy usage objects are normalized to RunUsage[] on read", () => {
  const legacy = {
    submissionId: 1,
    requestId: "legacy",
    conversationId: "default",
    aggregateId: "default",
    prompt: "p",
    type: "input" as const,
    status: "done" as const,
    answer: "ok",
    error: null,
    model: "mock-model",
    api: "chat_completions" as const,
    usage: { requests: 2, inputTokens: 10, outputTokens: 5, totalTokens: 15 },
    createdAt: 1,
    updatedAt: 2,
  };
  const normalized = normalizeStoredSubmission(legacy as never);
  assert.deepEqual(normalized.usage, [
    { model: "mock-model", inputTokens: 10, outputTokens: 5, requests: 2 },
  ]);
  assert.equal("totalTokens" in (normalized.usage as any)[0], false);

  const unknown = normalizeStoredSubmission({ ...legacy, usage: { nope: true } } as never);
  assert.equal("usage" in unknown, false);
});

test("aggregatePiUsage groups by model and omits unknown optional counters", () => {
  const entries = [
    {
      kind: "pi.assistant",
      model: [{ role: "assistant", model: "gpt-a", usage: { input: 100, output: 20, cacheRead: 40, reasoning: 5 } }],
    },
    {
      // Zero optional counters (cache/reasoning) are omitted consistently.
      kind: "pi.assistant",
      model: [{ role: "assistant", model: "gpt-b", usage: { input: 50, output: 10, cacheRead: 0, reasoning: 0 } }],
    },
    {
      kind: "pi.assistant",
      model: [{ role: "assistant", model: "gpt-a", usage: { input: 30, output: 8, cacheRead: 0, reasoning: 2 } }],
    },
    {
      kind: "pi.user",
      model: [{ role: "assistant", model: "ignored", usage: { input: 1, output: 1 } }],
    },
  ] as unknown as Parameters<typeof aggregatePiUsage>[0];
  assert.deepEqual(aggregatePiUsage(entries), [
    { model: "gpt-a", inputTokens: 130, outputTokens: 28, cachedInputTokens: 40, reasoningTokens: 7, requests: 2 },
    { model: "gpt-b", inputTokens: 50, outputTokens: 10, requests: 1 },
  ]);
  assert.equal(aggregatePiUsage([]), undefined);
  const noUsage = [
    { kind: "pi.assistant", model: [{ role: "assistant", model: "gpt-a" }] },
  ] as unknown as Parameters<typeof aggregatePiUsage>[0];
  assert.equal(aggregatePiUsage(noUsage), undefined);
});

test("openai-agents: config validation, persisted echo, final usage and submission isolation", { timeout: 40000 }, async () => {
  const harnessId = `usage-oa-${randomUUID().slice(0, 8)}`;
  const stateRoot = tempStateRoot();
  const mock = await createMockModelServer(() => ({ text: "ok" }));
  let actor = await launch(harnessId, openaiOverrides(mock.url, stateRoot));
  try {
    for (const [index, config] of INVALID_CONFIGS.entries()) {
      const result = await actor.api(
        "/submissions",
        { requestId: `oa-bad-config-${index}`, prompt: "bad", config },
        400,
      );
      assert.equal(typeof result.error, "string");
    }

    const plain = await actor.api("/submissions", { requestId: "oa-no-config", prompt: "aa" }, 202);
    const plainDone = await actor.done(plain.submissionId);
    assert.equal("config" in plainDone, false);
    assert.deepEqual(plainDone.usage, [
      { model: "mock-model", inputTokens: 10, outputTokens: 5, requests: 1 },
    ]);
    assert.equal("cachedInputTokens" in plainDone.usage[0], false);
    assert.equal("reasoningTokens" in plainDone.usage[0], false);
    assert.equal("totalTokens" in plainDone.usage[0], false);

    const config = { revisionId: "rev_oa_1", digest: "sha256:oa123" };
    const submitted = await actor.api(
      "/submissions",
      { requestId: "oa-with-config", prompt: "bbbb", config },
      202,
    );
    const immediate = await actor.api(`/submissions/${submitted.submissionId}`);
    assert.deepEqual(immediate.config, config);
    const record = await actor.done(submitted.submissionId);
    assert.deepEqual(record.config, config);
    assert.deepEqual(record.usage, [
      { model: "mock-model", inputTokens: 10, outputTokens: 5, requests: 1 },
    ], "previous submission's usage is not included");

    await actor.stop();
    actor = await launch(harnessId, openaiOverrides(mock.url, stateRoot));
    const reopened = await actor.api(`/submissions/${submitted.submissionId}`);
    assert.equal(reopened.status, "done");
    assert.deepEqual(reopened.config, config);
    assert.deepEqual(reopened.usage, record.usage);
  } finally {
    await actor.stop();
    await mock.close();
  }
});

test("openai-agents: cached and reasoning usage included only when reported", { timeout: 30000 }, async () => {
  const mock = await createMockModelServer(() => ({
    text: "ok",
    usage: {
      prompt_tokens: 12,
      completion_tokens: 6,
      total_tokens: 18,
      prompt_tokens_details: { cached_tokens: 4 },
      completion_tokens_details: { reasoning_tokens: 2 },
    },
  }));
  const stateRoot = tempStateRoot();
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "mock-model",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  try {
    await adapter.open();
    const { submissionId } = await adapter.submit("usage-optional", "hello");
    const done = await eventually(async () => {
      const record = await adapter.status(submissionId);
      return record.status === "done" ? record : undefined;
    });
    assert.deepEqual(done.usage, [
      {
        model: "mock-model",
        inputTokens: 12,
        outputTokens: 6,
        cachedInputTokens: 4,
        reasoningTokens: 2,
        requests: 1,
      },
    ]);
    assert.equal("totalTokens" in done.usage![0]!, false);
  } finally {
    await adapter.close();
    await mock.close();
  }
});
