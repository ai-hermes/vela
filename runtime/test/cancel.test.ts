import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test, before, after, type TestContext } from "node:test";
import { Pool } from "pg";
import { fromPgPool } from "pi-durable-pg";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_cancel_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const workspaceRoot = mkdtempSync(join(tmpdir(), "vela-cancel-workspaces-"));
const children = new Set<ChildProcess>();
const CANCEL_BUDGET_MS = 2500;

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
});

async function terminate(child: ChildProcess, signal: NodeJS.Signals = "SIGTERM") {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill(signal);
  const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
  try { await exited; }
  finally { clearTimeout(killTimer); children.delete(child); }
}

const MODEL_ENV = [
  "AGENTGATEWAY_API_KEY", "VELA_MODEL_PROVIDER", "VELA_MODEL_ID",
  "VELA_LLM_BASE_URL", "VELA_LLM_PROVIDER", "VELA_LLM_MODEL", "VELA_LLM_API_KEY",
  "VELA_LLM_API", "VELA_LLM_CONTEXT_WINDOW", "VELA_LLM_MAX_TOKENS",
];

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
  async function raw(path: string, body: string | undefined, expected: number, auth = true) {
    const headers: Record<string, string> = { ...(auth ? { authorization: `Bearer ${token}` } : {}) };
    const res = await fetch(base + path, {
      method: "POST",
      headers,
      ...(body === undefined ? {} : { body }),
      signal: AbortSignal.timeout(10000),
    });
    const result: any = await res.json();
    assert.equal(res.status, expected, JSON.stringify(result));
    return result;
  }
  return { base, events, api, raw, stop: () => terminate(child) };
}

async function waitTerminalUnanswered(actor: Awaited<ReturnType<typeof launch>>, id: number) {
  return eventually(async () => {
    const record = await actor.api(`/submissions/${id}`);
    return record.status === "unanswered" ? record : undefined;
  });
}

test("cancel route: auth, validation, empty body, unknown and terminal idempotency (pi-durable model hold)", { timeout: 30000 }, async () => {
  const actor = await launch("cancel-model", { VELA_TEST_HOLD: "model" });
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.protocolVersion, "2");
    assert.equal(caps.features.cancel, "cooperative");

    const submitted = await actor.api("/submissions", { requestId: "cancel-model-1", prompt: "held" }, 202);
    await eventually(async () => actor.events.find((event) => event.event === "model-started"));

    assert.equal((await actor.raw(`/submissions/${submitted.submissionId}/cancel`, "{}", 401, false)).error, "Unauthorized");
    assert.deepEqual(
      await actor.raw("/submissions/999999/cancel", "{}", 404),
      { error: "submission not found" },
    );
    await actor.raw(`/submissions/${submitted.submissionId}/cancel`, "{", 400);
    await actor.raw(`/submissions/${submitted.submissionId}/cancel`, "[]", 400);
    await actor.raw(`/submissions/${submitted.submissionId}/cancel`, JSON.stringify({ unknown: true }), 400);
    await actor.raw(`/submissions/${submitted.submissionId}/cancel`, JSON.stringify({ reason: 7 }), 400);
    await actor.raw(
      `/submissions/${submitted.submissionId}/cancel`,
      JSON.stringify({ reason: "x".repeat(201) }),
      400,
    );
    // Unicode code-point counting matches the control plane (200 emoji allowed, 201 rejected).
    await actor.raw("/submissions/999999/cancel", JSON.stringify({ reason: "😀".repeat(200) }), 404);
    await actor.raw("/submissions/999999/cancel", JSON.stringify({ reason: "😀".repeat(201) }), 400);

    // Empty body is accepted and a placed run is aborted cooperatively.
    const first: any = await actor.raw(`/submissions/${submitted.submissionId}/cancel`, undefined, 202);
    assert.equal(first.submissionId, submitted.submissionId);
    assert.equal(first.cancel.state, "already_placed");

    const terminal = await waitTerminalUnanswered(actor, submitted.submissionId);
    assert.equal(terminal.reason, "aborted");

    const repeated = await actor.api(`/submissions/${submitted.submissionId}/cancel`, {}, 200);
    assert.deepEqual(repeated, { submissionId: submitted.submissionId, cancel: { state: "settled" } });
    const terminalAgain = await actor.raw(`/submissions/${submitted.submissionId}/cancel`, undefined, 200);
    assert.deepEqual(terminalAgain, { submissionId: submitted.submissionId, cancel: { state: "settled" } });

    await eventually(async () => {
      const res = await fetch(actor.base + "/prepare-sleep", {
        method: "POST", headers: { authorization: `Bearer ${token}` },
      });
      if (res.status === 409) return undefined;
      assert.equal(res.status, 200);
      return true;
    });
  } finally { await actor.stop(); }
});

test("cancel pi-durable: queued and in-flight tool run settle unanswered/aborted", { timeout: 30000 }, async () => {
  const actor = await launch("cancel-tool", { VELA_TEST_HOLD: "tool" });
  try {
    const first = await actor.api("/submissions", { requestId: "cancel-tool-1", prompt: "held-tool" }, 202);
    await eventually(async () => actor.events.find((event) => event.event === "tool-started"));
    const queued = await actor.api("/submissions", { requestId: "cancel-tool-2", prompt: "queued" }, 202);

    const cancelledQueued = await actor.api(`/submissions/${queued.submissionId}/cancel`, {}, 202);
    assert.deepEqual(cancelledQueued, {
      submissionId: queued.submissionId,
      cancel: { state: "aborted" },
    });
    const queuedTerminal = await waitTerminalUnanswered(actor, queued.submissionId);
    assert.equal(queuedTerminal.reason, "aborted");

    const cancelledRun = await actor.api(
      `/submissions/${first.submissionId}/cancel`,
      { reason: "stop" },
      202,
    );
    assert.equal(cancelledRun.cancel.state, "already_placed");
    const terminal = await waitTerminalUnanswered(actor, first.submissionId);
    assert.equal(terminal.reason, "aborted");

    const tools = await actor.api(`/submissions/${first.submissionId}/tools`);
    assert.equal(tools.tools.length, 1);
    // v1 tool-record statuses stay unchanged; no new `cancelled` status is introduced.
    assert.ok(["aborted", "interrupted", "error"].includes(tools.tools[0].status));

    const repeated = await actor.api(`/submissions/${first.submissionId}/cancel`, {}, 200);
    assert.equal(repeated.cancel.state, "settled");

    await eventually(async () => {
      const res = await fetch(actor.base + "/prepare-sleep", {
        method: "POST", headers: { authorization: `Bearer ${token}` },
      });
      if (res.status === 409) return undefined;
      assert.equal(res.status, 200);
      return true;
    });
  } finally { await actor.stop(); }
});

test("cancel openai-agents: in-flight delayed run aborts and settles via the shared envelope", { timeout: 30000 }, async () => {
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  const stateRoot = mkdtempSync(join(tmpdir(), "vela-cancel-oa-state-"));
  const actor = await launch("cancel-openai", {
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_LLM_BASE_URL: mock.url,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "chat_completions",
    VELA_STATE_DIR: stateRoot,
  });
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.protocolVersion, "2");
    assert.equal(caps.harness, "openai-agents");
    assert.equal(caps.features.cancel, "cooperative");

    const submitted = await actor.api("/submissions", { requestId: "cancel-oa-1", prompt: "slow" }, 202);
    await mock.waitForCalls(1);

    assert.deepEqual(
      await actor.raw("/submissions/999999/cancel", "{}", 404),
      { error: "submission not found" },
    );
    const cancelled = await actor.api(
      `/submissions/${submitted.submissionId}/cancel`,
      { reason: "stop" },
      202,
    );
    assert.deepEqual(cancelled, {
      submissionId: submitted.submissionId,
      cancel: { state: "aborted" },
    });

    const terminal = await waitTerminalUnanswered(actor, submitted.submissionId);
    assert.equal(terminal.reason, "aborted");

    const repeated = await actor.api(`/submissions/${submitted.submissionId}/cancel`, {}, 200);
    assert.deepEqual(repeated, { submissionId: submitted.submissionId, cancel: { state: "settled" } });

    const sleep = await actor.api("/prepare-sleep", {}, 200);
    assert.equal(sleep.state, "sleeping");
  } finally {
    await actor.stop();
    await mock.close();
    rmSync(stateRoot, { recursive: true, force: true });
  }
});

for (const api of ["responses", "chat_completions"] as const) {
  test(`cancel openai-agents: ${api} closes an active model stream after an HTTP retry`, { timeout: 20000 }, async (t) => {
    let closed: { at: number; finished: boolean } | undefined;
    const paths: Array<string | undefined> = [];
    const endpoint = createServer((req, res) => {
      req.resume();
      req.once("end", () => {
        paths.push(req.url);
        if (paths.length === 1) {
          res.writeHead(503, { "content-type": "application/json", "retry-after-ms": "0" });
          res.end(JSON.stringify({ error: { message: "retry this attempt" } }));
          return;
        }
        res.once("close", () => { closed = { at: performance.now(), finished: res.writableFinished }; });
        const delta = api === "responses"
          ? { type: "response.output_text.delta", delta: "held-model-stream", item_id: "msg_1", output_index: 0, content_index: 0 }
          : {
              id: "chatcmpl-held", object: "chat.completion.chunk", created: 1, model: "mock-model",
              choices: [{ index: 0, delta: { role: "assistant", content: "held-model-stream" }, finish_reason: null }],
            };
        res.writeHead(200, { "content-type": "text/event-stream" });
        res.write(`data: ${JSON.stringify(delta)}\n\n`);
      });
    }).listen(0, "127.0.0.1");
    t.after(() => new Promise<void>((resolve) => {
      endpoint.close(() => resolve());
      endpoint.closeAllConnections();
    }));
    await once(endpoint, "listening");
    const stateRoot = mkdtempSync(join(tmpdir(), "vela-cancel-oa-state-"));
    t.after(() => rmSync(stateRoot, { recursive: true, force: true }));
    const actor = await launch(`cancel-stream-${api}`, {
      VELA_HARNESS_ADAPTER: "openai-agents",
      VELA_LLM_BASE_URL: `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}/v1`,
      VELA_LLM_API_KEY: "test-key",
      VELA_LLM_MODEL: "mock-model",
      VELA_LLM_API: api,
      VELA_STATE_DIR: stateRoot,
    });
    try {
      const { submissionId } = await actor.api("/submissions", { requestId: `stream-${api}`, prompt: "held" }, 202);
      const path = `/submissions/${submissionId}`;
      const progress = await fetch(`${actor.base}${path}/stream`, {
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(5000),
      });
      assert.equal(progress.status, 200);
      let frames = "";
      for await (const frame of progress.body!.pipeThrough(new TextDecoderStream())) {
        frames += frame;
        if (frames.includes("held-model-stream")) break;
      }
      assert.match(frames, /held-model-stream/, "runtime consumed the streaming response");
      const modelPath = api === "responses" ? "/v1/responses" : "/v1/chat/completions";
      assert.deepEqual(paths, [modelPath, modelPath]);
      await actor.api("/prepare-sleep", {}, 409);

      const start = performance.now();
      const result = await actor.api(`${path}/cancel`, {}, 202);
      const acknowledged = performance.now() - start;
      assert.deepEqual(result, { submissionId, cancel: { state: "aborted" } });
      const { at, finished } = await eventually(async () => closed, CANCEL_BUDGET_MS);
      const stopped = at - start;
      t.diagnostic(`model stream closed in ${stopped.toFixed(1)} ms, cancel returned in ${acknowledged.toFixed(1)} ms`);
      assert.equal(finished, false, "the upstream response closed without completing");
      assert.ok(stopped >= 0 && stopped < CANCEL_BUDGET_MS);
      assert.ok(acknowledged < CANCEL_BUDGET_MS);
      const terminal = await actor.api(path);
      assert.equal(terminal.status, "unanswered");
      assert.equal(terminal.reason, "aborted");
      assert.deepEqual(await actor.api(`${path}/cancel`, {}, 200), { submissionId, cancel: { state: "settled" } });
      assert.equal((await actor.api("/prepare-sleep", {}, 200)).state, "sleeping");
      assert.deepEqual(paths, [modelPath, modelPath], "no further attempt was sent after cancel");
    } finally {
      await actor.stop();
    }
  });
}

function runningProcesses(pids: number[]): number {
  const result = spawnSync("ps", ["-o", "stat=", "-p", pids.join(",")], { encoding: "utf8" });
  assert.ifError(result.error);
  assert.ok(result.status === 0 || result.status === 1, result.stderr);
  // Linux may leave the orphaned descendant as a zombie until PID 1 reaps it.
  return result.stdout.trim().split(/\s+/).filter((stat) => stat !== "" && !stat.startsWith("Z")).length;
}

for (const approved of [false, true]) {
  test(`cancel openai-agents: ${approved ? "resumed" : "fresh"} bash stops its shell and child without stopping another submission`, {
    timeout: 30000,
    skip: process.platform === "win32",
  }, (t) => checkOverlappingBash(t, approved));
}

async function checkOverlappingBash(t: TestContext, approved: boolean): Promise<void> {
  const dir = mkdtempSync(join(tmpdir(), "vela-cancel-bash-"));
  const pidFiles = [join(dir, "first.pid"), join(dir, "second.pid")];
  const mock = await createMockModelServer(({ index }) => {
    const path = pidFiles[index - 1];
    if (!path) return { text: "unexpected follow-up" };
    const quotedPath = `'${path.replaceAll("'", "'\\''")}'`;
    return { toolCalls: [{
      id: `call_bash_${index}`,
      name: "bash",
      arguments: { command: `sleep 20 & printf '%s %s\\n' "$$" "$!" > ${quotedPath}; wait`, timeout: 20 },
    }] };
  });
  t.after(async () => {
    await mock.close();
    rmSync(dir, { recursive: true, force: true });
  });
  const actor = await launch(approved ? "cancel-bash-approved" : "cancel-bash", {
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_LLM_BASE_URL: mock.url,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "chat_completions",
    VELA_STATE_DIR: join(dir, "state"),
    VELA_DURABLE_PENDING: approved ? "1" : "0",
    VELA_APPROVAL_TOOLS: approved ? "bash" : "",
    SHELL: "/bin/bash",
  });
  const fixturePids: number[][] = [];
  try {
    const submissionIds: number[] = [];
    for (const [index, pidFile] of pidFiles.entries()) {
      const { submissionId } = await actor.api("/submissions", {
        requestId: `bash-${index}`, prompt: "hold in bash", aggregateId: `bash-${index}`,
      }, 202);
      submissionIds.push(submissionId);
      if (approved) {
        const path = `/submissions/${submissionId}`;
        const pending = await eventually(async () => {
          const record = await actor.api(path);
          return record.state === "interrupted" ? record.pendingInputs?.[0] : undefined;
        }, 5000);
        assert.equal(pending.kind, "tool_approval");
        assert.equal(existsSync(pidFile), false);
        await actor.api(`${path}/input`, {
          idempotencyKey: `approve-bash-${index}`, kind: "approve", target: pending.id, payload: {},
        }, 202);
      }
      const pids = await eventually(async () => {
        if (!existsSync(pidFile)) return undefined;
        const contents = readFileSync(pidFile, "utf8");
        return /^\d+ \d+\n$/.test(contents) ? contents.trim().split(" ").map(Number) : undefined;
      }, 5000);
      fixturePids.push(pids);
      assert.equal(runningProcesses(pids), 2);
    }
    await actor.api("/prepare-sleep", {}, 409);

    for (const [index, submissionId] of submissionIds.entries()) {
      const path = `/submissions/${submissionId}`;
      const pids = fixturePids[index]!;
      const start = performance.now();
      const [cancel, stopped] = await Promise.all([
        actor.api(`${path}/cancel`, {}, 202).then((result) => ({ result, elapsed: performance.now() - start })),
        eventually(async () =>
          runningProcesses(pids) === 0 ? performance.now() - start : undefined, CANCEL_BUDGET_MS),
      ]);
      assert.deepEqual(cancel.result, { submissionId, cancel: { state: "aborted" } });
      t.diagnostic(`bash group ${index + 1} stopped within ${stopped.toFixed(1)} ms, cancel returned in ${cancel.elapsed.toFixed(1)} ms`);
      assert.ok(stopped < CANCEL_BUDGET_MS);
      assert.ok(cancel.elapsed < CANCEL_BUDGET_MS);
      const terminal = await actor.api(path);
      assert.equal(terminal.status, "unanswered");
      assert.equal(terminal.reason, "aborted");
      const { tools } = await actor.api(`${path}/tools`);
      assert.deepEqual(tools.map(({ callId, status }: { callId: string; status: string }) => ({ callId, status })),
        [{ callId: `call_bash_${index + 1}`, status: "aborted" }]);
      assert.deepEqual(await actor.api(`${path}/cancel`, {}, 200), { submissionId, cancel: { state: "settled" } });
      if (index === 0) {
        assert.equal(runningProcesses(fixturePids[1]!), 2);
        assert.equal((await actor.api(`/submissions/${submissionIds[1]}`)).status, "placed");
        await actor.api("/prepare-sleep", {}, 409);
      }
    }
    assert.equal((await actor.api("/prepare-sleep", {}, 200)).state, "sleeping");
    assert.equal(mock.calls.length, 2);
  } finally {
    // Stop stragglers from a failing fixture so actor shutdown cannot stall.
    for (const pids of fixturePids) {
      if (runningProcesses(pids) === 0) continue;
      for (const pid of pids) {
        try { process.kill(pid, "SIGKILL"); } catch { /* already stopped */ }
      }
    }
    await actor.stop();
  }
}

test("openai-agents close during a run records shutdown rather than user cancel", { timeout: 30000 }, async () => {
  const stateRoot = mkdtempSync(join(tmpdir(), "vela-cancel-close-state-"));
  const workspaceRoot = mkdtempSync(join(tmpdir(), "vela-cancel-close-ws-"));
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  try {
    const adapter = createOpenAIHarnessAdapter({
      baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions", workspaceRoot, stateRoot,
    });
    await adapter.open();
    const { submissionId } = await adapter.submit("close-1", "slow");
    await mock.waitForCalls(1);
    await adapter.close();
    const reader = createOpenAIHarnessAdapter({
      baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions", workspaceRoot, stateRoot,
    });
    await reader.open();
    try {
      const record = await reader.status(submissionId);
      assert.equal(record.status, "unanswered");
      assert.equal(record.error, "shutdown");
    } finally {
      await reader.close();
    }
  } finally {
    await mock.close();
    rmSync(stateRoot, { recursive: true, force: true });
    rmSync(workspaceRoot, { recursive: true, force: true });
  }
});

test("oversized request bodies still return 413 after cancel body parsing refactor", { timeout: 30000 }, async () => {
  const actor = await launch("cancel-body-limit", { VELA_TEST_HOLD: "model" });
  try {
    const payload = JSON.stringify({ requestId: "too-big", prompt: "x".repeat(70 * 1024) });
    const result = await actor.raw("/submissions", payload, 413);
    assert.equal(result.error, "Body exceeds 64 KiB");
  } finally {
    await actor.stop();
  }
});

test("cancel route returns 501 not supported when the adapter has no cancel method", { timeout: 30000 }, async () => {
  const dir = mkdtempSync(join(tmpdir(), "vela-cancel-fake-"));
  const modulePath = join(dir, "no-cancel-adapter.mjs");
  writeFileSync(modulePath, `
export function createOpenAIHarnessAdapter(options) {
  const harnessId = options.harnessId;
  return {
    harnessId,
    capabilities() { return { protocolVersion: "2", harness: "openai-agents", features: { cancel: "cooperative" } }; },
    async open() { return { state: "ready", harnessId }; },
    async close() {},
    health() { return { state: "ready", harnessId }; },
    async ready() {},
    async submit() { return { submissionId: 1, status: "placed" }; },
    async status() { return undefined; },
    async progress() {},
    async toolCalls() { return { tools: [], nextCursor: null }; },
    async prepareSleep() {},
    async wake() {},
  };
}
`, "utf8");
  const actor = await launch("cancel-unsupported", {
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_OPENAI_ADAPTER_MODULE: modulePath,
  });
  try {
    assert.deepEqual(
      await actor.raw("/submissions/1/cancel", "{}", 501),
      { error: "not supported" },
    );
  } finally {
    await actor.stop();
    rmSync(dir, { recursive: true, force: true });
  }
});
