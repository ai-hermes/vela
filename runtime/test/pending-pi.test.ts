import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { fork, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test, before, after, describe } from "node:test";
import { Pool } from "pg";
import { fromPgPool } from "pi-durable-pg";
import { LOCAL_DATABASE } from "../src/config.js";
import { applyRuntimeMigrations } from "../src/migrate.js";
import {
  acceptsInputKind,
  DEFAULT_MESSAGE_MODE,
  messageInputId,
  parseApprovalTools,
  parseDurablePending,
} from "../src/pending.js";
import { pendingArgumentsMaxBytes, type PendingInput } from "../src/protocol.js";
import { createMockModelServer, type ModelTurn, type MockModelServer } from "./openai-agents-mock.js";
import { EMPTY_CONFIG } from "./fixtures/submission-config.js";

const db = new Pool({ connectionString: LOCAL_DATABASE, connectionTimeoutMillis: 3000 });
const schema = `vela_pending_pi_${randomUUID().replaceAll("-", "")}`;
const token = "local-test-token-not-for-production";
const workspaceRoots: string[] = [];
const children = new Set<ChildProcess>();
const mocks: MockModelServer[] = [];

before(async () => {
  await applyRuntimeMigrations(fromPgPool(db), schema);
});
after(async () => {
  for (const child of children) await terminate(child, "SIGKILL");
  await Promise.all(mocks.map((mock) => mock.close().catch(() => {})));
  try { await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); }
  finally { await db.end(); }
  for (const root of workspaceRoots) rmSync(root, { recursive: true, force: true });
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

function tempWorkspace(): string {
  const root = mkdtempSync(join(tmpdir(), "vela-pending-ws-"));
  workspaceRoots.push(root);
  return root;
}

type ScriptedTurn = ModelTurn | ((call: any) => ModelTurn | Promise<ModelTurn>);

function scriptedMock(turns: ScriptedTurn[]): Promise<MockModelServer> {
  const queue = [...turns];
  return createMockModelServer((call) => {
    const next = queue.shift();
    if (typeof next === "function") return next(call);
    return next ?? { text: "fallback-final" };
  }).then((mock) => { mocks.push(mock); return mock; });
}


async function launch(
  harnessId: string,
  mockUrl: string,
  overrides: Record<string, string> = {},
  workspace = tempWorkspace(),
) {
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
    VELA_WORKSPACE_ROOT: workspace,
    VELA_LLM_BASE_URL: mockUrl,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "openai-completions",
  };
  for (const name of [
    ...MODEL_ENV, "VELA_TEST_HOLD", "VELA_HARNESS_ADAPTER", "VELA_OPENAI_ADAPTER_MODULE",
    "VELA_STATE_DIR", "VELA_ACTOR_METADATA_DIR", "VELA_HARNESS_PREFIX",
    "VELA_APPROVAL_TOOLS", "VELA_DURABLE_PENDING",
  ]) delete env[name];
  Object.assign(env, {
    VELA_LLM_BASE_URL: mockUrl,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "openai-completions",
    VELA_DURABLE_PENDING: "1",
  }, overrides);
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
  async function api(path: string, data?: unknown, expected = 200): Promise<any> {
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
  async function raw(path: string, body: string | undefined, expected: number, auth = true) {
    const headers: Record<string, string> = { ...(auth ? { authorization: `Bearer ${token}` } : {}) };
    const res = await fetch(base + path, {
      method: "POST",
      headers,
      ...(body === undefined ? {} : { body }),
      signal: AbortSignal.timeout(15000),
    });
    const result: any = await res.json();
    assert.equal(res.status, expected, JSON.stringify(result));
    return result;
  }
  async function waitPending(id: number, count = 1) {
    return eventually(async () => {
      const record = await api(`/submissions/${id}`);
      const pending = record.pendingInputs;
      return Array.isArray(pending) && pending.length >= count ? record : undefined;
    });
  }
  async function waitDone(id: number) {
    return eventually(async () => {
      const record = await api(`/submissions/${id}`);
      assert.notEqual(record.status, "unanswered", JSON.stringify(record));
      return record.status === "done" ? record : undefined;
    });
  }
  async function firstStreamSnapshot(id: number, predicate: (snapshot: any) => boolean, timeoutMs = 10000) {
    const controller = new AbortController();
    const res = await fetch(`${base}/submissions/${id}/stream`, {
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(timeoutMs)]),
    });
    assert.equal(res.status, 200);
    const reader = res.body!.getReader();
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
          const data = block.split("\n")
            .filter((line) => line.startsWith("data:"))
            .map((line) => line.slice(5).trim())
            .join("");
          if (!data) continue;
          const snapshot = JSON.parse(data);
          if (predicate(snapshot)) {
            controller.abort();
            return snapshot;
          }
        }
      }
    } finally {
      await reader.cancel().catch(() => {});
    }
    throw new Error("stream ended before matching snapshot");
  }
  return {
    child,
    base,
    events,
    workspace,
    api,
    raw,
    waitPending,
    waitDone,
    firstStreamSnapshot,
    stop: () => terminate(child),
  };
}

function allText(value: unknown): string {
  if (typeof value === "string") return value;
  if (Array.isArray(value)) return value.map(allText).join("\n");
  if (value && typeof value === "object") return Object.values(value as Record<string, unknown>).map(allText).join("\n");
  return "";
}

function conversationFile(record: any, workspace: string, name: string): string {
  return join(workspace, String(record.conversationId), name);
}

test("Q6 helper and approval/park env parsing", () => {
  assert.equal(pendingArgumentsMaxBytes("subagent_call"), 64 * 1024);
  for (const kind of ["tool_approval", "event", "clarification", "custom"] as const) {
    assert.equal(pendingArgumentsMaxBytes(kind), 8 * 1024);
  }
  assert.deepEqual(parseApprovalTools(undefined), []);
  assert.deepEqual(parseApprovalTools("  "), []);
  assert.deepEqual(parseApprovalTools(" bash, call_agent ,, "), ["bash", "call_agent"]);
  assert.equal(parseDurablePending(undefined), false);
  assert.equal(parseDurablePending(""), false);
  assert.equal(parseDurablePending("   "), false);
  for (const value of ["0", "false", "off", "no"]) {
    assert.equal(parseDurablePending(value), false, value);
  }
  for (const value of ["1", "true", "on", "yes"]) {
    assert.equal(parseDurablePending(value), true, value);
  }
  for (const value of ["flase", "disable", "2"]) {
    assert.throws(() => parseDurablePending(value), /VELA_DURABLE_PENDING/, value);
  }
  assert.equal(DEFAULT_MESSAGE_MODE, "followUp");
  assert.notEqual(messageInputId(1, "k"), messageInputId(2, "k"));
  assert.notEqual(messageInputId(1, "a"), messageInputId(1, "b"));
  assert.match(messageInputId(1, "k"), /^msg_[0-9a-f]{24}$/);
  assert.equal(acceptsInputKind("clarification", "message"), true);
  assert.equal(acceptsInputKind("tool_approval", "message"), false);
  assert.equal(acceptsInputKind("subagent_call", "message"), false);
  assert.equal(acceptsInputKind("event", "message"), false);
});

test("tool.call pin survives a crash and gates the original and inherited submissions", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [
      { id: "static-deny", name: "read", arguments: { path: "blocked.txt" } },
      { id: "allowed", name: "bash", arguments: { command: "printf allowed > allowed.txt" } },
    ] },
    { text: "parent done" },
    { toolCalls: [{ id: "denied", name: "bash", arguments: { command: "printf denied > denied.txt" } }] },
    { text: "child done" },
    { toolCalls: [{ id: "plain", name: "write", arguments: { path: "plain.txt", content: "plain" } }] },
    { text: "plain done" },
  ]);
  const harnessId = `hook-${randomUUID().slice(0, 8)}`;
  const workspace = tempWorkspace();
  const configDir = tempWorkspace();
  const configBytes = JSON.stringify({ toolConfig: { deny: ["read"] } });
  const digest = `sha256:${createHash("sha256").update(configBytes).digest("hex")}`;
  const configFile = join(configDir, "revisions", digest.replace(":", "-"), "config.json");
  await mkdir(dirname(configFile), { recursive: true });
  await writeFile(configFile, configBytes);
  const env = { ...process.env };
  for (const name of MODEL_ENV) delete env[name];
  const worker = fork(new URL("./fixtures/pi-tool-call-policy-worker.mjs", import.meta.url),
    [schema, harnessId, configDir, digest], {
      env: {
        ...env, VELA_WORKSPACE_ROOT: workspace, VELA_LLM_BASE_URL: mock.url, VELA_LLM_API_KEY: "test-key",
        VELA_LLM_MODEL: "mock-model", VELA_LLM_API: "openai-completions",
      },
      execArgv: [],
    });
  children.add(worker);
  const [snapshot] = await once(worker, "message", { signal: AbortSignal.timeout(15000) }) as [{
    receipt: { submissionId: number; requestId: string }; pending: PendingInput;
  }];
  const { receipt, pending } = snapshot;
  assert.equal(pending.kind, "approval");
  assert.equal(pending.callId, "allowed");
  await terminate(worker, "SIGKILL");
  await writeFile(configFile, EMPTY_CONFIG.bytes);
  await eventually(async () => {
    const { rows } = await db.query(
      `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = $1`,
      [harnessId],
    );
    return rows[0]?.expired ? true : undefined;
  });

  const actor = await launch(harnessId, mock.url, {
    VELA_APPROVAL_TOOLS: "bash", VELA_PI_CONFIG_REVISION: "verify", VELA_CONFIG_DIR: configDir,
  }, workspace);
  const path = `/submissions/${receipt.submissionId}`;
  assert.equal((await actor.api("/capabilities")).features.toolCallPolicy, undefined);
  for (const toolCallPolicy of [{ matchAll: true }, { selectors: [] }, null]) {
    assert.deepEqual(await actor.api("/submissions", { requestId: "fresh", prompt: "fresh", toolCallPolicy }, 400),
      { error: "toolCallPolicy is not supported" });
    assert.deepEqual(await actor.api("/submissions", { ...receipt, prompt: "duplicate", toolCallPolicy }, 202), receipt);
  }
  assert.deepEqual((await actor.waitPending(receipt.submissionId)).pendingInputs, [pending]);
  await actor.api("/prepare-sleep", {});
  await actor.api("/wake", {});
  assert.deepEqual((await actor.waitPending(receipt.submissionId)).pendingInputs, [pending]);

  const child = await actor.api(`${path}/input`, {
    idempotencyKey: "child", kind: "message", payload: { text: "child" },
  }, 202);
  const approve = { idempotencyKey: "hook", kind: "approve", target: pending.id, payload: {} };
  assert.deepEqual(await actor.api(`${path}/input`, approve, 202), await actor.api(`${path}/input`, approve, 202));
  const human = (await actor.waitPending(receipt.submissionId)).pendingInputs[0];
  assert.equal(human.kind, "tool_approval");
  assert.equal(human.callId, pending.callId);
  assert.notEqual(human.id, pending.id);
  await actor.api(`${path}/input`, {
    ...approve, idempotencyKey: "edit", target: human.id, payload: { arguments: { command: "true" } },
  }, 400);
  await actor.api(`${path}/input`, { ...approve, idempotencyKey: "human", target: human.id }, 202);
  const done = await actor.waitDone(receipt.submissionId);
  assert.equal(readFileSync(conversationFile(done, workspace, "allowed.txt"), "utf8"), "allowed");
  const staticDenial = (await actor.api(`${path}/tools`)).tools.find(
    (tool: { callId: string }) => tool.callId === "static-deny",
  );
  assert.equal(staticDenial?.diagnostics[0]?.code, "tool_denied");

  const inherited = (await actor.waitPending(child.createdSubmissionId)).pendingInputs[0];
  assert.equal(inherited.kind, "approval");
  const childPath = `/submissions/${child.createdSubmissionId}`;
  await actor.api(`${childPath}/input`, {
    idempotencyKey: "deny", kind: "reject", target: inherited.id, payload: { reason: "policy denied" },
  }, 202);
  await actor.waitDone(child.createdSubmissionId);
  assert.equal(existsSync(conversationFile(done, workspace, "denied.txt")), false);
  const history = await actor.api(`${childPath}/tools`);
  const denied = history.tools.find((tool: { callId: string }) => tool.callId === inherited.callId);
  assert.equal(denied?.diagnostics[0]?.code, "tool_denied");
  assert.deepEqual(denied?.arguments, {});

  const plain = await actor.api("/submissions", { requestId: "fresh", prompt: "fresh" }, 202);
  await actor.waitDone(plain.submissionId);
  assert.equal(readFileSync(conversationFile(done, workspace, "plain.txt"), "utf8"), "plain");
  await actor.stop();
});

test("approval gate: approve, replay/conflict, modified arguments, reject and expired error", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    // submission 1: approve unchanged
    { toolCalls: [{ id: "b1", name: "bash", arguments: { command: "printf approved > approved.txt" } }] },
    { text: "approved-final" },
    // submission 2: approve with modified arguments
    { toolCalls: [{ id: "b2", name: "bash", arguments: { command: "printf original > modified.txt" } }] },
    { text: "modified-final" },
    // submission 3: reject
    { toolCalls: [{ id: "b3", name: "bash", arguments: { command: "printf rejected > rejected.txt" } }] },
    { text: "rejected-final" },
    // submission 4: expired error -> tool not executed
    { toolCalls: [{ id: "b4", name: "bash", arguments: { command: "printf expired > expired.txt" } }] },
    { text: "expired-final" },
  ]);
  const harnessId = `approval-${randomUUID().slice(0, 8)}`;
  const actor = await launch(harnessId, mock.url, {
    VELA_APPROVAL_TOOLS: " bash ",
  });
  try {
    // 1. approve
    const first = await actor.api("/submissions", { requestId: "approve-1", prompt: "approve" }, 202);
    const pendingRecord = await actor.waitPending(first.submissionId);
    assert.equal(pendingRecord.state, "interrupted");
    assert.equal(pendingRecord.pendingInputs.length, 1);
    const pending = pendingRecord.pendingInputs[0];
    assert.equal(pending.kind, "tool_approval");
    assert.equal(pending.name, "bash");
    assert.equal(pending.callId, "b1");
    assert.deepEqual(pending.arguments, { command: "printf approved > approved.txt" });
    assert.equal(pending.expiresAt, null);
    assert.ok(typeof pending.createdAt === "number");
    assert.match(pending.id, /^pi_\d+$/);
    assert.equal(pendingRecord.status, "placed");

    const interrupted = await actor.firstStreamSnapshot(
      first.submissionId,
      (snapshot) => snapshot.state === "interrupted" && snapshot.pendingInputs?.length === 1,
    );
    assert.equal(interrupted.state, "interrupted");
    assert.equal(interrupted.state, pendingRecord.state);
    assert.equal(interrupted.pendingInputs[0].id, pending.id);

    // Validation order: unknown target 404, kind mismatch 400.
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "unknown-target", kind: "approve", target: "pi_999999", payload: {},
    }, 404);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "wrong-kind", kind: "result", target: pending.id, payload: { output: null },
    }, 400);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "message-pending", kind: "message", target: pending.id, payload: { text: "hi" },
    }, 400);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "custom-pending", kind: "custom", target: pending.id, payload: null,
    }, 400);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "message-unknown", kind: "message", target: "pi_999999", payload: { text: "hi" },
    }, 404);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "custom-unknown", kind: "custom", target: "pi_999999", payload: null,
    }, 404);

    const approved = await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "approve-key-1", kind: "approve", target: pending.id, payload: {},
    }, 202);
    assert.deepEqual(approved, {
      submissionId: first.submissionId,
      inputId: `in_${pending.id}`,
      accepted: true,
    });
    assert.equal("pendingInputs" in await actor.api(`/submissions/${first.submissionId}`), false);
    // Same key + same digest replay returns the original 202/inputId; same key + different digest conflicts.
    assert.deepEqual(await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "approve-key-1", kind: "approve", target: pending.id, payload: {},
    }, 202), approved);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "approve-key-1", kind: "reject", target: pending.id, payload: { reason: "changed" },
    }, 409);
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "approve-key-2", kind: "approve", target: pending.id, payload: {},
    }, 409);

    const firstDone = await actor.waitDone(first.submissionId);
    assert.equal(existsSync(conversationFile(firstDone, actor.workspace, "approved.txt")), true);
    assert.equal(readFileSync(conversationFile(firstDone, actor.workspace, "approved.txt"), "utf8"), "approved");
    assert.equal("pendingInputs" in firstDone, false);
    assert.equal("state" in firstDone, false);
    // Replay after pending and run are gone still returns the original 202.
    assert.deepEqual(await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "approve-key-1", kind: "approve", target: pending.id, payload: {},
    }, 202), approved);
    // New key after terminal still sees the resolved target as 409.
    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "late-key", kind: "approve", target: pending.id, payload: {},
    }, 409);

    // 2. modified arguments
    const second = await actor.api("/submissions", { requestId: "modify-1", prompt: "modify" }, 202);
    const secondPending = (await actor.waitPending(second.submissionId)).pendingInputs[0];
    const modified = await actor.api(`/submissions/${second.submissionId}/input`, {
      idempotencyKey: "modify-key", kind: "approve", target: secondPending.id,
      payload: { arguments: { command: "printf modified > modified.txt" } },
    }, 202);
    assert.equal(modified.inputId, `in_${secondPending.id}`);
    const secondDone = await actor.waitDone(second.submissionId);
    assert.equal(readFileSync(conversationFile(secondDone, actor.workspace, "modified.txt"), "utf8"), "modified");

    // 3. reject: tool never executes, error result returned and run continues.
    const third = await actor.api("/submissions", { requestId: "reject-1", prompt: "reject" }, 202);
    const thirdPending = (await actor.waitPending(third.submissionId)).pendingInputs[0];
    await actor.api(`/submissions/${third.submissionId}/input`, {
      idempotencyKey: "reject-key", kind: "reject", target: thirdPending.id,
      payload: { reason: "not allowed" },
    }, 202);
    const thirdDone = await actor.waitDone(third.submissionId);
    assert.equal(existsSync(conversationFile(thirdDone, actor.workspace, "rejected.txt")), false);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /approval rejected: not allowed/);

    // 4. error(expired): fail-closed, tool never executes, run continues.
    const fourth = await actor.api("/submissions", { requestId: "expire-1", prompt: "expire" }, 202);
    const fourthPending = (await actor.waitPending(fourth.submissionId)).pendingInputs[0];
    await actor.api(`/submissions/${fourth.submissionId}/input`, {
      idempotencyKey: "expire-key", kind: "error", target: fourthPending.id,
      payload: { code: "expired", message: "deadline passed" },
    }, 202);
    const fourthDone = await actor.waitDone(fourth.submissionId);
    assert.equal(existsSync(conversationFile(fourthDone, actor.workspace, "expired.txt")), false);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /approval error \(expired\): deadline passed/);
    const executions = await db.query(`SELECT call_id, policy, arguments->>'command' AS command
      FROM "${schema}".tool_executions WHERE harness_id = $1 ORDER BY call_id`, [harnessId]);
    assert.deepEqual(executions.rows, [
      { call_id: "b1", policy: "requiresManualResolution", command: "printf approved > approved.txt" },
      { call_id: "b2", policy: "requiresManualResolution", command: "printf modified > modified.txt" },
    ]);
  } finally {
    await actor.stop();
  }
});

for (const crashAgain of [false, true]) {
  test(`Pi recovers a previously approved bash call (second interruption: ${crashAgain})`, { timeout: 45000 }, async () => {
    const command = "printf x >> recovery-count; while [ ! -f finish ]; do sleep 0.05; done; printf finished";
    const mock = await scriptedMock([
      { toolCalls: [{ id: "recover-bash", name: "bash", arguments: { command: "printf wrong > wrong" } }] },
      { text: "continued" },
    ]);
    const harnessId = `recover-bash-${crashAgain}`;
    const workspace = tempWorkspace();
    const start = () => launch(harnessId, mock.url, { VELA_APPROVAL_TOOLS: "bash" }, workspace);
    const row = async () => (await db.query(`SELECT * FROM "${schema}".tool_executions WHERE harness_id = $1`, [harnessId])).rows[0];
    let actor = await start();
    try {
      const tenantId = "tenant";
      const agentId = randomUUID();
      const { submissionId } = await actor.api("/submissions", { requestId: harnessId, prompt: "run", tenantId, agentId }, 202);
      const path = `/submissions/${submissionId}/input`;
      const initial = await actor.waitPending(submissionId);
      const countFile = conversationFile(initial, workspace, "recovery-count");
      const count = () => existsSync(countFile) ? readFileSync(countFile, "utf8").length : 0;
      const approval = { idempotencyKey: "old", target: initial.pendingInputs[0].id,
        kind: "approve", payload: { arguments: { command } } };
      const receipt = await actor.api(path, approval, 202);
      await eventually(async () => count() === 1 ? true : undefined);
      await actor.stop();
      const started = await row();
      assert.equal(started.settled_at, null);
      const key = createHash("sha256").update(JSON.stringify([tenantId, agentId, "default", harnessId, "recover-bash"])).digest("hex");
      assert.equal(started.idempotency_key, key);
      actor = await start();
      const parked = await actor.waitPending(submissionId);
      const [recovery] = parked.pendingInputs;
      assert.equal(parked.state, "interrupted");
      assert.equal(recovery.kind, "tool_recovery");
      assert.equal(recovery.id, "tr_recover-bash");
      assert.notEqual(recovery.id, approval.target);
      assert.deepEqual(recovery.arguments, started.arguments);
      assert.equal(recovery.arguments.command, command);
      await actor.api("/prepare-sleep", {}, 200);
      await actor.api("/wake", {}, 200);
      assert.deepEqual((await actor.waitPending(submissionId)).pendingInputs, [recovery]);
      assert.deepEqual(await actor.api(path, approval, 202), receipt);
      await actor.api(path, { ...approval, idempotencyKey: "old-new" }, 409);
      await actor.api(path, { ...approval, target: recovery.id, idempotencyKey: "edited" }, 400);
      assert.equal(count(), 1);
      if (!crashAgain) writeFileSync(conversationFile(parked, workspace, "finish"), "");
      const retry = { idempotencyKey: "recovery", target: recovery.id, kind: "approve", payload: {} };
      const recoveryReceipt = await actor.api(path, retry, 202);
      await eventually(async () => count() === 2 ? true : undefined);
      assert.equal((await row()).recovery_attempts, 1);
      if (crashAgain) {
        await actor.stop();
        assert.equal((await row()).settled_at, null);
        actor = await start();
      }
      const completed = await actor.waitDone(submissionId);
      assert.deepEqual(completed.pendingInputs ?? [], []);
      assert.equal(count(), 2);
      const final = await row();
      assert.equal(final.idempotency_key, key);
      assert.deepEqual(final.arguments, started.arguments);
      assert.equal(final.recovery_attempts, 1);
      if (crashAgain) assert.equal(final.outcome.result.diagnostics[0].code, "interrupted");
      else assert.match(allText(mock.calls.at(-1)?.body.messages), /finished/);
      assert.deepEqual(await actor.api(path, retry, 202), recoveryReceipt);
      await actor.api(path, { ...retry, idempotencyKey: "new-key" }, 409);
    } finally { await actor.stop(); }
  });
}

for (const resumeAfterDeadline of [false, true]) {
  test(`codemode expires nested tool_recovery (deadline passed before restart: ${resumeAfterDeadline})`, { timeout: 40000 }, async () => {
    const timeoutMs = 7000;
    const mock = await scriptedMock([
      { toolCalls: [{ id: "code", name: "codemode", arguments: { code: [
        `// @options: {"timeout_ms": ${timeoutMs}}`,
        'await tools.bash({command: "printf x >> nested-count; sleep 60"});',
      ].join("\n") } }] },
      { text: "continued" },
    ]);
    const harnessId = `nested-recovery-timeout-${resumeAfterDeadline}`;
    const workspace = tempWorkspace();
    let actor = await launch(harnessId, mock.url, {}, workspace);
    try {
      const { submissionId } = await actor.api("/submissions", { requestId: harnessId, prompt: "run" }, 202);
      const before = await actor.api(`/submissions/${submissionId}`);
      const file = conversationFile(before, workspace, "nested-count");
      await eventually(async () => existsSync(file) ? true : undefined);
      const afterDeadline = Date.now() + timeoutMs + 50;
      await actor.stop();
      actor = await launch(harnessId, mock.url, {}, workspace);
      const { pendingInputs } = await actor.waitPending(submissionId);
      assert.equal(pendingInputs[0].kind, "tool_recovery");
      assert.equal(pendingInputs[0].id, "tr_code/c1");
      if (resumeAfterDeadline) {
        await actor.stop();
        await delay(Math.max(0, afterDeadline - Date.now()));
        actor = await launch(harnessId, mock.url, {}, workspace);
      }
      await actor.waitDone(submissionId);
      assert.equal(readFileSync(file, "utf8"), "x");
      const { rows } = await db.query(`SELECT name, outcome FROM "${schema}".tool_executions
        WHERE harness_id = $1 ORDER BY name`, [harnessId]);
      assert.deepEqual(rows.map((row) => row.name), ["bash", "codemode"]);
      assert.ok(rows[0].outcome, "expired nested recovery must settle before the parent ends");
      assert.equal(rows[0].outcome.result.diagnostics[0].code, "expired");
      if (resumeAfterDeadline) {
        assert.deepEqual(rows[1].outcome.result.output, [
          { type: "text", text: "Script timed out: its deadline passed while it was interrupted." },
        ]);
      }
      await actor.api(`/submissions/${submissionId}/input`, {
        target: pendingInputs[0].id, idempotencyKey: "late", kind: "approve", payload: {},
      }, 409);
    } finally { await actor.stop(); }
  });
}

test("Pi startup repairs a nested result retained by a live codemode caller", { timeout: 30000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "nested", name: "codemode", arguments: { code: [
      'await tools.bash({command: "printf completed"});',
      'await tools.wait_for_event({source: "webhook", key: "continue"});',
    ].join("\n") } }] },
    { text: "continued" },
  ]);
  const table = `"${schema}".tool_executions`;
  await db.query(`ALTER TABLE ${table} ADD CONSTRAINT fixture_nested_settle CHECK (
    harness_id <> 'nested-startup-repair' OR name <> 'bash' OR settled_at IS NULL)`);
  const workspace = tempWorkspace();
  const start = () => launch("nested-startup-repair", mock.url, {}, workspace);
  const read = async () => (await db.query(`SELECT settled_at, outcome FROM ${table}
    WHERE harness_id = 'nested-startup-repair' AND name = 'bash'`)).rows[0];
  let actor = await start();
  try {
    const { submissionId } = await actor.api("/submissions", { requestId: "nested-repair", prompt: "run" }, 202);
    const { pendingInputs } = await actor.waitPending(submissionId);
    assert.deepEqual(await read(), { settled_at: null, outcome: null });
    await actor.stop();
    await db.query(`ALTER TABLE ${table} DROP CONSTRAINT fixture_nested_settle`);
    actor = await start();
    const repaired = await read();
    assert.ok(repaired.settled_at instanceof Date);
    assert.deepEqual(repaired.outcome.result.structuredOutput, { output: "completed", exitCode: 0, truncated: false });
    await actor.api(`/submissions/${submissionId}/input`, {
      target: pendingInputs[0].id, idempotencyKey: "resume", kind: "result", payload: { output: "continue" },
    }, 202);
    await actor.waitDone(submissionId);
    assert.deepEqual(await read(), repaired);
  } finally { await actor.stop(); }
});

test("approval and park arguments over kind limits return arguments_too_large without parking", { timeout: 40000 }, async () => {
  const longApproval = "x".repeat(9 * 1024);
  const hugePrompt = "😀".repeat(32768);
  const mock = await scriptedMock([
    { toolCalls: [{ id: "big-approval", name: "bash", arguments: { command: longApproval } }] },
    { text: "approval-too-large" },
    { toolCalls: [{ id: "big-call", name: "call_agent", arguments: { agent: "analyst", prompt: hugePrompt } }] },
    { text: "call-too-large" },
  ]);
  const actor = await launch(`limits-${randomUUID().slice(0, 8)}`, mock.url, {
    VELA_APPROVAL_TOOLS: "bash",
  });
  try {
    const first = await actor.api("/submissions", { requestId: "big-approval", prompt: "big" }, 202);
    const firstDone = await actor.waitDone(first.submissionId);
    assert.equal("pendingInputs" in firstDone, false);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /arguments_too_large/);

    const second = await actor.api("/submissions", { requestId: "big-call", prompt: "big-call" }, 202);
    const secondDone = await actor.waitDone(second.submissionId);
    assert.equal("pendingInputs" in secondDone, false);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /arguments_too_large/);
    // The call_agent tool chose not to park.
    const completed = mock.calls.at(-1)!;
    assert.ok(completed);
  } finally {
    await actor.stop();
  }
});

test("call_agent / wait_for_event: parallel pending result/error, 404/400 validation, running+pending state", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    {
      toolCalls: [
        { id: "call_sub", name: "call_agent", arguments: { agent: "analyst", prompt: "summarize" } },
        { id: "call_evt", name: "wait_for_event", arguments: { source: "webhook", key: "ci:run:1" } },
      ],
    },
    { text: "parallel-finished" },
    // running bash + waiting call_agent
    {
      toolCalls: [
        { id: "call_bash", name: "bash", arguments: { command: "sleep 1; printf ok" } },
        { id: "call_park", name: "call_agent", arguments: { agent: "analyst", prompt: "while-bash-runs" } },
      ],
    },
    { text: "mixed-finished" },
  ]);
  const actor = await launch(`park-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const first = await actor.api("/submissions", { requestId: "parallel-1", prompt: "parallel" }, 202);
    const pendingRecord = await actor.waitPending(first.submissionId, 2);
    assert.equal(pendingRecord.state, "interrupted");
    assert.equal(pendingRecord.pendingInputs.length, 2);
    const subagent = pendingRecord.pendingInputs.find((entry: any) => entry.kind === "subagent_call");
    const event = pendingRecord.pendingInputs.find((entry: any) => entry.kind === "event");
    assert.ok(subagent && event);
    assert.equal(subagent.name, "call_agent");
    assert.equal(subagent.callId, "call_sub");
    assert.deepEqual(subagent.arguments, { agent: "analyst", prompt: "summarize" });
    assert.equal(event.name, "wait_for_event");
    assert.equal(event.callId, "call_evt");
    assert.deepEqual(event.arguments, { source: "webhook", key: "ci:run:1" });
    assert.equal(subagent.expiresAt, null);
    assert.equal(event.expiresAt, null);
    // Stable fields across repeated GETs.
    const again = await actor.api(`/submissions/${first.submissionId}`);
    assert.deepEqual(again.pendingInputs, pendingRecord.pendingInputs);

    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "kind-mismatch", kind: "approve", target: subagent.id, payload: {},
    }, 400);
    const resultInput = await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "result-1", kind: "result", target: subagent.id,
      payload: { output: { answer: "ok" } },
    }, 202);
    assert.equal(resultInput.inputId, `in_${subagent.id}`);
    const oneLeft = await eventually(async () => {
      const record = await actor.api(`/submissions/${first.submissionId}`);
      return record.pendingInputs?.length === 1 ? record : undefined;
    });
    assert.equal(oneLeft.pendingInputs[0].id, event.id);

    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "error-1", kind: "error", target: event.id,
      payload: { code: "cancelled", message: "event canceled" },
    }, 202);
    const firstDone = await actor.waitDone(first.submissionId);
    assert.equal("pendingInputs" in firstDone, false);
    assert.equal("state" in firstDone, false);
    const firstMessages = allText(mock.calls.at(-1)?.body.messages);
    assert.match(firstMessages, /answer/);
    assert.match(firstMessages, /cancelled: event canceled/);

    // Mixed running + pending: progress state is running with non-empty pendingInputs until the bash call ends.
    const second = await actor.api("/submissions", { requestId: "parallel-2", prompt: "mixed" }, 202);
    const mixed = await actor.waitPending(second.submissionId, 1);
    assert.equal(mixed.pendingInputs[0].kind, "subagent_call");
    const mixedRunning = await eventually(async () => {
      const record = await actor.api(`/submissions/${second.submissionId}`);
      return record.state === "running"
        && Array.isArray(record.pendingInputs)
        && record.pendingInputs.length === 1
        && record.pendingInputs[0].id === mixed.pendingInputs[0].id
        ? record
        : undefined;
    });
    assert.equal(mixedRunning.state, "running");
    const runningSnapshot = await actor.firstStreamSnapshot(
      second.submissionId,
      (snapshot) => snapshot.state === "running"
        && Array.isArray(snapshot.pendingInputs)
        && snapshot.pendingInputs.length === 1
        && snapshot.tools?.some((tool: any) => tool.name === "bash"),
      );
    assert.equal(runningSnapshot.state, "running");
    assert.ok(runningSnapshot.pendingInputs.length === 1);
    // Resolve before/while bash completes; run still completes.
    await actor.api(`/submissions/${second.submissionId}/input`, {
      idempotencyKey: "result-mixed", kind: "result", target: mixed.pendingInputs[0].id,
      payload: { output: "mixed-output" },
    }, 202);
    await actor.waitDone(second.submissionId);
  } finally {
    await actor.stop();
  }
});

test("pending ownership with followUp and prepare-sleep/wake stability", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "call_owner", name: "call_agent", arguments: { agent: "analyst", prompt: "owner" } }] },
    { text: "owner-final" },
    { text: "followup-final" },
  ]);
  const harnessId = `owner-${randomUUID().slice(0, 8)}`;
  let actor = await launch(harnessId, mock.url);
  try {
    const first = await actor.api("/submissions", { requestId: "owner-1", prompt: "owner prompt" }, 202);
    const pendingRecord = await actor.waitPending(first.submissionId, 1);
    assert.equal(pendingRecord.state, "interrupted");
    const before = pendingRecord.pendingInputs;
    const followUp = await actor.api("/submissions", { requestId: "followup-1", prompt: "follow up" }, 202);
    const followRecord = await actor.api(`/submissions/${followUp.submissionId}`);
    assert.equal(followRecord.status, "queued");
    assert.equal(followRecord.state, "waiting");
    assert.equal("pendingInputs" in followRecord, false);

    // prepare-sleep succeeds while all in-flight work is interrupted waiting on Vela pending.
    const slept = await actor.api("/prepare-sleep", {}, 200);
    assert.equal(slept.state, "sleeping");
    // wake reopens the harness; pending inputs are byte-for-byte stable.
    const woken = await actor.api("/wake", {});
    assert.ok(woken.epoch > slept.epoch);
    const afterWake = await actor.waitPending(first.submissionId, 1);
    assert.equal(afterWake.state, "interrupted");
    assert.deepEqual(afterWake.pendingInputs, before);
    assert.equal("pendingInputs" in await actor.api(`/submissions/${followUp.submissionId}`), false);

    await actor.api(`/submissions/${first.submissionId}/input`, {
      idempotencyKey: "owner-result", kind: "result", target: before[0].id,
      payload: { output: "owner-output" },
    }, 202);
    const firstDone = await actor.waitDone(first.submissionId);
    assert.equal(firstDone.status, "done");
    assert.equal("state" in firstDone, false);
    // The queued follow-up runs afterwards and completes on its own.
    const followDone = await actor.waitDone(followUp.submissionId);
    assert.equal(followDone.status, "done");
    assert.equal("state" in followDone, false);
  } finally {
    await actor.stop();
  }
});


test("Pi resumes and runs input children using their original verified config bytes", { timeout: 40000 }, async () => {
  let finishParent!: () => void;
  const parentAnswer = new Promise<void>((resolve) => { finishParent = resolve; });
  const revisionBytes = '{"instructions":" Rules ","prompt":"你好"}';
  const configured = { bytes: revisionBytes, digest: `sha256:${createHash("sha256").update(revisionBytes).digest("hex")}` };
  const mock = await scriptedMock([
    { toolCalls: [{ id: "config_wait", name: "call_agent", arguments: { agent: "analyst", prompt: "wait" } }] },
    async () => { await parentAnswer; return { text: "parent" }; },
    { text: "empty" }, { text: "child" }, { text: "plain" }, { text: "plain child" }, { text: "space" },
  ]);
  const harnessId = "config-wake";
  const configDir = tempWorkspace();
  const mount = async ({ bytes, digest }: typeof EMPTY_CONFIG) => {
    const file = join(configDir, "revisions", digest.replace(":", "-"), "config.json");
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, bytes);
    return file;
  };
  const mounted = await mount(configured);
  await mount(EMPTY_CONFIG);
  const env = { VELA_PI_CONFIG_REVISION: "verify", VELA_CONFIG_DIR: configDir };
  let actor = await launch(harnessId, mock.url, env);
  try {
    const config = { revisionId: "pinned", digest: configured.digest };
    const parent = await actor.api("/submissions", { requestId: "parent", prompt: "parent", config }, 202);
    const path = `/submissions/${parent.submissionId}`;
    const pending = (await actor.waitPending(parent.submissionId)).pendingInputs[0];
    await writeFile(mounted, EMPTY_CONFIG.bytes);
    assert.equal((await actor.api("/prepare-sleep", {})).state, "sleeping");
    assert.equal((await actor.api("/wake", {})).state, "ready");
    assert.deepEqual((await actor.waitPending(parent.submissionId)).config, config);

    await actor.stop();
    actor = await launch(harnessId, mock.url, env);
    const pendingAfterRestart = await actor.waitPending(parent.submissionId);
    assert.deepEqual(pendingAfterRestart.config, config);
    assert.equal(pendingAfterRestart.pendingInputs[0].id, pending.id);
    await actor.api(`${path}/input`, {
      idempotencyKey: "resolved", kind: "result", target: pending.id, payload: { output: "ready" },
    }, 202);
    await mock.waitForCalls(2);
    const steer = await actor.api(`${path}/input`, {
      idempotencyKey: "late-steer", kind: "message", payload: { text: "late-steer", mode: "steer" },
    }, 202);
    assert.equal("createdSubmissionId" in steer, false);
    const emptyConfig = { revisionId: "new", digest: EMPTY_CONFIG.digest };
    const empty = await actor.api("/submissions", { requestId: "empty", prompt: "empty", config: emptyConfig }, 202);
    const input = { idempotencyKey: "child", kind: "message", payload: { text: "child" } };
    const child = await actor.api(`${path}/input`, input, 202);
    assert.equal(child.submissionId, parent.submissionId);
    assert.equal(typeof child.createdSubmissionId, "number");
    assert.deepEqual((await actor.api(`/submissions/${child.createdSubmissionId}`)).config, config);
    const plain = await actor.api("/submissions", { requestId: "plain", prompt: "plain" }, 202);
    const plainChild = await actor.api(`/submissions/${plain.submissionId}/input`, input, 202);
    finishParent();
    await actor.waitDone(parent.submissionId);
    assert.deepEqual(await actor.api(`${path}/input`, {
      ...input, payload: { ...input.payload, mode: "followUp" },
    }, 202), child);
    assert.deepEqual((await actor.waitDone(child.createdSubmissionId)).config, config);
    assert.deepEqual((await actor.waitDone(empty.submissionId)).config, emptyConfig);
    assert.equal("config" in await actor.waitDone(plainChild.createdSubmissionId), false);
    const spaceBytes = '{"instructions":" ","prompt":""}';
    const spaceDigest = `sha256:${createHash("sha256").update(spaceBytes).digest("hex")}`;
    await mount({ bytes: spaceBytes, digest: spaceDigest });
    const space = await actor.api("/submissions", {
      requestId: "space", prompt: "user", config: { revisionId: "space", digest: spaceDigest },
    }, 202);
    await actor.waitDone(space.submissionId);
    const configPrompt = (call: (typeof mock.calls)[number]) => {
      const messages = call.body.messages as { role: string; content: string }[];
      return messages.find(({ role }) => role === "system")?.content ?? "";
    };
    const pinned = "<vela-config>\n Rules \n\n你好\n</vela-config>";
    assert.deepEqual(mock.calls.map((call) => configPrompt(call).match(/<vela-config>.*?<\/vela-config>/s)?.[0]),
      [pinned, pinned, undefined, pinned, undefined, undefined, "<vela-config>\n \n</vela-config>"]);
    assert.deepEqual((mock.calls[0]!.body.messages as { role: string; content: unknown }[])
      .filter(({ role }) => role === "user"), [{ role: "user", content: "parent" }]);
    assert.match(JSON.stringify(mock.calls[2]?.body.messages), /late-steer/);
  } finally {
    finishParent();
    await actor.stop();
  }
});

test("Pi recovers a pre-upgrade snapshot and pins text and tool policy for its new child", async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "old_config", name: "call_agent", arguments: { agent: "analyst", prompt: "wait" } }] },
    { text: "resumed" },
    { text: "child" },
  ]);
  const harnessId = "config-pre-upgrade";
  const configDir = tempWorkspace();
  const bytes = '{"instructions":"rules","prompt":"context","toolConfig":{"deny":["bash"]}}';
  const digest = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
  const mounted = join(configDir, "revisions", digest.replace(":", "-"), "config.json");
  await mkdir(dirname(mounted), { recursive: true });
  await writeFile(mounted, bytes);
  const env = { VELA_PI_CONFIG_REVISION: "verify", VELA_CONFIG_DIR: configDir };
  let actor = await launch(harnessId, mock.url, env);
  try {
    const config = { revisionId: "old", digest };
    const { submissionId } = await actor.api("/submissions", { requestId: "old", prompt: "user", config }, 202);
    const { pendingInputs: [pending] } = await actor.waitPending(submissionId);
    await actor.stop();
    const result = await db.query(`
      UPDATE "${schema}".document_revisions r SET content = r.content - 'applicationVersion' - 'toolPolicy'
      FROM "${schema}".documents d
      WHERE r.harness_id = d.harness_id AND r.document_id = d.id
        AND d.harness_id = $1 AND d.kind = 'vela.submission-config' AND d.key_value = $2
    `, [harnessId, String(submissionId)]);
    assert.equal(result.rowCount, 1);
    rmSync(mounted);

    actor = await launch(harnessId, mock.url, env);
    assert.deepEqual((await actor.waitPending(submissionId)).config, config);
    const child = await actor.api(`/submissions/${submissionId}/input`, {
      idempotencyKey: "child", kind: "message", payload: { text: "child", mode: "followUp" },
    }, 202);
    await actor.api(`/submissions/${submissionId}/input`, {
      idempotencyKey: "resolved", kind: "result", target: pending.id, payload: { output: "ready" },
    }, 202);
    assert.deepEqual((await actor.waitDone(submissionId)).config, config);
    assert.deepEqual((await actor.waitDone(child.createdSubmissionId)).config, config);
    const systemText = (index: number) => {
      const messages = mock.calls[index]!.body.messages as { role: string; content: string }[];
      return messages.find(({ role }) => role === "system")?.content ?? "";
    };
    const offersBash = (index: number) => {
      const tools = mock.calls[index]!.body.tools as { function: { name: string } }[];
      return tools.some((tool) => tool.function.name === "bash");
    };
    assert.match(systemText(1), /<vela-config>\ncontext\n\nrules\n<\/vela-config>/);
    assert.equal(offersBash(1), true);
    assert.match(systemText(2), /<vela-config>\nrules\n\ncontext\n<\/vela-config>/);
    assert.equal(offersBash(2), false);
  } finally {
    await actor.stop();
  }
});

test("approval pending survives prepare-sleep/wake (gate re-run is idempotent)", { timeout: 40000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "gate_bash", name: "bash", arguments: { command: "printf gate > gate.txt" } }] },
    { text: "gate-final" },
  ]);
  const actor = await launch(`approval-wake-${randomUUID().slice(0, 8)}`, mock.url, {
    VELA_APPROVAL_TOOLS: "bash",
  });
  try {
    const submitted = await actor.api("/submissions", { requestId: "gate-1", prompt: "gate" }, 202);
    const before = (await actor.waitPending(submitted.submissionId)).pendingInputs;
    const slept = await actor.api("/prepare-sleep", {}, 200);
    assert.equal(slept.state, "sleeping");
    await actor.api("/wake", {});
    const after = await actor.waitPending(submitted.submissionId);
    assert.deepEqual(after.pendingInputs, before);
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "gate-approve", kind: "approve", target: before[0].id, payload: {},
    }, 202);
    const done = await actor.waitDone(submitted.submissionId);
    assert.equal(readFileSync(conversationFile(done, actor.workspace, "gate.txt"), "utf8"), "gate");
  } finally {
    await actor.stop();
  }
});

test("codemode times out nested pendings durably before ending the parent", { timeout: 40000 }, async () => {
  await db.query(`
    CREATE TABLE "${schema}".nested_expiry_probe (task_id bigint PRIMARY KEY, code text NOT NULL);
    CREATE FUNCTION "${schema}".record_nested_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
    DECLARE
      code text := NEW.record #>> '{memos,pi.signal.vela.pending-input/resolution,value,payload,code}';
    BEGIN
      IF code IS NOT NULL THEN
        INSERT INTO "${schema}".nested_expiry_probe VALUES (NEW.id, code) ON CONFLICT DO NOTHING;
      END IF;
      RETURN NEW;
    END $$;
    CREATE TRIGGER record_nested_expiry AFTER UPDATE ON "${schema}".tasks
      FOR EACH ROW WHEN (NEW.harness_id = 'nested-timeout')
      EXECUTE FUNCTION "${schema}".record_nested_expiry();
  `);
  const mock = await scriptedMock([
    { toolCalls: [{ id: "parent", name: "codemode", arguments: {
      code: [
        '// @options: {"timeout_ms": 5000, "max_output_tokens": 0}',
        'await Promise.all(["answered", "first", "second"].map(key => tools.wait_for_event({ source: "webhook", key })));',
      ].join("\n"),
    } }] },
    { text: "continued" },
  ]);
  const harnessId = "nested-timeout";
  const actor = await launch(harnessId, mock.url);
  const { submissionId } = await actor.api("/submissions", { requestId: harnessId, prompt: "wait" }, 202);
  const path = `/submissions/${submissionId}/input`;
  const { pendingInputs } = await actor.waitPending(submissionId, 3);
  const answered = pendingInputs.find((pending: any) => pending.arguments.key === "answered");
  const unanswered = pendingInputs.filter((pending: any) => pending !== answered);
  const input = (target: string, idempotencyKey: string) => ({
    target, idempotencyKey, kind: "result", payload: { output: "event delivered" },
  });
  const original = input(answered.id, "answer");
  const receipt = await actor.api(path, original, 202);
  await actor.waitDone(submissionId);

  const { rows } = await db.query(`SELECT t.record #>> '{state,outcome,status}' AS status, p.code
    FROM "${schema}".tasks t LEFT JOIN "${schema}".nested_expiry_probe p ON p.task_id = t.id
    WHERE t.harness_id = $1 AND t.id = ANY($2::bigint[])`,
    [harnessId, unanswered.map((pending: any) => pending.id.slice(3))]);
  assert.equal(rows.length, 2);
  for (const row of rows) assert.deepEqual(row, { status: "completed", code: "expired" });

  await terminate(actor.child);
  const restarted = await launch(harnessId, mock.url, {}, actor.workspace);
  try {
    assert.deepEqual(await restarted.api(path, original, 202), receipt);
    for (const pending of unanswered) {
      assert.deepEqual(await restarted.api(path, input(pending.id, "late"), 409), { error: "input already resolved" });
    }
  } finally {
    await terminate(restarted.child);
  }
});

describe("codemode non-timeout exit", () => {
  const expiry = { code: "expired", message: "parent tool exited before resolving the pending input" };
  const eventInput = (target: string, idempotencyKey: string) => ({
    target, idempotencyKey, kind: "result", payload: { output: "event delivered" },
  });

  before(async () => {
    // Terminal Pi tasks drop their signal memos. Record the committed decision for inspection.
    await db.query(`
      CREATE TABLE "${schema}".nested_exit_signals (
        harness_id text NOT NULL, task_id bigint NOT NULL, value jsonb NOT NULL,
        PRIMARY KEY (harness_id, task_id)
      );
      CREATE FUNCTION "${schema}".record_nested_exit_signal() RETURNS trigger LANGUAGE plpgsql AS $$
      DECLARE
        decision jsonb := COALESCE(
          NEW.record #> '{memos,pi.signal.vela.pending-input/resolution,value}',
          NEW.record #> '{memos,pi.signal.vela.pending-input/approval,value}',
          NEW.record #> '{memos,pi.signal.vela.pending-input/tool_recovery,value}');
      BEGIN
        IF decision IS NOT NULL THEN
          INSERT INTO "${schema}".nested_exit_signals VALUES (NEW.harness_id, NEW.id, decision) ON CONFLICT DO NOTHING;
        END IF;
        RETURN NEW;
      END $$;
      CREATE TRIGGER record_nested_exit_signal AFTER UPDATE ON "${schema}".tasks
        FOR EACH ROW WHEN (NEW.harness_id LIKE 'nested-exit-%')
        EXECUTE FUNCTION "${schema}".record_nested_exit_signal();
    `);
  });

  async function nestedDecision(harnessId: string, pending: PendingInput) {
    const { rows } = await db.query(`SELECT t.record #>> '{state,outcome,status}' AS status, s.value
      FROM "${schema}".tasks t LEFT JOIN "${schema}".nested_exit_signals s ON (s.harness_id, s.task_id) = (t.harness_id, t.id)
      WHERE t.harness_id = $1 AND t.record #>> '{input,call,id}' = $2`, [harnessId, pending.callId]);
    assert.equal(rows.length, 1);
    return rows[0];
  }

  for (const kind of ["event", "tool_approval", "tool_recovery"] as const) {
    for (const exit of ["return", "throw"] as const) {
      test(`${exit} durably expires nested ${kind} across restart`, { timeout: 60000 }, async () => {
        const harnessId = `nested-exit-${exit}-${kind}`;
        const code = [
          '// @options: {"timeout_ms": 30000}',
          kind === "event" ? 'void tools.wait_for_event({source:"webhook",key:"nested"});'
            : kind === "tool_approval" ? 'void tools.bash({command:"printf x >> marker"});'
            : 'void tools.bash({command:"printf x >> marker; sleep 40"});',
          'await tools.wait_for_event({source:"webhook",key:"gate"});',
          exit === "return" ? 'return "early exit";' : 'throw new Error("script failed");',
        ].join("\n");
        const mock = await scriptedMock([{ toolCalls: [
          { id: "code", name: "codemode", arguments: { code } },
          { id: "peer", name: "wait_for_event", arguments: { source: "webhook", key: "peer" } },
        ] }, { text: "continued" }]);
        const workspace = tempWorkspace();
        const start = () => launch(harnessId, mock.url,
          { VELA_APPROVAL_TOOLS: kind === "tool_approval" ? "bash" : "" }, workspace);
        let actor = await start();
        try {
          const { submissionId } = await actor.api("/submissions", { requestId: harnessId, prompt: "run" }, 202);
          const path = `/submissions/${submissionId}`;
          const marker = conversationFile(await actor.api(path), workspace, "marker");
          if (kind === "tool_recovery") {
            await eventually(async () => existsSync(marker) ? true : undefined);
            await actor.stop();
            actor = await start();
          }

          const { pendingInputs } = await actor.waitPending(submissionId, 3) as { pendingInputs: PendingInput[] };
          const gate = pendingInputs.find((p) => p.arguments.key === "gate");
          const peer = pendingInputs.find((p) => p.arguments.key === "peer");
          const child = pendingInputs.find((p) => p !== gate && p !== peer);
          assert.ok(gate && peer && child);
          assert.equal(child.kind, kind);
          const original = eventInput(gate.id, "gate");
          const receipt = await actor.api(path + "/input", original, 202);
          const parent = await eventually(async () => {
            const { rows } = await db.query(`SELECT outcome FROM "${schema}".tool_executions
              WHERE harness_id = $1 AND name = 'codemode'`, [harnessId]);
            return rows[0]?.outcome?.result;
          });
          assert.equal(Boolean(parent.isError), exit === "throw");
          assert.match(allText(parent.output), exit === "throw" ? /script failed/ : /early exit/);
          assert.deepEqual(await nestedDecision(harnessId, child), {
            status: "completed",
            value: { kind: "error", idempotencyKey: `expired_${child.id}`, payload: expiry },
          });
          const { rows: executions } = await db.query(`SELECT outcome, recovery_attempts
            FROM "${schema}".tool_executions WHERE harness_id = $1 AND name = 'bash'`, [harnessId]);
          if (kind === "tool_recovery") {
            assert.equal(executions.length, 1);
            assert.deepEqual(executions[0].outcome.result.diagnostics[0], { severity: "error", ...expiry });
            assert.equal(executions[0].recovery_attempts, 0);
            assert.equal(readFileSync(marker, "utf8"), "x");
          } else {
            assert.deepEqual(executions, []);
            assert.equal(existsSync(marker), false);
          }

          const assertResolved = async (key: string) => {
            const late = kind === "event" ? eventInput(child.id, key) : {
              target: child.id, idempotencyKey: key, kind: "approve", payload: {},
            };
            assert.deepEqual(await actor.api(path + "/input", late, 409), { error: "input already resolved" });
            assert.deepEqual(await actor.api(path + "/input", original, 202), receipt);
          };
          await assertResolved("before-restart");
          await actor.stop();
          actor = await start();
          const reopened = await actor.waitPending(submissionId);
          assert.equal(reopened.state, "interrupted");
          assert.deepEqual(reopened.pendingInputs, [peer]);
          await assertResolved("after-restart");
          await actor.api(path + "/input", eventInput(peer.id, "peer"), 202);
          assert.deepEqual((await actor.waitDone(submissionId)).pendingInputs ?? [], []);
          await assertResolved("after-done");
        } finally {
          await actor.stop();
        }
      });
    }
  }

  test("preserves the first committed input when an external result races parent expiry", { timeout: 40000 }, async () => {
    const harnessId = "nested-exit-race";
    const mock = await scriptedMock([{ toolCalls: [{ id: "code", name: "codemode", arguments: {
      code: [
        'void tools.wait_for_event({source:"webhook",key:"answered"});',
        'void tools.wait_for_event({source:"webhook",key:"racing"});',
        'await tools.wait_for_event({source:"webhook",key:"gate"});',
        'return "early exit";',
      ].join("\n"),
    } }] }, { text: "continued" }]);
    const workspace = tempWorkspace();
    const start = () => launch(harnessId, mock.url, {}, workspace);
    let actor = await start();
    try {
      const { submissionId } = await actor.api("/submissions", { requestId: harnessId, prompt: "run" }, 202);
      const path = `/submissions/${submissionId}/input`;
      const { pendingInputs } = await actor.waitPending(submissionId, 3) as { pendingInputs: PendingInput[] };
      const answered = pendingInputs.find((p) => p.arguments.key === "answered");
      const racing = pendingInputs.find((p) => p.arguments.key === "racing");
      const gate = pendingInputs.find((p) => p.arguments.key === "gate");
      assert.ok(answered && racing && gate);
      const original = eventInput(answered.id, "answer-first");
      const receipt = await actor.api(path, original, 202);
      const simultaneous = eventInput(racing.id, "answer-race");
      const [, response] = await Promise.all([
        actor.api(path, eventInput(gate.id, "gate"), 202),
        fetch(actor.base + path, {
          method: "POST",
          headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
          body: JSON.stringify(simultaneous),
          signal: AbortSignal.timeout(15000),
        }),
      ]);
      const body = await response.json();
      await actor.waitDone(submissionId);
      const { target: _target, ...originalSignal } = original;
      assert.deepEqual((await nestedDecision(harnessId, answered)).value, originalSignal);
      const winningSignal = (await nestedDecision(harnessId, racing)).value;
      await actor.stop();
      actor = await start();
      assert.deepEqual(await actor.api(path, original, 202), receipt);
      assert.deepEqual(await actor.api(path, eventInput(racing.id, "new-key"), 409), { error: "input already resolved" });
      if (response.status === 202) {
        const { target: _racingTarget, ...sentSignal } = simultaneous;
        assert.deepEqual(winningSignal, sentSignal);
        assert.deepEqual(await actor.api(path, simultaneous, 202), body);
      } else {
        assert.equal(response.status, 409);
        assert.deepEqual(body, { error: "input already resolved" });
        assert.deepEqual(winningSignal, {
          kind: "error", idempotencyKey: `expired_${racing.id}`, payload: expiry,
        });
      }
    } finally {
      await actor.stop();
    }
  });
});

test("prepare-sleep is still 409 while work is running", { timeout: 30000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "slow", name: "bash", arguments: { command: "sleep 2" } }] },
    { text: "late" },
  ]);
  const actor = await launch(`busy-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const submitted = await actor.api("/submissions", { requestId: "busy-1", prompt: "busy" }, 202);
    await actor.firstStreamSnapshot(
      submitted.submissionId,
      (snapshot) => snapshot.state === "running"
        && snapshot.tools?.some((tool: any) => tool.name === "bash"),
    );
    await actor.api("/prepare-sleep", {}, 409);
    await actor.waitDone(submitted.submissionId);
  } finally {
    await actor.stop();
  }
});

test("cancel during pending: terminal unanswered, pending cleared, old replay 202, new key 409", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "call_cancel", name: "call_agent", arguments: { agent: "analyst", prompt: "cancel me" } }] },
    { text: "should-not-arrive" },
  ]);
  const actor = await launch(`cancel-pending-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const submitted = await actor.api("/submissions", { requestId: "cancel-pending-1", prompt: "cancel" }, 202);
    const pending = (await actor.waitPending(submitted.submissionId)).pendingInputs[0];
    const cancelled = await actor.api(`/submissions/${submitted.submissionId}/cancel`, { reason: "stop" }, 202);
    assert.deepEqual(cancelled, {
      submissionId: submitted.submissionId,
      cancel: { state: "already_placed" },
    });
    const terminal = await eventually(async () => {
      const record = await actor.api(`/submissions/${submitted.submissionId}`);
      return record.status === "unanswered" ? record : undefined;
    });
    assert.equal(terminal.reason, "aborted");
    assert.equal("pendingInputs" in terminal, false);
    assert.equal("state" in terminal, false);
    // No prior receipt exists, but the target was a known resolved pending of this submission.
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "new-after-cancel", kind: "result", target: pending.id,
      payload: { output: "late" },
    }, 409);
  } finally {
    await actor.stop();
  }
});

test("GET state with durable pending off: running, queued waiting, terminal omitted", { timeout: 40000 }, async () => {
  const mock = await scriptedMock([
    { text: "slow-off-final", delayMs: 800 },
    { text: "queued-off-final" },
  ]);
  const actor = await launch(`off-state-${randomUUID().slice(0, 8)}`, mock.url, {
    VELA_DURABLE_PENDING: "0",
  });
  try {
    const first = await actor.api("/submissions", { requestId: "off-state-1", prompt: "slow" }, 202);
    await mock.waitForCalls(1);
    const running = await actor.api(`/submissions/${first.submissionId}`);
    assert.equal(running.status, "placed");
    assert.equal(running.state, "running");
    assert.equal("pendingInputs" in running, false);

    const second = await actor.api("/submissions", { requestId: "off-state-2", prompt: "queued" }, 202);
    const queued = await actor.api(`/submissions/${second.submissionId}`);
    assert.equal(queued.status, "queued");
    assert.equal(queued.state, "waiting");
    assert.equal("pendingInputs" in queued, false);

    const firstDone = await actor.waitDone(first.submissionId);
    assert.equal("state" in firstDone, false);
    const secondDone = await actor.waitDone(second.submissionId);
    assert.equal("state" in secondDone, false);
  } finally {
    await actor.stop();
  }
});

test("VELA_DURABLE_PENDING off: park tools are absent and approval tools fail closed", { timeout: 40000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "denied-bash", name: "bash", arguments: { command: "printf denied > denied.txt" } }] },
    { text: "denied continued" },
    { toolCalls: [{ id: "denied-call", name: "call_agent", arguments: { agent: "analyst", prompt: "no" } }] },
    { text: "call continued" },
  ]);
  const actor = await launch(`disabled-${randomUUID().slice(0, 8)}`, mock.url, {
    VELA_DURABLE_PENDING: "0",
    VELA_APPROVAL_TOOLS: "bash",
  });
  try {
    const caps = await actor.api("/capabilities");
    assert.equal("approvals" in caps.features, false);
    assert.equal("subagentCalls" in caps.features, false);
    assert.equal("eventWaits" in caps.features, false);
    assert.equal("inputInjection" in caps.features, false);
    assert.equal(caps.features.artifacts, true);
    assert.deepEqual(await actor.api("/submissions/1/input", {
      idempotencyKey: "off-message", kind: "message", payload: { text: "hi" },
    }, 501), { error: "not supported" });
    const first = await actor.api("/submissions", { requestId: "disabled-1", prompt: "run bash" }, 202);
    const done = await actor.waitDone(first.submissionId);
    assert.equal(done.status, "done");
    assert.equal("pendingInputs" in done, false);
    assert.equal(existsSync(conversationFile(done, actor.workspace, "denied.txt")), false);
    // The tool list offered to the model never includes the parked tools while the switch is off.
    const toolNames = ((mock.calls[0]?.body.tools ?? []) as Array<{ function?: { name?: string }; name?: string }>)
      .map((tool) => tool.function?.name ?? tool.name);
    assert.equal(toolNames.includes("call_agent"), false);
    assert.equal(toolNames.includes("wait_for_event"), false);
    const tools = await actor.api(`/submissions/${first.submissionId}/tools`);
    assert.equal(tools.tools.length, 1);
    assert.equal(tools.tools[0].isError, true);
    assert.equal(tools.tools[0].status, "error");
    assert.match(tools.tools[0].error ?? "", /approval required for bash, but durable pending is not enabled/);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /approval_required/);

    const second = await actor.api("/submissions", { requestId: "disabled-2", prompt: "call agent" }, 202);
    const secondDone = await actor.waitDone(second.submissionId);
    assert.equal(secondDone.status, "done");
    assert.equal("pendingInputs" in secondDone, false);
    assert.match(allText(mock.calls.at(-1)?.body.messages), /not available|call_agent/);
  } finally {
    await actor.stop();
  }
});

test("input target semantics: ordinary task and other-submission pending are 404", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "normal-bash", name: "bash", arguments: { command: "printf normal" } }] },
    { text: "normal done" },
    { toolCalls: [{ id: "owner-call", name: "call_agent", arguments: { agent: "analyst", prompt: "owner" } }] },
    { text: "owner done" },
    { text: "followup done" },
  ]);
  const harnessId = `targets-${randomUUID().slice(0, 8)}`;
  const actor = await launch(harnessId, mock.url);
  try {
    const normal = await actor.api("/submissions", { requestId: "normal-1", prompt: "normal" }, 202);
    await actor.waitDone(normal.submissionId);
    const taskRow = await db.query(
      `SELECT id FROM "${schema}".tasks WHERE harness_id = $1 AND kind = 'pi.tool' ORDER BY id DESC LIMIT 1`,
      [harnessId],
    );
    const normalTaskId = Number(taskRow.rows[0]?.id);
    assert.ok(Number.isSafeInteger(normalTaskId) && normalTaskId > 0);
    await actor.api(`/submissions/${normal.submissionId}/input`, {
      idempotencyKey: "ordinary-task", kind: "approve",
      target: `pi_${normalTaskId}`, payload: {},
    }, 404);

    const owner = await actor.api("/submissions", { requestId: "owner-1", prompt: "owner" }, 202);
    const pending = (await actor.waitPending(owner.submissionId)).pendingInputs[0];
    const followUp = await actor.api("/submissions", { requestId: "followup-1", prompt: "follow up" }, 202);
    // The queued follow-up submission does not own the pending and cannot /input it.
    await actor.api(`/submissions/${followUp.submissionId}/input`, {
      idempotencyKey: "other-submission", kind: "result", target: pending.id, payload: { output: "x" },
    }, 404);
    await actor.api(`/submissions/${followUp.submissionId}/input`, {
      idempotencyKey: "other-message", kind: "message", target: pending.id, payload: { text: "x" },
    }, 404);
    const proto = await actor.api(`/submissions/${owner.submissionId}/input`, {
      idempotencyKey: "__proto__", kind: "result", target: pending.id, payload: { output: "ok" },
    }, 202);
    assert.equal(proto.inputId, `in_${pending.id}`);
    const protoReplay = await actor.api(`/submissions/${owner.submissionId}/input`, {
      idempotencyKey: "__proto__", kind: "result", target: pending.id, payload: { output: "ok" },
    }, 202);
    assert.deepEqual(protoReplay, proto);
    await actor.api(`/submissions/${owner.submissionId}/input`, {
      idempotencyKey: "__proto__", kind: "result", target: pending.id, payload: { output: "different" },
    }, 409);
    await actor.waitDone(owner.submissionId);
    await actor.waitDone(followUp.submissionId);
    // Once call_agent is terminal, its task has no checkpoint/memos; another submission must
    // still get 404 for that finished pending (tombstone/receipt is per owning submission).
    await actor.api(`/submissions/${followUp.submissionId}/input`, {
      idempotencyKey: "other-submission-finished", kind: "result", target: pending.id, payload: { output: "x" },
    }, 404);
  } finally {
    await actor.stop();
  }
});

test("real PostgreSQL: pending survives process restart and /input completes; receipts survive cancel", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "call_restart", name: "call_agent", arguments: { agent: "analyst", prompt: "restart" } }] },
    { text: "restart-final" },
    { toolCalls: [{ id: "call_second", name: "call_agent", arguments: { agent: "analyst", prompt: "receipt" } }] },
    { text: "delayed", delayMs: 5000 },
  ]);
  const harnessId = `restart-${randomUUID().slice(0, 8)}`;
  const workspace = tempWorkspace();
  let actor = await launch(harnessId, mock.url, {}, workspace);
  let pendingSnapshot: any;
  let submissionId: number;
  try {
    const submitted = await actor.api("/submissions", { requestId: "restart-1", prompt: "restart" }, 202);
    submissionId = submitted.submissionId;
    pendingSnapshot = (await actor.waitPending(submissionId)).pendingInputs;
    await terminate(actor.child, "SIGKILL");
    await eventually(async () => {
      const result = await db.query(
        `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = $1`,
        [harnessId],
      );
      return result.rows[0]?.expired ? true : undefined;
    });
    actor = await launch(harnessId, mock.url, {}, workspace);
    const reopened = await actor.api(`/submissions/${submissionId}`);
    assert.equal(reopened.state, "interrupted");
    assert.deepEqual(reopened.pendingInputs, pendingSnapshot);
    await actor.api(`/submissions/${submissionId}/input`, {
      idempotencyKey: "restart-result", kind: "result", target: pendingSnapshot[0].id,
      payload: { output: "resumed" },
    }, 202);
    const done = await actor.waitDone(submissionId);
    assert.equal(done.status, "done");
    assert.equal("pendingInputs" in done, false);
    assert.equal("state" in done, false);

    // A second submission resolves its pending and is then cancelled while the follow-up model call runs.
    const second = await actor.api("/submissions", { requestId: "restart-2", prompt: "receipt" }, 202);
    const secondPending = (await actor.waitPending(second.submissionId)).pendingInputs[0];
    const accepted = await actor.api(`/submissions/${second.submissionId}/input`, {
      idempotencyKey: "old-key", kind: "result", target: secondPending.id,
      payload: { output: "accepted" },
    }, 202);
    await actor.api(`/submissions/${second.submissionId}/cancel`, { reason: "stop" }, 202);
    await eventually(async () => {
      const record = await actor.api(`/submissions/${second.submissionId}`);
      return record.status === "unanswered" ? record : undefined;
    });
    assert.deepEqual(await actor.api(`/submissions/${second.submissionId}/input`, {
      idempotencyKey: "old-key", kind: "result", target: secondPending.id,
      payload: { output: "accepted" },
    }, 202), accepted);
    await actor.api(`/submissions/${second.submissionId}/input`, {
      idempotencyKey: "fresh-key", kind: "result", target: secondPending.id,
      payload: { output: "different" },
    }, 409);
  } finally {
    await actor.stop();
  }
});

test("real PostgreSQL: reopening with the production registry causes no tool-schema drift", { timeout: 60000 }, async () => {
  const mock = await scriptedMock([
    { toolCalls: [{ id: "probe-1", name: "bash", arguments: { command: "printf one" } }] },
    { text: "first-done" },
    { toolCalls: [{ id: "probe-2", name: "bash", arguments: { command: "printf two" } }] },
    { text: "second-done" },
  ]);
  const harnessId = `schema-${randomUUID().slice(0, 8)}`;
  let actor = await launch(harnessId, mock.url);
  try {
    const first = await actor.api("/submissions", { requestId: "schema-1", prompt: "one" }, 202);
    await actor.waitDone(first.submissionId);
    const before = await db.query(
      `SELECT COALESCE(MAX(id), 0) AS max_id FROM "${schema}".entries WHERE harness_id = $1`,
      [harnessId],
    );
    const maxBefore = Number(before.rows[0].max_id);
    await actor.stop();
    actor = await launch(harnessId, mock.url);
    const second = await actor.api("/submissions", { requestId: "schema-2", prompt: "two" }, 202);
    await actor.waitDone(second.submissionId);
    const after = await db.query(
      `SELECT id, record FROM "${schema}".entries WHERE harness_id = $1 AND id > $2 AND record->>'kind' = 'pi.system' ORDER BY id`,
      [harnessId, maxBefore],
    );
    const drift = after.rows.filter((row) => {
      const message = row.record?.model?.[0];
      return (Array.isArray(message?.toolsRemoved) && message.toolsRemoved.length > 0)
        || (Array.isArray(message?.toolsAdded) && message.toolsAdded.length > 0);
    });
    assert.deepEqual(drift, [], `unexpected tool schema drift entries: ${JSON.stringify(drift).slice(0, 1000)}`);
  } finally {
    await actor.stop();
  }
});


test("message input: steer injects into a busy run and replays idempotently", { timeout: 45000 }, async () => {
  const marker = `steer-${randomUUID().slice(0, 8)}`;
  const mock = await scriptedMock([
    { toolCalls: [{ id: "steer_bash", name: "bash", arguments: { command: "sleep 1; printf steered > steer.txt" } }] },
    (call) => ({
      text: JSON.stringify(call.body.messages).includes(marker)
        ? `steer-seen-${marker}`
        : `steer-missing-${marker}`,
    }),
  ]);
  const actor = await launch(`msg-steer-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.inputInjection, "steer+followUp");
    const submitted = await actor.api("/submissions", {
      requestId: "msg-steer-base", aggregateId: `steer-${randomUUID().slice(0, 8)}`, prompt: "start busy",
    }, 202);
    await mock.waitForCalls(1);
    await actor.firstStreamSnapshot(
      submitted.submissionId,
      (snapshot) => snapshot.state === "running"
        && snapshot.tools?.some((tool: any) => tool.name === "bash"),
    );
    const body = {
      idempotencyKey: "steer-key", kind: "message", payload: { text: marker, mode: "steer" },
    };
    const accepted = await actor.api(`/submissions/${submitted.submissionId}/input`, body, 202);
    assert.equal(accepted.submissionId, submitted.submissionId);
    assert.equal(accepted.accepted, true);
    assert.match(accepted.inputId, /^msg_[0-9a-f]{24}$/);
    assert.equal("createdSubmissionId" in accepted, false, "busy steer merges into the active run");
    assert.deepEqual(await actor.api(`/submissions/${submitted.submissionId}/input`, body, 202), accepted);
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      ...body, payload: { text: `${marker}-changed`, mode: "steer" },
    }, 409);
    const done = await actor.waitDone(submitted.submissionId);
    assert.match(allText(done.answerEntry), new RegExp(`steer-seen-${marker}`));
    assert.equal(readFileSync(conversationFile(done, actor.workspace, "steer.txt"), "utf8"), "steered");
    assert.match(JSON.stringify(mock.calls.at(-1)?.body.messages), new RegExp(marker));
  } finally {
    await actor.stop();
  }
});

test("message input: followUp queues after the busy run, exposes createdSubmissionId and normalizes mode", { timeout: 45000 }, async () => {
  const marker = `follow-${randomUUID().slice(0, 8)}`;
  const firstAnswer = `first-${marker}`;
  const mock = await scriptedMock([
    { text: firstAnswer, delayMs: 800 },
    (call) => ({
      text: JSON.stringify(call.body.messages).includes(marker)
        ? `follow-seen-${marker}`
        : `follow-missing-${marker}`,
    }),
  ]);
  const config = { revisionId: "echo-only", digest: "opaque digest" };
  const actor = await launch(`msg-follow-${randomUUID().slice(0, 8)}`, mock.url, {
    VELA_PI_CONFIG_REVISION: "echo", VELA_CONFIG_DIR: join(tempWorkspace(), "missing"),
  });
  try {
    const submitted = await actor.api("/submissions", {
      requestId: "msg-follow-base", aggregateId: `follow-${randomUUID().slice(0, 8)}`, prompt: "start slow", config,
    }, 202);
    await mock.waitForCalls(1);
    // Omitted mode normalizes to followUp for both behavior and the receipt digest.
    const accepted = await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "follow-key", kind: "message", payload: { text: marker },
    }, 202);
    assert.equal(accepted.accepted, true);
    assert.equal(typeof accepted.createdSubmissionId, "number");
    assert.notEqual(accepted.createdSubmissionId, submitted.submissionId);
    // Explicit "followUp" with the same key+text is the same normalized request (replay, not 409).
    const explicitBody = {
      idempotencyKey: "follow-key", kind: "message", payload: { text: marker, mode: "followUp" },
    };
    assert.deepEqual(await actor.api(`/submissions/${submitted.submissionId}/input`, explicitBody, 202), accepted);
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      ...explicitBody, payload: { text: `${marker}-changed`, mode: "followUp" },
    }, 409);
    const done = await actor.waitDone(submitted.submissionId);
    assert.match(allText(done.answerEntry), new RegExp(firstAnswer));
    await mock.waitForCalls(2);
    assert.match(JSON.stringify(mock.calls[0]?.body.messages), /start slow/);
    assert.equal(JSON.stringify(mock.calls[0]?.body.messages).includes(marker), false);
    assert.match(JSON.stringify(mock.calls[1]?.body.messages), new RegExp(marker));
    const created = await actor.waitDone(accepted.createdSubmissionId);
    assert.deepEqual(created.config, config);
    assert.match(allText(created.answerEntry), new RegExp(`follow-seen-${marker}`));
  } finally {
    await actor.stop();
  }
});

test("message input: reject is 409 while busy; terminal done/unanswered submissions return 409", { timeout: 60000 }, async () => {
  const marker = `reject-${randomUUID().slice(0, 8)}`;
  const mock = await scriptedMock([
    { text: `slow-${marker}`, delayMs: 900 },
    { text: `cancel-me-${marker}`, delayMs: 900 },
  ]);
  const actor = await launch(`msg-reject-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const busy = await actor.api("/submissions", {
      requestId: "msg-reject-busy", aggregateId: `reject-${randomUUID().slice(0, 8)}`, prompt: "busy reject",
    }, 202);
    await mock.waitForCalls(1);
    const rejected = await actor.api(`/submissions/${busy.submissionId}/input`, {
      idempotencyKey: "reject-key", kind: "message", payload: { text: `${marker}-text`, mode: "reject" },
    }, 409);
    assert.equal(typeof rejected.error, "string");
    const busyDone = await actor.waitDone(busy.submissionId);
    assert.match(allText(busyDone.answerEntry), new RegExp(`slow-${marker}`));
    await delay(200);
    assert.equal(mock.calls.length, 1, "reject must not queue or start a run");

    // Done submissions reject messages without creating a new submission/run.
    const doneRejected = await actor.api(`/submissions/${busy.submissionId}/input`, {
      idempotencyKey: "terminal-done-key", kind: "message", payload: { text: "nope" },
    }, 409);
    assert.match(doneRejected.error, /terminal/);
    const doneRejectedTarget = await actor.api(`/submissions/${busy.submissionId}/input`, {
      idempotencyKey: "terminal-done-target-key", kind: "message", target: "pi_1", payload: { text: "nope" },
    }, 409);
    assert.match(doneRejectedTarget.error, /terminal/);

    // Unanswered (cancelled) submissions reject messages the same way.
    const cancellable = await actor.api("/submissions", {
      requestId: "msg-terminal-cancel", aggregateId: `terminal-${randomUUID().slice(0, 8)}`, prompt: "cancel me",
    }, 202);
    await mock.waitForCalls(2);
    await actor.api(`/submissions/${cancellable.submissionId}/cancel`, { reason: "test" }, 202);
    await eventually(async () => {
      const record = await actor.api(`/submissions/${cancellable.submissionId}`);
      return record.status === "unanswered" ? record : undefined;
    });
    const unansweredRejected = await actor.api(`/submissions/${cancellable.submissionId}/input`, {
      idempotencyKey: "terminal-unanswered-key", kind: "message", payload: { text: "nope" },
    }, 409);
    assert.match(unansweredRejected.error, /terminal/);
    const unansweredRejectedTarget = await actor.api(`/submissions/${cancellable.submissionId}/input`, {
      idempotencyKey: "terminal-unanswered-target-key", kind: "message", target: "pi_1", payload: { text: "nope" },
    }, 409);
    assert.match(unansweredRejectedTarget.error, /terminal/);
    await delay(200);
    assert.equal(mock.calls.length, 2, "terminal message rejection must not start any run");
  } finally {
    await actor.stop();
  }
});

test("message input: idle non-terminal submission starts a new tracked run (createdSubmissionId)", { timeout: 60000 }, async () => {
  const marker = `idle-${randomUUID().slice(0, 8)}`;
  const mock = await scriptedMock([
    { text: "aborted-slow", delayMs: 2500 },
    { text: `queued-base-done-${marker}` },
    (call) => ({
      text: JSON.stringify(call.body.messages).includes(marker)
        ? `idle-seen-${marker}`
        : `idle-missing-${marker}`,
    }),
  ]);
  const actor = await launch(`msg-idle-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const aggregateId = `idle-${randomUUID().slice(0, 8)}`;
    const first = await actor.api("/submissions", {
      requestId: "msg-idle-first", aggregateId, prompt: "first slow",
    }, 202);
    await mock.waitForCalls(1);
    const queued = await actor.api("/submissions", {
      requestId: "msg-idle-queued", aggregateId, prompt: "queued base",
    }, 202);
    const queuedRecord = await actor.api(`/submissions/${queued.submissionId}`);
    assert.equal(queuedRecord.status, "queued");
    await actor.api(`/submissions/${first.submissionId}/cancel`, { reason: "leave queued" }, 202);
    await eventually(async () => {
      const record = await actor.api(`/submissions/${first.submissionId}`);
      return record.status === "unanswered" ? record : undefined;
    });
    await delay(150);
    const idle = await actor.api(`/submissions/${queued.submissionId}`);
    assert.equal(idle.status, "queued", "queued follow-up remains non-terminal in an idle conversation");

    const accepted = await actor.api(`/submissions/${queued.submissionId}/input`, {
      idempotencyKey: "idle-default-key", kind: "message", payload: { text: marker },
    }, 202);
    assert.equal(accepted.accepted, true);
    assert.equal(typeof accepted.createdSubmissionId, "number");
    assert.notEqual(accepted.createdSubmissionId, queued.submissionId);
    assert.deepEqual(await actor.api(`/submissions/${queued.submissionId}/input`, {
      idempotencyKey: "idle-default-key", kind: "message", payload: { text: marker, mode: "followUp" },
    }, 202), accepted);
    const queuedDone = await actor.waitDone(queued.submissionId);
    assert.match(allText(queuedDone.answerEntry), new RegExp(`queued-base-done-${marker}`));
    const created = await actor.waitDone(accepted.createdSubmissionId);
    assert.match(allText(created.answerEntry), new RegExp(`idle-seen-${marker}`));
  } finally {
    await actor.stop();
  }
});

test("message input: target validation and no implicit resolution of pending inputs", { timeout: 60000 }, async () => {
  const marker = `pending-${randomUUID().slice(0, 8)}`;
  const followMarker = `follow-${marker}`;
  const mock = await scriptedMock([
    { toolCalls: [{ id: "call_msg_pending", name: "call_agent", arguments: { agent: "analyst", prompt: "work" } }] },
    { text: `pending-done-${marker}` },
    (call) => ({
      text: JSON.stringify(call.body.messages).includes(followMarker)
        ? `follow-seen-${followMarker}`
        : `follow-missing-${followMarker}`,
    }),
  ]);
  const actor = await launch(`msg-target-${randomUUID().slice(0, 8)}`, mock.url);
  try {
    const submitted = await actor.api("/submissions", {
      requestId: "msg-target-base", aggregateId: `target-${randomUUID().slice(0, 8)}`, prompt: "park",
    }, 202);
    const pendingRecord = await actor.waitPending(submitted.submissionId, 1);
    const pending = pendingRecord.pendingInputs[0];
    assert.equal(pending.kind, "subagent_call");

    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "msg-target-pending", kind: "message", target: pending.id, payload: { text: "no" },
    }, 400);
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "msg-target-unknown", kind: "message", target: "pi_999999", payload: { text: "no" },
    }, 404);

    const followBody = {
      idempotencyKey: "msg-no-target", kind: "message", payload: { text: followMarker, mode: "followUp" },
    };
    const accepted = await actor.api(`/submissions/${submitted.submissionId}/input`, followBody, 202);
    assert.equal(accepted.accepted, true);
    assert.equal(typeof accepted.createdSubmissionId, "number");
    assert.notEqual(accepted.createdSubmissionId, submitted.submissionId);
    const stillPending = await actor.api(`/submissions/${submitted.submissionId}`);
    assert.deepEqual(stillPending.pendingInputs, pendingRecord.pendingInputs);
    assert.deepEqual(await actor.api(`/submissions/${submitted.submissionId}/input`, followBody, 202), accepted);
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      ...followBody, payload: { text: `${followMarker}-changed`, mode: "followUp" },
    }, 409);

    const resolved = await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "msg-target-result", kind: "result", target: pending.id,
      payload: { output: "agent-result" },
    }, 202);
    assert.equal(resolved.inputId, `in_${pending.id}`);
    const done = await actor.waitDone(submitted.submissionId);
    assert.match(allText(done.answerEntry), new RegExp(`pending-done-${marker}`));
    await mock.waitForCalls(3);
    assert.match(JSON.stringify(mock.calls[2]?.body.messages), new RegExp(followMarker));
    const created = await actor.waitDone(accepted.createdSubmissionId);
    assert.match(allText(created.answerEntry), new RegExp(`follow-seen-${followMarker}`));
    // Once the original submission is terminal, any new message key is rejected with 409.
    await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: "msg-target-resolved", kind: "message", target: pending.id, payload: { text: "late" },
    }, 409);
  } finally {
    await actor.stop();
  }
});

test("message input: receipt and createdSubmissionId survive process restart and replay", { timeout: 60000 }, async () => {
  const marker = `durable-${randomUUID().slice(0, 8)}`;
  const mock = await scriptedMock([
    { text: "durable-base", delayMs: 900 },
    { text: "durable-message" },
  ]);
  const harnessId = `msg-restart-${randomUUID().slice(0, 8)}`;
  const workspace = tempWorkspace();
  let actor = await launch(harnessId, mock.url, {}, workspace);
  try {
    const base = await actor.api("/submissions", { requestId: "msg-restart-base", prompt: "base" }, 202);
    await mock.waitForCalls(1);
    const body = {
      idempotencyKey: "msg-restart-key", kind: "message", payload: { text: marker },
    };
    const accepted = await actor.api(`/submissions/${base.submissionId}/input`, body, 202);
    assert.equal(typeof accepted.createdSubmissionId, "number");
    assert.notEqual(accepted.createdSubmissionId, base.submissionId);
    await actor.waitDone(base.submissionId);
    await mock.waitForCalls(2);
    const created = await actor.waitDone(accepted.createdSubmissionId);
    assert.match(allText(created.answerEntry), /durable-message/);
    await delay(100);
    await terminate(actor.child, "SIGKILL");
    await eventually(async () => {
      const result = await db.query(
        `SELECT expires_at <= CLOCK_TIMESTAMP() AS expired FROM "${schema}".durable_leases WHERE harness_id = $1`,
        [harnessId],
      );
      return result.rows[0]?.expired ? true : undefined;
    });
    actor = await launch(harnessId, mock.url, {}, workspace);
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.inputInjection, "steer+followUp");
    // Replay after terminal+restart returns the original 202 (including createdSubmissionId).
    assert.deepEqual(await actor.api(`/submissions/${base.submissionId}/input`, body, 202), accepted);
    // Explicit default mode is the same normalized request.
    assert.deepEqual(await actor.api(`/submissions/${base.submissionId}/input`, {
      idempotencyKey: "msg-restart-key", kind: "message", payload: { text: marker, mode: "followUp" },
    }, 202), accepted);
    await delay(250);
    assert.equal(mock.calls.length, 2, "replay after restart must not inject again");
    await actor.api(`/submissions/${base.submissionId}/input`, {
      ...body, payload: { text: `${marker}-changed` },
    }, 409);
  } finally {
    await actor.stop();
  }
});

test("artifacts: result passthrough, call_agent normalization and GET exposure rules", { timeout: 60000 }, async () => {
  const marker = randomUUID().slice(0, 8);
  const inputArtifacts = [{
    uri: `s3://bucket/${marker}/input.txt`,
    mediaType: "text/plain",
    extra: "dropped",
  }];
  const normalizedInputArtifacts = [{ uri: inputArtifacts[0]!.uri, mediaType: "text/plain" }];
  const resultArtifacts = [{
    uri: `s3://bucket/${marker}/report.pdf`,
    mediaType: "application/pdf",
    name: "report.pdf",
    size: 1234,
    digest: "sha256:abc",
  }];
  const outputMarker = `result-${marker}`;
  const freeTextArtifact = `s3://bucket/${marker}/free-text.pdf`;
  const mock = await scriptedMock([
    {
      toolCalls: [{
        id: `call_art_${marker}`,
        name: "call_agent",
        arguments: { agent: "analyst", prompt: `make ${marker}`, artifacts: inputArtifacts },
      }],
    },
    (call) => {
      const text = allText(call.body);
      return {
        text: text.includes(outputMarker) && text.includes(resultArtifacts[0]!.uri)
          ? `artifacts-seen-${marker}`
          : `artifacts-missing-${marker}`,
      };
    },
    {
      toolCalls: [{
        id: `bad_art_${marker}`,
        name: "call_agent",
        arguments: {
          agent: "analyst",
          prompt: "bad artifacts",
          artifacts: [{ uri: `s3://bucket/${"a".repeat(2200)}` }],
        },
      }],
    },
    (call) => ({
      text: allText(call.body).includes("invalid_artifacts")
        ? `bad-artifacts-seen-${marker}`
        : `bad-artifacts-missing-${marker}`,
    }),
    { text: JSON.stringify({ answer: "free text", artifacts: [{ uri: freeTextArtifact }] }) },
  ]);
  const actor = await launch(`artifacts-${marker}`, mock.url);
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.artifacts, true);

    const submitted = await actor.api("/submissions", {
      requestId: `artifacts-${marker}`,
      prompt: "produce artifacts",
    }, 202);
    const pendingRecord = await actor.waitPending(submitted.submissionId);
    const pending = pendingRecord.pendingInputs[0];
    assert.equal(pending.kind, "subagent_call");
    assert.deepEqual(pending.arguments, {
      agent: "analyst",
      prompt: `make ${marker}`,
      artifacts: normalizedInputArtifacts,
    });
    assert.deepEqual(pendingRecord.artifacts, [], "GET lists only published artifacts");

    const invalidPayloads = [
      ["too-many", Array.from({ length: 65 }, (_, index) => ({ uri: `s3://bucket/${index}` }))],
      ["oversize", [{ uri: `s3://bucket/${"a".repeat(2200)}` }]],
      ["unknown-field", [{ uri: "s3://bucket/x", extra: true }]],
      ["missing-uri", [{}]],
    ] as const;
    for (const [label, artifacts] of invalidPayloads) {
      const error = await actor.api(`/submissions/${submitted.submissionId}/input`, {
        idempotencyKey: `invalid-${label}-${marker}`,
        kind: "result",
        target: pending.id,
        payload: { output: "x", artifacts },
      }, 400);
      assert.match(error.error, /artifacts/, label);
    }
    const unknownPayloadField = await actor.api(`/submissions/${submitted.submissionId}/input`, {
      idempotencyKey: `invalid-payload-field-${marker}`,
      kind: "result",
      target: pending.id,
      payload: { output: "x", artifacts: resultArtifacts, extra: true },
    }, 400);
    assert.match(unknownPayloadField.error, /Unknown payload field/);
    assert.deepEqual(
      (await actor.api(`/submissions/${submitted.submissionId}`)).pendingInputs[0].id,
      pending.id,
    );

    const body = {
      idempotencyKey: `result-${marker}`,
      kind: "result",
      target: pending.id,
      payload: { output: { answer: outputMarker }, artifacts: resultArtifacts },
    };
    const accepted = await actor.api(`/submissions/${submitted.submissionId}/input`, body, 202);
    assert.equal(accepted.inputId, `in_${pending.id}`);
    assert.deepEqual(await actor.api(`/submissions/${submitted.submissionId}/input`, body, 202), accepted);

    const done = await actor.waitDone(submitted.submissionId);
    assert.equal(done.status, "done");
    assert.match(allText(done), new RegExp(`artifacts-seen-${marker}`));
    assert.deepEqual(done.artifacts, [], "child-result refs must not be aggregated into GET artifacts");
    assert.equal(JSON.stringify(done.artifacts).includes(resultArtifacts[0]!.uri), false);
    const resumedMessages = allText(mock.calls[1]?.body?.messages);
    assert.match(resumedMessages, new RegExp(outputMarker));
    assert.match(resumedMessages, new RegExp(resultArtifacts[0]!.uri));
    const tools = (await actor.api(`/submissions/${submitted.submissionId}/tools?limit=50`)).tools;
    const toolRecord = tools.find((record: any) => record.callId === `call_art_${marker}`);
    assert.ok(toolRecord);
    assert.match(allText(toolRecord.output), new RegExp(resultArtifacts[0]!.uri));

    // Invalid artifacts in call_agent arguments return a tool error and do not park.
    const bad = await actor.api("/submissions", {
      requestId: `bad-artifacts-${marker}`,
      prompt: "invalid call_agent artifacts",
    }, 202);
    const badDone = await actor.waitDone(bad.submissionId);
    assert.equal("pendingInputs" in badDone, false);
    assert.deepEqual(badDone.artifacts, []);
    assert.match(allText(badDone), new RegExp(`bad-artifacts-seen-${marker}`));

    // Model free text (including JSON that looks like artifact refs) is never treated as artifacts.
    const free = await actor.api("/submissions", {
      requestId: `free-text-${marker}`,
      prompt: "emit free text",
    }, 202);
    const freeDone = await actor.waitDone(free.submissionId);
    assert.equal(freeDone.status, "done");
    assert.deepEqual(freeDone.artifacts, []);
    assert.ok(allText(freeDone).includes(freeTextArtifact));
  } finally {
    await actor.stop();
    await mock.close();
  }
});
