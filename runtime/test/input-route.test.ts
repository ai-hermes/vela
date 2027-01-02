import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, before, after } from "node:test";

const token = "local-test-token-not-for-production";
const children = new Set<ChildProcess>();
let tempDir = "";
let modulePath = "";
let logCounter = 0;

const FAKE_ADAPTER_SOURCE = `
import { appendFileSync } from "node:fs";

function namedError(name, message, status) {
  const error = new Error(message);
  error.name = name;
  if (status !== undefined) error.status = status;
  return error;
}

export function createOpenAIHarnessAdapter(options) {
  const harnessId = options.harnessId;
  const logPath = process.env.VELA_FAKE_INPUT_LOG;
  const adapter = {
    harnessId,
    capabilities() {
      return {
        protocolVersion: "2",
        harness: "openai-agents",
        features: { cancel: "cooperative", approvals: false, inputInjection: false },
      };
    },
    async open() { return { state: "ready", harnessId }; },
    async close() {},
    health() { return { state: "ready", harnessId }; },
    async ready() {},
    async submit() { return { submissionId: 1, status: "placed" }; },
    async status(submissionId) {
      return submissionId === 1 ? { submissionId: 1, status: "placed" } : undefined;
    },
    async progress() {},
    async toolCalls() { return { tools: [], nextCursor: null }; },
    async prepareSleep() {},
    async wake() {},
    async cancel() { return { state: "aborted" }; },
  };
  if (process.env.VELA_FAKE_NO_INPUT !== "1") {
    adapter.input = async (submissionId, request) => {
      if (logPath) appendFileSync(logPath, JSON.stringify({ submissionId, request }) + "\\n");
      if (submissionId === 404) throw namedError("AdapterNotFoundError", "submission not found");
      if (submissionId === 400) throw namedError("HttpError", "target kind mismatch", 400);
      if (submissionId === 409) throw namedError("HttpError", "idempotency key conflict", 409);
      if (submissionId === 501) throw namedError("AdapterUnsupportedError", "not supported");
      if (submissionId === 503) throw new Error("adapter exploded");
      if (submissionId === 999) return {};
      if (submissionId === 998) return { inputId: "" };
      return { inputId: "in_" + request.idempotencyKey };
    };
  }
  return adapter;
}
`;

before(() => {
  tempDir = mkdtempSync(join(tmpdir(), "vela-input-route-"));
  modulePath = join(tempDir, "fake-input-adapter.mjs");
  writeFileSync(modulePath, FAKE_ADAPTER_SOURCE, "utf8");
});

after(async () => {
  for (const child of children) await terminate(child, "SIGKILL");
  rmSync(tempDir, { recursive: true, force: true });
});

async function terminate(child: ChildProcess, signal: NodeJS.Signals = "SIGTERM") {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill(signal);
  const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
  try { await exited; }
  finally { clearTimeout(killTimer); children.delete(child); }
}

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await new Promise((resolve) => setTimeout(resolve, 50));
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

const CLEAR_ENV = [
  "DATABASE_URL", "VELA_DATABASE_URL", "VELA_PG_DIRECT_TLS", "VELA_SCHEMA", "VELA_TEST_HOLD",
  "VELA_WORKSPACE_ROOT", "VELA_STATE_DIR", "VELA_FAKE_INPUT_LOG", "VELA_FAKE_NO_INPUT",
  "VELA_ACTOR_METADATA_DIR", "VELA_HARNESS_PREFIX", "VELA_HARNESS_ADAPTER", "VELA_HARNESS_ID",
  "VELA_OPENAI_ADAPTER_MODULE",
  "AGENTGATEWAY_API_KEY", "VELA_MODEL_PROVIDER", "VELA_MODEL_ID", "VELA_LLM_BASE_URL",
  "VELA_LLM_PROVIDER", "VELA_LLM_MODEL", "VELA_LLM_API_KEY", "VELA_LLM_API", "VELA_LLM_CONTEXT_WINDOW",
  "VELA_LLM_MAX_TOKENS", "VELA_TEST_RUN_BUDGET",
];

function readLog(logPath: string): any[] {
  if (!existsSync(logPath)) return [];
  const text = readFileSync(logPath, "utf8").trim();
  return text === "" ? [] : text.split("\n").map((line) => JSON.parse(line));
}

async function launch(overrides: Record<string, string> = {}) {
  const logPath = join(tempDir, `log-${++logCounter}.jsonl`);
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const name of CLEAR_ENV) delete env[name];
  Object.assign(env, {
    VELA_API_TOKEN: token,
    VELA_HARNESS_ID: "input-route-test",
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_OPENAI_ADAPTER_MODULE: modulePath,
    VELA_FAKE_INPUT_LOG: logPath,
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
      signal: AbortSignal.timeout(10000),
    });
    const result: any = await res.json();
    assert.equal(res.status, expected, JSON.stringify(result));
    return result;
  }

  async function raw(
    path: string,
    body: string | undefined,
    expected: number,
    options: { auth?: string | null } = {},
  ): Promise<any> {
    const auth = options.auth === undefined ? token : options.auth;
    const headers: Record<string, string> = {};
    if (auth !== null) headers.authorization = `Bearer ${auth}`;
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

  return {
    base,
    events,
    api,
    raw,
    log: () => readLog(logPath),
    clearLog: () => rmSync(logPath, { force: true }),
    stop: () => terminate(child),
  };
}

test("input route: auth, missing adapter method returns 501, invalid id formats", async () => {
  const unsupported = await launch({ VELA_FAKE_NO_INPUT: "1" });
  try {
    const valid = { idempotencyKey: "k1", kind: "custom", target: "pi_1", payload: { ok: true } };
    assert.deepEqual(
      await unsupported.raw("/submissions/1/input", JSON.stringify(valid), 401, { auth: null }),
      { error: "Unauthorized" },
    );
    assert.deepEqual(
      await unsupported.raw("/submissions/1/input", JSON.stringify(valid), 401, { auth: "wrong-token-value" }),
      { error: "Unauthorized" },
    );
    assert.deepEqual(
      await unsupported.raw("/submissions/1/input", JSON.stringify(valid), 501),
      { error: "not supported" },
    );
    // Capability probe without any input capability answers 501, not a body-validation 400.
    assert.deepEqual(
      await unsupported.raw("/submissions/999999/input", "{}", 501),
      { error: "not supported" },
    );
  } finally { await unsupported.stop(); }
});

test("input route: adapter error mapping and invalid submission ids", async () => {
  const actor = await launch();
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.inputInjection, false);
    assert.equal(caps.features.approvals, false);

    const valid = { idempotencyKey: "err", kind: "message", payload: { text: "hi" } };
    assert.deepEqual(
      await actor.raw("/submissions/0/input", JSON.stringify(valid), 404),
      { error: "Not found" },
    );
    assert.deepEqual(
      await actor.raw("/submissions/-1/input", JSON.stringify(valid), 404),
      { error: "Not found" },
    );
    assert.deepEqual(
      await actor.raw("/submissions/abc/input", JSON.stringify(valid), 404),
      { error: "Not found" },
    );
    assert.deepEqual(
      await actor.raw("/submissions/999999999999999999999999/input", JSON.stringify(valid), 400),
      { error: "Invalid submission ID" },
    );

    assert.deepEqual(await actor.api("/submissions/404/input", valid, 404), { error: "submission not found" });
    assert.deepEqual(await actor.api("/submissions/400/input", valid, 400), { error: "target kind mismatch" });
    assert.deepEqual(await actor.api("/submissions/409/input", valid, 409), { error: "idempotency key conflict" });
    assert.deepEqual(await actor.api("/submissions/501/input", valid, 501), { error: "not supported" });
    const unknown = await actor.api("/submissions/503/input", valid, 503);
    assert.equal(unknown.error, "Runtime unavailable; retry safely with the same requestId");
    const invalid = await actor.api("/submissions/999/input", valid, 503);
    assert.equal(typeof invalid.error, "string");
    const empty = await actor.api("/submissions/998/input", valid, 503);
    assert.equal(typeof empty.error, "string");
  } finally { await actor.stop(); }
});

test("input route: valid bodies for every kind are normalized and forwarded", async () => {
  const actor = await launch();
  try {
    const caps = await actor.api("/capabilities");
    assert.equal(caps.features.approvals, false);
    assert.equal(caps.features.inputInjection, false);

    const cases: Array<{ body: any; expected: any }> = [
      {
        body: { idempotencyKey: "approve-1", kind: "approve", target: "pi_1", payload: {} },
        expected: { idempotencyKey: "approve-1", kind: "approve", target: "pi_1", payload: {} },
      },
      {
        body: {
          idempotencyKey: "approve-2", kind: "approve", target: "pi_2",
          payload: { arguments: { command: "echo hi" } },
        },
        expected: {
          idempotencyKey: "approve-2", kind: "approve", target: "pi_2",
          payload: { arguments: { command: "echo hi" } },
        },
      },
      {
        body: { idempotencyKey: "reject-1", kind: "reject", target: "pi_3", payload: { reason: "nope" } },
        expected: { idempotencyKey: "reject-1", kind: "reject", target: "pi_3", payload: { reason: "nope" } },
      },
      {
        body: { idempotencyKey: "reject-2", kind: "reject", target: "pi_4", payload: {} },
        expected: { idempotencyKey: "reject-2", kind: "reject", target: "pi_4", payload: {} },
      },
      {
        body: {
          idempotencyKey: "message-1", kind: "message", target: "pi_5",
          payload: { text: "steer now", mode: "steer" },
        },
        expected: {
          idempotencyKey: "message-1", kind: "message", target: "pi_5",
          payload: { text: "steer now", mode: "steer" },
        },
      },
      {
        body: { idempotencyKey: "message-2", kind: "message", payload: { text: "follow up", mode: "followUp" } },
        expected: { idempotencyKey: "message-2", kind: "message", payload: { text: "follow up", mode: "followUp" } },
      },
      {
        body: { idempotencyKey: "message-3", kind: "message", payload: { text: "reject mode", mode: "reject" } },
        expected: { idempotencyKey: "message-3", kind: "message", payload: { text: "reject mode", mode: "reject" } },
      },
      {
        body: { idempotencyKey: "result-1", kind: "result", target: "pi_6", payload: { output: null } },
        expected: { idempotencyKey: "result-1", kind: "result", target: "pi_6", payload: { output: null } },
      },
      {
        body: {
          idempotencyKey: "result-2", kind: "result", target: "pi_7",
          payload: {
            output: { answer: "ok" },
            usage: [{
              model: "gpt-5", inputTokens: 10, outputTokens: 5,
              cachedInputTokens: 2, reasoningTokens: 1, requests: 1,
            }],
            artifacts: [{
              uri: "s3://bucket/report.pdf", mediaType: "application/pdf",
              name: "report.pdf", size: 123, digest: "sha256:abc",
            }],
          },
        },
        expected: {
          idempotencyKey: "result-2", kind: "result", target: "pi_7",
          payload: {
            output: { answer: "ok" },
            usage: [{
              model: "gpt-5", inputTokens: 10, outputTokens: 5,
              cachedInputTokens: 2, reasoningTokens: 1, requests: 1,
            }],
            artifacts: [{
              uri: "s3://bucket/report.pdf", mediaType: "application/pdf",
              name: "report.pdf", size: 123, digest: "sha256:abc",
            }],
          },
        },
      },
      {
        body: {
          idempotencyKey: "error-1", kind: "error", target: "pi_8",
          payload: { code: "expired", message: "deadline passed" },
        },
        expected: {
          idempotencyKey: "error-1", kind: "error", target: "pi_8",
          payload: { code: "expired", message: "deadline passed" },
        },
      },
      {
        body: {
          idempotencyKey: "error-2", kind: "error", target: "pi_9",
          payload: { code: "custom_code", message: "" },
        },
        expected: {
          idempotencyKey: "error-2", kind: "error", target: "pi_9",
          payload: { code: "custom_code", message: "" },
        },
      },
      {
        body: { idempotencyKey: "custom-1", kind: "custom", target: "pi_10", payload: 42 },
        expected: { idempotencyKey: "custom-1", kind: "custom", target: "pi_10", payload: 42 },
      },
      {
        body: { idempotencyKey: "custom-2", kind: "custom", target: "pi_10", payload: { nested: [true, null, "x"] } },
        expected: { idempotencyKey: "custom-2", kind: "custom", target: "pi_10", payload: { nested: [true, null, "x"] } },
      },
      {
        body: { idempotencyKey: "custom-3", kind: "custom", target: "pi_10", payload: null },
        expected: { idempotencyKey: "custom-3", kind: "custom", target: "pi_10", payload: null },
      },
    ];

    for (const { body, expected } of cases) {
      const response = await actor.api("/submissions/1/input", body, 202);
      assert.deepEqual(response, {
        submissionId: 1,
        inputId: `in_${body.idempotencyKey}`,
        accepted: true,
      });
      const logged = actor.log().at(-1);
      assert.deepEqual(logged, { submissionId: 1, request: expected });
      if (!("target" in expected)) assert.equal("target" in logged.request, false);
    }
  } finally { await actor.stop(); }
});

test("input route: rejects malformed bodies with 400 before calling the adapter", async () => {
  const actor = await launch();
  try {
    const invalid: Array<[string, string | object]> = [
      ["bad JSON", "{"],
      ["empty body", ""],
      ["array body", "[]"],
      ["null body", "null"],
      ["number body", "42"],
      ["string body", "\"str\""],
      ["boolean body", "true"],
      ["unknown top-level field", { idempotencyKey: "k", kind: "custom", target: "pi_1", payload: null, extra: 1 }],
      ["missing idempotencyKey", { kind: "custom", target: "pi_1", payload: null }],
      ["empty idempotencyKey", { idempotencyKey: "", kind: "custom", target: "pi_1", payload: null }],
      ["whitespace idempotencyKey", { idempotencyKey: "   \t\n", kind: "custom", target: "pi_1", payload: null }],
      ["numeric idempotencyKey", { idempotencyKey: 5, kind: "custom", target: "pi_1", payload: null }],
      ["overlong idempotencyKey", { idempotencyKey: "x".repeat(201), kind: "custom", target: "pi_1", payload: null }],
      ["overlong emoji idempotencyKey", { idempotencyKey: "😀".repeat(201), kind: "custom", target: "pi_1", payload: null }],
      ["missing kind", { idempotencyKey: "k", payload: null }],
      ["unknown kind", { idempotencyKey: "k", kind: "bogus", payload: null }],
      ["numeric kind", { idempotencyKey: "k", kind: 5, payload: null }],
    ];

    const requiredTargetPayloads: Array<[string, Record<string, unknown>]> = [
      ["approve", { idempotencyKey: "k", kind: "approve", payload: {} }],
      ["reject", { idempotencyKey: "k", kind: "reject", payload: {} }],
      ["result", { idempotencyKey: "k", kind: "result", payload: { output: null } }],
      ["error", { idempotencyKey: "k", kind: "error", payload: { code: "c", message: "m" } }],
    ];
    for (const [kind, base] of requiredTargetPayloads) {
      invalid.push([`missing target ${kind}`, base]);
      invalid.push([`empty target ${kind}`, { ...base, target: "" }]);
      invalid.push([`non-string target ${kind}`, { ...base, target: 7 }]);
    }
    invalid.push(
      ["empty target message", { idempotencyKey: "k", kind: "message", target: "", payload: { text: "x" } }],
      ["non-string target message", { idempotencyKey: "k", kind: "message", target: 7, payload: { text: "x" } }],
      ["missing target custom", { idempotencyKey: "k", kind: "custom", payload: null }],
      ["empty target custom", { idempotencyKey: "k", kind: "custom", target: "", payload: null }],
      ["non-string target custom", { idempotencyKey: "k", kind: "custom", target: 7, payload: null }],
    );

    for (const kind of ["approve", "reject", "message", "result", "error", "custom"] as const) {
      const target = kind === "message" ? {} : { target: "pi_1" };
      invalid.push([`missing payload ${kind}`, { idempotencyKey: "k", kind, ...target }]);
    }

    invalid.push(
      ["approve payload null", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: null }],
      ["approve payload array", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: [] }],
      ["approve payload string", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: "x" }],
      ["approve unknown field", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: { extra: true } }],
      ["approve arguments null", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: { arguments: null } }],
      ["approve arguments array", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: { arguments: [] } }],
      ["approve arguments string", { idempotencyKey: "k", kind: "approve", target: "pi_1", payload: { arguments: "x" } }],
      ["reject payload null", { idempotencyKey: "k", kind: "reject", target: "pi_1", payload: null }],
      ["reject payload array", { idempotencyKey: "k", kind: "reject", target: "pi_1", payload: [] }],
      ["reject unknown field", { idempotencyKey: "k", kind: "reject", target: "pi_1", payload: { extra: true } }],
      ["reject reason wrong type", { idempotencyKey: "k", kind: "reject", target: "pi_1", payload: { reason: 5 } }],
      ["message payload null", { idempotencyKey: "k", kind: "message", payload: null }],
      ["message payload array", { idempotencyKey: "k", kind: "message", payload: [] }],
      ["message unknown field", { idempotencyKey: "k", kind: "message", payload: { text: "x", extra: true } }],
      ["message missing text", { idempotencyKey: "k", kind: "message", payload: {} }],
      ["message empty text", { idempotencyKey: "k", kind: "message", payload: { text: "" } }],
      ["message numeric text", { idempotencyKey: "k", kind: "message", payload: { text: 5 } }],
      ["message invalid mode", { idempotencyKey: "k", kind: "message", payload: { text: "x", mode: "bogus" } }],
      ["message numeric mode", { idempotencyKey: "k", kind: "message", payload: { text: "x", mode: 5 } }],
      ["result payload null", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: null }],
      ["result payload array", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: [] }],
      ["result unknown payload field", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, extra: true } }],
      ["result budgetSettlement without test mode", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, budgetSettlement: { chargedTokens: 1 } } }],
      ["result missing output", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: {} }],
      ["result usage object", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: {} } }],
      ["result usage null item", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [null] } }],
      ["result usage missing fields", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{}] } }],
      ["result usage model wrong type", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: 5, inputTokens: 1, outputTokens: 2 }] } }],
      ["result usage inputTokens string", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: "m", inputTokens: "1", outputTokens: 2 }] } }],
      ["result usage missing outputTokens", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: "m", inputTokens: 1 }] } }],
      ["result usage negative tokens", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: "m", inputTokens: -1, outputTokens: 2 }] } }],
      ["result usage unknown field", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: "m", inputTokens: 1, outputTokens: 2, extra: 1 }] } }],
      ["result usage optional wrong type", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, usage: [{ model: "m", inputTokens: 1, outputTokens: 2, cachedInputTokens: "2" }] } }],
      ["result artifacts object", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: {} } }],
      ["result artifact null", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [null] } }],
      ["result artifact missing uri", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [{}] } }],
      ["result artifact empty uri", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [{ uri: "" }] } }],
      ["result artifact numeric uri", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [{ uri: 5 }] } }],
      ["result artifact size wrong type", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [{ uri: "u", size: "1" }] } }],
      ["result artifact unknown field", { idempotencyKey: "k", kind: "result", target: "pi_1", payload: { output: null, artifacts: [{ uri: "u", extra: 1 }] } }],
      ["error payload null", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: null }],
      ["error payload array", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: [] }],
      ["error unknown field", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: "c", message: "m", extra: true } }],
      ["error budgetSettlement without test mode", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: "c", message: "m", budgetSettlement: { chargedTokens: 1 } } }],
      ["error missing code", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { message: "m" } }],
      ["error empty code", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: "", message: "m" } }],
      ["error numeric code", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: 5, message: "m" } }],
      ["error missing message", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: "c" } }],
      ["error numeric message", { idempotencyKey: "k", kind: "error", target: "pi_1", payload: { code: "c", message: 5 } }],
    );

    for (const [label, body] of invalid) {
      const raw = typeof body === "string" ? body : JSON.stringify(body);
      const result = await actor.raw("/submissions/1/input", raw, 400);
      assert.equal(typeof result.error, "string", label);
      assert.ok(result.error.length > 0, label);
    }
    assert.equal(actor.log().length, 0, "invalid requests must not reach the adapter");

    // Unicode code-point boundary: 200 emoji (400 UTF-16 units) is accepted.
    const boundary = {
      idempotencyKey: "😀".repeat(200),
      kind: "custom",
      target: "pi_1",
      payload: "ok",
    };
    const response = await actor.api("/submissions/1/input", boundary, 202);
    assert.deepEqual(response, {
      submissionId: 1,
      inputId: `in_${boundary.idempotencyKey}`,
      accepted: true,
    });
  } finally { await actor.stop(); }
});

test("input route: accepts budgetSettlement only with the run-budget test switch", async () => {
  const actor = await launch({ VELA_TEST_RUN_BUDGET: "1" });
  try {
    const result = await actor.api("/submissions/1/input", {
      idempotencyKey: "settle-result",
      kind: "result",
      target: "pi_1",
      payload: { output: "child", budgetSettlement: { chargedTokens: 12, chargedCostNanoUsd: 3 } },
    }, 202);
    assert.deepEqual(result, { submissionId: 1, inputId: "in_settle-result", accepted: true });
    const error = await actor.api("/submissions/1/input", {
      idempotencyKey: "settle-error",
      kind: "error",
      target: "pi_2",
      payload: { code: "cancelled", message: "stop", budgetSettlement: { chargedTokens: 4 } },
    }, 202);
    assert.deepEqual(error, { submissionId: 1, inputId: "in_settle-error", accepted: true });
  } finally { await actor.stop(); }
});

test("input route: enforces 256 KiB payload cap and keeps other routes at 64 KiB", async () => {
  const actor = await launch();
  try {
    const emptyOverhead = Buffer.byteLength(JSON.stringify({ text: "" }), "utf8");
    const exactPayload = { text: "x".repeat(256 * 1024 - emptyOverhead) };
    assert.equal(Buffer.byteLength(JSON.stringify(exactPayload), "utf8"), 256 * 1024);
    const accepted = await actor.api("/submissions/1/input", {
      idempotencyKey: "size",
      kind: "message",
      payload: exactPayload,
    }, 202);
    assert.deepEqual(accepted, { submissionId: 1, inputId: "in_size", accepted: true });

    const overPayload = { text: "x".repeat(256 * 1024 - emptyOverhead + 1) };
    assert.equal(Buffer.byteLength(JSON.stringify(overPayload), "utf8"), 256 * 1024 + 1);
    assert.deepEqual(await actor.api("/submissions/1/input", {
      idempotencyKey: "size-over",
      kind: "message",
      payload: overPayload,
    }, 413), { error: "payload exceeds 256 KiB" });

    const hugeBody = JSON.stringify({
      idempotencyKey: "too-large-body",
      kind: "custom",
      target: "pi_1",
      payload: { text: "x".repeat(330 * 1024) },
    });
    assert.ok(hugeBody.length > 320 * 1024);
    assert.deepEqual(
      await actor.raw("/submissions/1/input", hugeBody, 413),
      { error: "Body exceeds 320 KiB" },
    );

    const submitBody = JSON.stringify({ requestId: "too-big", prompt: "x".repeat(70 * 1024) });
    assert.deepEqual(
      await actor.raw("/submissions", submitBody, 413),
      { error: "Body exceeds 64 KiB" },
    );
    const cancelBody = JSON.stringify({ reason: "x".repeat(70 * 1024) });
    assert.deepEqual(
      await actor.raw("/submissions/1/cancel", cancelBody, 413),
      { error: "Body exceeds 64 KiB" },
    );
  } finally { await actor.stop(); }
});
