import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import {
  AdapterBusyError,
  AdapterNotFoundError,
  AdapterUnsupportedError,
  HttpError,
  assertHarnessAdapter,
  createAdapterFromEnv,
  mapAdapterError,
  resolveHarnessAdapterKind,
  type HarnessAdapter,
} from "../src/harness/adapter.js";
import { CAPABILITIES_FEATURES } from "../src/protocol.js";

/** Poll until `fn` returns a value; used to await a spawned server's `listening` line. */
async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 20000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(50);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

/** Build a name-marked error the way a foreign adapter's compatibility shim might. */
function namedError(name: string, status: number | undefined, message: string): Error {
  const error = new Error(message);
  error.name = name;
  if (status !== undefined) Object.assign(error, { status });
  return error;
}

/** A structurally complete fake adapter whose mutating methods throw name-marked errors. */
function fakeNamedErrorAdapter(harnessId: string): HarnessAdapter {
  return {
    harnessId,
    capabilities: () => ({ protocolVersion: "2", harness: "openai-agents", features: { ...CAPABILITIES_FEATURES } }),
    open: async () => ({ state: "ready", harnessId }),
    close: async () => {},
    health: () => ({ state: "ready", harnessId }),
    ready: async () => {},
    submit: async (input) => ({ submissionId: 1, status: "placed", requestId: input.requestId }),
    status: async (id) => {
      if (id === 404) throw namedError("AdapterNotFoundError", 404, "unknown submission");
      if (id === 4090) throw namedError("Error", 409, "busy by status only");
      return undefined;
    },
    progress: async () => {},
    toolCalls: async () => ({ tools: [], nextCursor: null }),
    prepareSleep: async () => { throw namedError("AdapterBusyError", 409, "busy"); },
    wake: async () => { throw namedError("AdapterUnsupportedError", 501, "unsupported"); },
  };
}

/** Same fake, but returned by every method of an injected module for the envelope test. */
const FAKE_ADAPTER_MODULE = `
function tagged(name, status, message) {
  const error = new Error(message);
  error.name = name;
  if (status !== undefined) error.status = status;
  return error;
}
function statusOnly(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
}
export function createOpenAIHarnessAdapter(options) {
  const harnessId = options.harnessId;
  return {
    harnessId,
    capabilities() { return { protocolVersion: "2", harness: "openai-agents", features: {} }; },
    async open() { return { state: "ready", harnessId }; },
    async close() {},
    health() { return { state: "ready", harnessId }; },
    async ready() {},
    async submit(input) {
      console.log(JSON.stringify({ event: "submit", requestId: input.requestId, runBudget: input.runBudget }));
      return { submissionId: 1, status: "placed" };
    },
    async status(id) {
      if (id === 404) throw tagged("AdapterNotFoundError", 404, "unknown submission");
      if (id === 4090) throw statusOnly(409, "busy by status only");
      if (id === 5000) throw statusOnly(500, "internal detail must not leak");
      return undefined;
    },
    async progress() {},
    async toolCalls() { return { tools: [], nextCursor: null }; },
    async prepareSleep() { throw tagged("AdapterBusyError", 409, "busy"); },
    async wake() { throw tagged("AdapterUnsupportedError", 501, "unsupported"); },
  };
}
`;

/** A throwaway environment: the ambient VELA_* variables never leak into these unit tests. */
function env(overrides: Record<string, string | undefined> = {}): NodeJS.ProcessEnv {
  return { ...overrides } as NodeJS.ProcessEnv;
}

test("resolveHarnessAdapterKind: default, trimming, and rejection of unknown values", () => {
  assert.equal(resolveHarnessAdapterKind(env()), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "   " })), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: " pi-durable " })), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "openai-agents" })), "openai-agents");
  assert.throws(
    () => resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "other" })),
    /pi-durable.*openai-agents/,
  );
});

test("createAdapterFromEnv: default is pi-durable with the v2 capabilities", async () => {
  const created = await createAdapterFromEnv({ harnessId: "unit-pi", env: env(), workspaceRoot: "/tmp/vela-unit" });
  assert.equal(created.harnessId, "unit-pi");
  assert.equal(created.health().harnessId, "unit-pi");
  assert.equal(created.health().state, "closed");
  assert.deepEqual(created.capabilities(), {
    protocolVersion: "2",
    harness: "pi-durable",
    features: { ...CAPABILITIES_FEATURES, cancel: "cooperative", artifacts: true, modelSelection: true },
  });
});

test("createAdapterFromEnv: pi-durable pending capabilities follow VELA_DURABLE_PENDING", async () => {
  const defaultOff = await createAdapterFromEnv({
    harnessId: "unit-pi-default-off",
    env: env(),
    workspaceRoot: "/tmp/vela-unit",
  });
  assert.equal(defaultOff.input, undefined);
  assert.deepEqual(defaultOff.capabilities(), {
    protocolVersion: "2",
    harness: "pi-durable",
    features: { ...CAPABILITIES_FEATURES, cancel: "cooperative", artifacts: true, modelSelection: true },
  });

  const explicitOff = await createAdapterFromEnv({
    harnessId: "unit-pi-explicit-off",
    env: env({ VELA_DURABLE_PENDING: "0" }),
    workspaceRoot: "/tmp/vela-unit",
  });
  assert.equal(explicitOff.input, undefined);
  assert.equal("approvals" in explicitOff.capabilities().features, false);
  assert.equal("subagentCalls" in explicitOff.capabilities().features, false);
  assert.equal("eventWaits" in explicitOff.capabilities().features, false);
  assert.equal("inputInjection" in explicitOff.capabilities().features, false);
  assert.equal(explicitOff.capabilities().features.artifacts, true);

  const enabled = await createAdapterFromEnv({
    harnessId: "unit-pi-enabled",
    env: env({ VELA_DURABLE_PENDING: "1" }),
    workspaceRoot: "/tmp/vela-unit",
  });
  assert.equal(typeof enabled.input, "function");
  assert.equal(enabled.capabilities().features.approvals, "live+decisions");
  assert.equal(enabled.capabilities().features.subagentCalls, true);
  assert.equal(enabled.capabilities().features.eventWaits, true);
  assert.equal(enabled.capabilities().features.inputInjection, "steer+followUp");
  assert.equal(enabled.capabilities().features.artifacts, true);
  assert.equal(enabled.capabilities().features.suspend, true);
  assert.equal(enabled.capabilities().features.cancel, "cooperative");

  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-pi-invalid-switch",
      env: env({ VELA_DURABLE_PENDING: "flase" }),
      workspaceRoot: "/tmp/vela-unit",
    }),
    /VELA_DURABLE_PENDING/,
  );
});

test("createAdapterFromEnv: an empty harness id fails loudly", async () => {
  await assert.rejects(
    createAdapterFromEnv({ env: env({ VELA_HARNESS_ADAPTER: "pi-durable" }) }),
    /harness id is required/i,
  );
});

test("createAdapterFromEnv: illegal VELA_HARNESS_ADAPTER fails at startup", async () => {
  await assert.rejects(
    createAdapterFromEnv({ harnessId: "unit-bad", env: env({ VELA_HARNESS_ADAPTER: "nope" }) }),
    /VELA_HARNESS_ADAPTER/,
  );
});

test("createAdapterFromEnv: openai-agents missing module fails with a clear startup error", async () => {
  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-openai-missing",
      env: env({
        VELA_HARNESS_ADAPTER: "openai-agents",
        VELA_OPENAI_ADAPTER_MODULE: "./missing-openai-adapter-does-not-exist.js",
      }),
    }),
    /openai-agents[\s\S]*cannot load adapter module/,
  );
});

test("createAdapterFromEnv: openai-agents module without the factory fails clearly", async () => {
  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-openai-no-factory",
      env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
      importModule: async () => ({ somethingElse: true }),
    }),
    /does not export\s+createOpenAIHarnessAdapter/,
  );
});

test("createAdapterFromEnv: openai-agents factory receives the agreed options", async () => {
  let received: Record<string, unknown> | undefined;
  const fake: HarnessAdapter = {
    harnessId: "unit-openai",
    capabilities: () => ({ protocolVersion: "2", harness: "openai-agents", features: { ...CAPABILITIES_FEATURES } }),
    open: async () => ({ state: "ready", harnessId: "unit-openai" }),
    close: async () => {},
    health: () => ({ state: "ready", harnessId: "unit-openai" }),
    ready: async () => {},
    submit: async (input) => ({ submissionId: 1, status: "placed", requestId: input.requestId }),
    status: async () => undefined,
    progress: async () => {},
    toolCalls: async () => ({ tools: [], nextCursor: null }),
    prepareSleep: async () => { throw new AdapterUnsupportedError("no sleep"); },
    wake: async () => {},
  };
  const created = await createAdapterFromEnv({
    harnessId: "unit-openai",
    workspaceRoot: "/tmp/vela-openai-unit",
    env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
    importModule: async () => ({
      createOpenAIHarnessAdapter: (options: Record<string, unknown>) => {
        received = options;
        return fake;
      },
    }),
  });
  assert.deepEqual(received?.harnessId, "unit-openai");
  assert.deepEqual(received?.workspaceRoot, "/tmp/vela-openai-unit");
  assert.equal(typeof received?.env, "object");
  assert.equal(received?.connection, undefined);
  assert.equal(created, fake);
  assert.deepEqual(created.capabilities().harness, "openai-agents");
});

test("createAdapterFromEnv: default harnessId falls back to VELA_HARNESS_ID", async () => {
  const created = await createAdapterFromEnv({
    env: env({ VELA_HARNESS_ID: "unit-from-env" }),
    workspaceRoot: "/tmp/vela-unit",
  });
  assert.equal(created.harnessId, "unit-from-env");
});

test("createAdapterFromEnv: openai-agents rejects a structurally incomplete factory result", async () => {
  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-openai-struct-missing",
      env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
      importModule: async () => ({
        createOpenAIHarnessAdapter: () => ({ harnessId: "unit-openai-struct-missing" }),
      }),
    }),
    /missing required method\(s\)/,
  );
});

test("assertHarnessAdapter: minimal structural checks with clear failures", () => {
  assertHarnessAdapter(fakeNamedErrorAdapter("unit-struct"), "./fake.js");
  assert.throws(() => assertHarnessAdapter(null, "./fake.js"), /expected a HarnessAdapter object/);
  assert.throws(() => assertHarnessAdapter({ harnessId: "   " }, "./fake.js"), /non-empty string harnessId/);
  assert.throws(
    () => assertHarnessAdapter({ harnessId: "x", capabilities() {}, open() {}, close() {} }, "./fake.js"),
    /missing required method\(s\): health/,
  );
});

test("assertHarnessAdapter: v2 optional methods may be absent but must be functions when present", () => {
  const base = fakeNamedErrorAdapter("unit-optional");
  assertHarnessAdapter({ ...base, cancel: async () => ({ state: "settled" }) }, "./fake.js");
  assert.throws(
    () => assertHarnessAdapter({ ...base, cancel: true, input: "nope" }, "./fake.js"),
    /non-function optional method\(s\): cancel, input/,
  );
});

test("mapAdapterError: instanceof errors keep their original status and message", () => {
  assert.deepEqual(mapAdapterError(new HttpError(418, "teapot")), { status: 418, message: "teapot", known: true });
  assert.deepEqual(mapAdapterError(new AdapterBusyError("busy")), { status: 409, message: "busy", known: true });
  assert.deepEqual(mapAdapterError(new AdapterNotFoundError("missing")), { status: 404, message: "missing", known: true });
  assert.deepEqual(mapAdapterError(new AdapterUnsupportedError("nope")), { status: 501, message: "nope", known: true });
});

test("mapAdapterError: name/status-marked foreign errors map without instanceof", () => {
  assert.deepEqual(
    mapAdapterError(namedError("AdapterBusyError", 409, "busy")),
    { status: 409, message: "busy", known: true },
  );
  assert.equal(mapAdapterError(namedError("AdapterBusyError", undefined, "busy")).status, 409);
  assert.equal(mapAdapterError(namedError("AdapterNotFoundError", undefined, "missing")).status, 404);
  assert.equal(mapAdapterError(namedError("AdapterUnsupportedError", undefined, "nope")).status, 501);
  assert.equal(mapAdapterError(namedError("HttpError", undefined, "bad")).status, 400);
  for (const status of [400, 401, 403, 404, 409, 501]) {
    assert.equal(mapAdapterError(namedError("Error", status, "x")).status, status);
  }
});

test("mapAdapterError: unknown errors stay 503 and never leak", () => {
  const fallback = "Runtime unavailable; retry safely with the same requestId";
  for (const error of [namedError("Error", 500, "boom"), namedError("Error", 418, "teapot"), new Error("boom"), "boom", null]) {
    const mapped = mapAdapterError(error);
    assert.deepEqual(mapped, { status: 503, message: fallback, known: false });
  }
});

test("importModule-injected name-marked errors map to 409/404/501 through the envelope mapper", async () => {
  const fake = fakeNamedErrorAdapter("unit-fake-errors");
  const created = await createAdapterFromEnv({
    harnessId: "unit-fake-errors",
    env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
    importModule: async () => ({ createOpenAIHarnessAdapter: () => fake }),
  });
  assert.equal(created, fake);
  await assert.rejects(created.prepareSleep(), (error) => {
    assert.equal(mapAdapterError(error).status, 409);
    return true;
  });
  await assert.rejects(created.status(404), (error) => {
    assert.equal(mapAdapterError(error).status, 404);
    return true;
  });
  await assert.rejects(created.wake(), (error) => {
    assert.equal(mapAdapterError(error).status, 501);
    return true;
  });
  await assert.rejects(created.status(4090), (error) => {
    assert.equal(mapAdapterError(error).status, 409);
    return true;
  });
});

test("spawned server forwards admission fields and maps adapter errors", { timeout: 30000 }, async () => {
  const dir = mkdtempSync(join(tmpdir(), "vela-openai-error-"));
  const modulePath = join(dir, "openai-error-adapter.mjs");
  writeFileSync(modulePath, FAKE_ADAPTER_MODULE, "utf8");
  const token = "local-test-token-not-for-production";
  const childEnv: NodeJS.ProcessEnv = {
    ...process.env,
    DATABASE_URL: "",
    VELA_API_TOKEN: token,
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_OPENAI_ADAPTER_MODULE: modulePath,
    VELA_HARNESS_ID: "unit-openai-errors",
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
  };
  delete childEnv.VELA_ACTOR_METADATA_DIR;
  delete childEnv.VELA_HARNESS_PREFIX;
  const child: ChildProcess = spawn(process.execPath, ["dist/server.js"], {
    cwd: new URL("..", import.meta.url),
    env: childEnv,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr!.on("data", (chunk) => { stderr += chunk; });
  const events: any[] = [];
  let buffer = "";
  child.stdout!.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop()!;
    for (const line of lines) { try { events.push(JSON.parse(line)); } catch { /* ignore */ } }
  });
  try {
    const ready = await eventually(async () => {
      if (child.exitCode !== null) throw new Error(`Child exited: ${stderr}`);
      return events.find((event) => event.event === "listening");
    });
    const base = `http://127.0.0.1:${ready.address.port}`;
    const call = async (path: string, method: "GET" | "POST", expected: number, body = {}) => {
      const res = await fetch(base + path, {
        method,
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: method === "POST" ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(10000),
      });
      const payload: any = await res.json();
      assert.equal(res.status, expected, JSON.stringify(payload));
      return payload;
    };
    const pricing = { version: "p-1", digest: `sha256:${"a".repeat(64)}` };
    for (const [requestId, fields] of [
      ["budget-absent", {}],
      ["budget-valid", { runBudget: { pricing } }],
      ["budget-malformed", { runBudget: null }],
    ] as const) {
      const accepted = await call("/submissions", "POST", 202, { requestId, prompt: "test", ...fields });
      assert.deepEqual(accepted, { submissionId: 1, requestId });
      const forwarded = await eventually(async () =>
        events.find((event) => event.event === "submit" && event.requestId === requestId));
      assert.deepEqual(forwarded, { event: "submit", requestId, ...fields });
    }
    assert.equal((await call("/prepare-sleep", "POST", 409)).error, "busy");
    assert.equal((await call("/submissions/404", "GET", 404)).error, "unknown submission");
    assert.equal((await call("/wake", "POST", 501)).error, "unsupported");
    assert.equal((await call("/submissions/4090", "GET", 409)).error, "busy by status only");
    // An unknown 500 must never leak: the envelope returns its neutral 503 message.
    const unknown = await call("/submissions/5000", "GET", 503);
    assert.equal(unknown.error, "Runtime unavailable; retry safely with the same requestId");
    assert.doesNotMatch(JSON.stringify(unknown), /internal detail must not leak/);
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill("SIGTERM");
      const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
      try { await exited; } finally { clearTimeout(killTimer); }
    }
    rmSync(dir, { recursive: true, force: true });
  }
});

test("actor health observation includes pinned identity without activating the runtime", { timeout: 30000 }, async () => {
  const metadataDir = mkdtempSync(join(tmpdir(), "vela-actor-health-"));
  writeFileSync(join(metadataDir, "atespace"), "space");
  writeFileSync(join(metadataDir, "actor-name"), "runtime");
  writeFileSync(join(metadataDir, "actor-uid"), "uid-1");
  const token = "local-test-token-not-for-production";
  const childEnv: NodeJS.ProcessEnv = {
    ...process.env,
    VELA_API_TOKEN: token,
    VELA_ACTOR_METADATA_DIR: metadataDir,
    VELA_HARNESS_PREFIX: "test",
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_OPENAI_ADAPTER_MODULE: join(metadataDir, "adapter.mjs"),
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
  };
  writeFileSync(childEnv.VELA_OPENAI_ADAPTER_MODULE!, FAKE_ADAPTER_MODULE, "utf8");
  delete childEnv.VELA_HARNESS_ID;
  const child = spawn(process.execPath, ["dist/server.js"], {
    cwd: new URL("..", import.meta.url),
    env: childEnv,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr!.on("data", (chunk) => { stderr += chunk; });
  const events: any[] = [];
  let buffer = "";
  child.stdout!.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop()!;
    for (const line of lines) { try { events.push(JSON.parse(line)); } catch { /* ignore */ } }
  });
  try {
    const listening = await eventually(async () => {
      if (child.exitCode !== null) throw new Error(`Child exited: ${stderr}`);
      return events.find((event) => event.event === "listening");
    });
    const base = `http://127.0.0.1:${listening.address.port}`;
    const health = async (path: string) => {
      const response = await fetch(base + path, {
        headers: { authorization: `Bearer ${token}` },
        signal: AbortSignal.timeout(10000),
      });
      assert.equal(response.status, 503);
      return response.json() as Promise<any>;
    };
    const observed = await health("/health?controlPlane=1");
    assert.equal(observed.state, "dormant");
    assert.deepEqual(observed.identity, { atespace: "space", name: "runtime", uid: "uid-1" });
    const ordinary = await health("/health");
    assert.equal(ordinary.state, "dormant");
    assert.equal(Object.hasOwn(ordinary, "identity"), false);
    // Both observations leave the actor dormant; no /readyz or open occurred.
    assert.equal((await health("/health?controlPlane=1")).state, "dormant");
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill("SIGKILL");
      await exited;
    }
    rmSync(metadataDir, { recursive: true, force: true });
  }
});
