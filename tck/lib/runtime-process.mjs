/**
 * Spawn a built Vela runtime (`runtime/dist/server.js`) as a black box for the TCK.
 *
 * The process is configured entirely through environment variables, bound to an
 * ephemeral loopback port (`VELA_PORT=0`), and cleaned up together with its mock
 * model server and temp directories even when startup or a test fails.
 *
 * `startRuntime(adapter, { env, script })` accepts per-target env overrides and returns a
 * runtime whose `restart()` stops the current process and starts a fresh one against the same
 * database schema / state directory / workspace / mock model (used to simulate suspend/wake).
 */
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { createClient } from "./client.mjs";
import { createMockModelServer } from "./mock-model.mjs";

export const ADAPTERS = ["pi-durable", "openai-agents"];
export const SPAWNABLE_ADAPTERS = ["pi-durable", "openai-agents", "langgraph"];
export const CONFIG_REVISION_ENV = Object.freeze({
  "pi-durable": "VELA_PI_CONFIG_REVISION",
  "openai-agents": "VELA_OPENAI_CONFIG_REVISION",
  langgraph: "VELA_LANGGRAPH_CONFIG_REVISION",
});
const TRUTHY = new Set(["1", "true", "yes", "on"]);

/** Explicit opt-in full verify TCK run (`TCK_CONFIG_REVISION_VERIFY=1`). */
function fullVerifyRequested() {
  return TRUTHY.has((process.env.TCK_CONFIG_REVISION_VERIFY ?? "").trim().toLowerCase());
}
export const DEFAULT_DATABASE_URL = "postgresql://vela:local-vela-only@127.0.0.1:55439/vela";
export const TCK_TENANT_ID = "tck";

const REPO_ROOT = fileURLToPath(new URL("../../", import.meta.url));
const RUNTIME_DIR = join(REPO_ROOT, "runtime");
const LANGGRAPH_SERVER = join(REPO_ROOT, "sdk/python/examples/langgraph_server.py");
const CLARIFICATION_SERVER = join(REPO_ROOT, "tck/fixtures/clarification_server.py");
const START_TIMEOUT_MS = 30000;

/**
 * Targets to run: the two bundled adapters by default, an explicit subset via
 * `TCK_ADAPTERS=langgraph` (or a comma-separated list), all three when
 * `TCK_INCLUDE_LANGGRAPH=1`, or one external target when `TCK_TARGET_URL` points at an
 * already-running runtime. The external target's harness label is discovered from
 * `/capabilities` (or `TCK_TARGET_HARNESS` if supplied).
 */
export function configuredTargets() {
  const external = process.env.TCK_TARGET_URL?.trim();
  if (external) return [process.env.TCK_TARGET_HARNESS?.trim() || "external"];
  const explicit = process.env.TCK_ADAPTERS?.trim();
  if (explicit) {
    const selected = explicit.split(",").map((item) => item.trim()).filter(Boolean);
    const unknown = selected.filter((item) => !SPAWNABLE_ADAPTERS.includes(item));
    if (unknown.length > 0) {
      throw new Error(`unknown TCK_ADAPTERS entries ${unknown.join(", ")}; expected ${SPAWNABLE_ADAPTERS.join(", ")}`);
    }
    return selected;
  }
  const includeLanggraph = ["1", "true", "yes", "on"].includes(
    (process.env.TCK_INCLUDE_LANGGRAPH ?? "").trim().toLowerCase(),
  );
  if (includeLanggraph) return [...ADAPTERS, "langgraph"];
  return ADAPTERS;
}

function createNoopMock() {
  return {
    url: "",
    calls: [],
    setScript() {},
    clearCalls() {},
    async waitForCalls() {},
    async close() {},
  };
}

/** Run the runtime migration entrypoint for one isolated pi-durable schema. */
async function runMigrate(databaseUrl, schema) {
  const env = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value === undefined) continue;
    if (key.startsWith("VELA_")) continue;
    env[key] = value;
  }
  Object.assign(env, {
    VELA_DATABASE_URL: databaseUrl,
    VELA_SCHEMA: schema,
    VELA_PG_DIRECT_TLS: "0",
  });
  await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ["dist/migrate.js"], {
      cwd: RUNTIME_DIR,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      if (code === 0) resolve();
      else reject(new Error(`runtime migrate failed for schema ${schema} (code=${code}, signal=${signal}): ${stderr.slice(-2000)}`));
    });
  });
}

function buildEnv({ adapter, harnessId, token, workspaceRoot, stateDir, mockUrl, databaseUrl, schema }, overrides = {}) {
  const env = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value === undefined) continue;
    // Isolate the child from ambient Vela/model configuration so only TCK settings apply.
    if (key.startsWith("VELA_") || key.startsWith("AGENTGATEWAY_")) continue;
    if (key === "DATABASE_URL" || key === "OPENAI_API_KEY" || key === "OPENAI_BASE_URL") continue;
    env[key] = value;
  }
  Object.assign(env, {
    VELA_HARNESS_ADAPTER: adapter,
    VELA_HARNESS_ID: harnessId,
    VELA_TENANT_ID: TCK_TENANT_ID,
    VELA_AGENT_ID: harnessId,
    VELA_API_TOKEN: token,
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_WORKSPACE_ROOT: workspaceRoot,
    VELA_LLM_BASE_URL: mockUrl,
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API_KEY: "tck-test-key",
  });
  if (adapter === "pi-durable") {
    env.VELA_DATABASE_URL = databaseUrl;
    env.VELA_SCHEMA = schema;
    env.VELA_PG_DIRECT_TLS = "0";
    env.VELA_LLM_API = "openai-completions";
  } else {
    env.VELA_STATE_DIR = stateDir;
    if (adapter === "openai-agents") env.VELA_LLM_API = "chat_completions";
  }
  // Only the selected adapter's config revision variable is mapped; ambient VELA_* stays stripped.
  const configRevisionEnv = CONFIG_REVISION_ENV[adapter];
  if (configRevisionEnv && fullVerifyRequested()) env[configRevisionEnv] = "verify";
  for (const [key, value] of Object.entries(overrides ?? {})) {
    if (value === undefined) delete env[key];
    else env[key] = String(value);
  }
  return env;
}

async function stopChild(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  const exited = new Promise((resolve) => child.once("exit", resolve));
  child.kill("SIGTERM");
  const timer = setTimeout(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  }, 4000);
  let graceTimer;
  const grace = new Promise((resolve) => {
    graceTimer = setTimeout(resolve, 8000);
  });
  try {
    await Promise.race([exited, grace]);
  } finally {
    clearTimeout(timer);
    clearTimeout(graceTimer);
  }
  if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
}

async function startExternalRuntime(adapter, options = {}) {
  const baseUrl = process.env.TCK_TARGET_URL.trim().replace(/\/+$/, "");
  const token = options.token ??
    process.env.TCK_TARGET_TOKEN?.trim() ??
    process.env.VELA_API_TOKEN?.trim() ??
    "";
  if (!token) {
    throw new Error("TCK_TARGET_URL requires TCK_TARGET_TOKEN (or VELA_API_TOKEN) for bearer auth");
  }
  const client = createClient({ baseUrl, token });
  const healthDeadline = Date.now() + 5000;
  let lastHealth;
  let healthBody;
  while (Date.now() < healthDeadline) {
    try {
      lastHealth = await client.raw("GET", "/health", { timeoutMs: 2000 });
      if (lastHealth.status === 200) {
        healthBody = lastHealth.body;
        break;
      }
    } catch (error) {
      lastHealth = error;
    }
    await delay(50);
  }
  if (!healthBody) {
    throw new Error(`external target ${baseUrl} /health did not return 200; last=${JSON.stringify(lastHealth)}`);
  }
  const capabilities = await client.raw("GET", "/capabilities", { timeoutMs: 5000 });
  if (capabilities.status !== 200 || typeof capabilities.body?.harness !== "string") {
    throw new Error(`external target ${baseUrl} /capabilities returned ${capabilities.status}: ${capabilities.text.slice(0, 500)}`);
  }
  const harness = capabilities.body.harness;
  const expected = process.env.TCK_TARGET_HARNESS?.trim();
  if (expected && expected !== harness) {
    throw new Error(`TCK_TARGET_HARNESS=${expected} does not match target /capabilities.harness=${harness}`);
  }
  return {
    adapter: harness,
    harness,
    external: true,
    baseUrl,
    token,
    mock: createNoopMock(),
    client,
    events: [],
    health: healthBody,
    capabilities: capabilities.body,
    stderr: () => "",
    stdout: () => "",
    async restart() {
      throw new Error("external TCK target cannot be restarted");
    },
    async stop() {},
  };
}

export async function startRuntime(adapter, options = {}) {
  if (process.env.TCK_TARGET_URL?.trim()) {
    return startExternalRuntime(adapter, options);
  }
  if (!SPAWNABLE_ADAPTERS.includes(adapter)) {
    throw new Error(`unknown adapter ${JSON.stringify(adapter)}; expected ${SPAWNABLE_ADAPTERS.join(" or ")}`);
  }
  const pythonServer = adapter === "langgraph" ? LANGGRAPH_SERVER : undefined;
  return startSpawnedRuntime(adapter, options, pythonServer);
}

export function startClarificationRuntime() {
  return startSpawnedRuntime("tck-clarification", {}, CLARIFICATION_SERVER);
}

async function startSpawnedRuntime(adapter, options, pythonServer) {
  const id = randomUUID().slice(0, 8);
  const tempRoot = await mkdtemp(join(tmpdir(), `vela-tck-${adapter}-`));
  const workspaceRoot = join(tempRoot, "workspace");
  const stateDir = join(tempRoot, "state");
  const mock = await createMockModelServer(options.script ?? null);
  const token = `tck-token-${randomUUID()}`;
  const harnessId = `tck-${adapter}-${id}`;
  const databaseUrl = (
    options.databaseUrl ??
    process.env.TCK_DATABASE_URL?.trim() ??
    ""
  ) || DEFAULT_DATABASE_URL;
  // pi-durable runs in a schema isolated to this TCK process/run (like the runtime
  // tests); TCK_SCHEMA can override, otherwise generate a unique one and migrate it.
  const schema = options.schema ?? process.env.TCK_SCHEMA?.trim() ?? `tck_${id}`;

  const env = buildEnv({
    adapter,
    harnessId,
    token,
    workspaceRoot,
    stateDir,
    mockUrl: mock.url,
    databaseUrl,
    schema,
  }, options.env);

  const events = [];
  let currentChild = null;
  let latestStderr = "";
  let latestStdout = "";
  let stopped = false;

  async function spawnProcess(processEnv = env) {
    latestStderr = "";
    latestStdout = "";
    let stdoutBuffer = "";
    let resolveListening;
    let rejectListening;
    const listening = new Promise((resolve, reject) => {
      resolveListening = resolve;
      rejectListening = reject;
    });
    let listeningTimer;
    let child;
    try {
      if (pythonServer) {
        const python = process.env.TCK_PYTHON?.trim() || process.env.PYTHON?.trim() || "python3";
        child = spawn(python, ["-B", pythonServer], {
          cwd: REPO_ROOT,
          env: processEnv,
          stdio: ["ignore", "pipe", "pipe"],
        });
      } else {
        child = spawn(process.execPath, ["dist/server.js"], {
          cwd: RUNTIME_DIR,
          env: processEnv,
          stdio: ["ignore", "pipe", "pipe"],
        });
      }
      child.stdout.setEncoding("utf8");
      child.stdout.on("data", (chunk) => {
        latestStdout += chunk;
        stdoutBuffer += chunk;
        let newline;
        while ((newline = stdoutBuffer.indexOf("\n")) >= 0) {
          const line = stdoutBuffer.slice(0, newline);
          stdoutBuffer = stdoutBuffer.slice(newline + 1);
          let parsed;
          try {
            parsed = JSON.parse(line);
          } catch {
            continue;
          }
          events.push(parsed);
          if (parsed?.event === "listening") resolveListening(parsed);
        }
      });
      child.stderr.setEncoding("utf8");
      child.stderr.on("data", (chunk) => {
        latestStderr += chunk;
        if (latestStderr.length > 16384) latestStderr = latestStderr.slice(-16384);
      });
      child.once("exit", (code, signal) => {
        rejectListening(
          new Error(
            `runtime ${adapter} exited before listening (code=${code}, signal=${signal})\nstderr:\n${latestStderr}\nstdout:\n${latestStdout.slice(-2000)}`,
          ),
        );
      });

      listeningTimer = setTimeout(() => {
        rejectListening(
          new Error(
            `runtime ${adapter} did not report listening within ${START_TIMEOUT_MS}ms\nstderr:\n${latestStderr}\nstdout:\n${latestStdout.slice(-2000)}`,
          ),
        );
      }, START_TIMEOUT_MS);
      let ready;
      try {
        ready = await listening;
      } finally {
        clearTimeout(listeningTimer);
      }
      const port = ready?.address?.port;
      if (!Number.isInteger(port) || port <= 0) {
        throw new Error(`runtime ${adapter} listening event had no usable port: ${JSON.stringify(ready)}`);
      }
      const baseUrl = `http://127.0.0.1:${port}`;
      const client = createClient({ baseUrl, token });

      const healthDeadline = Date.now() + 5000;
      let lastHealth;
      let healthBody;
      while (Date.now() < healthDeadline) {
        if (child.exitCode !== null) {
          throw new Error(`runtime ${adapter} exited before /health was ready\nstderr:\n${latestStderr}`);
        }
        try {
          lastHealth = await client.raw("GET", "/health", { timeoutMs: 2000 });
          if (lastHealth.status === 200) {
            healthBody = lastHealth.body;
            break;
          }
        } catch (error) {
          lastHealth = error;
        }
        await delay(50);
      }
      if (!healthBody) {
        throw new Error(
          `runtime ${adapter} /health did not return 200 within 5000ms; last=${JSON.stringify(lastHealth)}\nstderr:\n${latestStderr}`,
        );
      }
      return { child, baseUrl, client, health: healthBody };
    } catch (error) {
      clearTimeout(listeningTimer);
      await stopChild(child);
      throw error;
    }
  }

  const runtime = {
    adapter,
    harness: adapter,
    external: false,
    baseUrl: "",
    token,
    harnessId,
    schema,
    mock,
    client: null,
    child: null,
    events,
    tempRoot,
    workspaceRoot,
    stateDir,
    health: undefined,
    stderr: () => latestStderr,
    stdout: () => latestStdout,
    async restart({ env: overrides } = {}) {
      if (stopped) throw new Error("runtime already stopped");
      await stopChild(currentChild);
      currentChild = null;
      const launched = await spawnProcess({ ...env, ...overrides });
      currentChild = launched.child;
      runtime.baseUrl = launched.baseUrl;
      runtime.client = launched.client;
      runtime.child = launched.child;
      runtime.health = launched.health;
      return runtime;
    },
    async stop() {
      if (stopped) return;
      stopped = true;
      await stopChild(currentChild);
      currentChild = null;
      await mock.close().catch(() => {});
      await rm(tempRoot, { recursive: true, force: true }).catch(() => {});
    },
  };

  try {
    await mkdir(workspaceRoot, { recursive: true });
    await mkdir(stateDir, { recursive: true });
    if (adapter === "pi-durable") {
      await runMigrate(databaseUrl, schema);
    }
    const launched = await spawnProcess();
    currentChild = launched.child;
    runtime.baseUrl = launched.baseUrl;
    runtime.client = launched.client;
    runtime.child = launched.child;
    runtime.health = launched.health;
    return runtime;
  } catch (error) {
    stopped = true;
    await stopChild(currentChild);
    await mock.close().catch(() => {});
    await rm(tempRoot, { recursive: true, force: true }).catch(() => {});
    throw error;
  }
}
