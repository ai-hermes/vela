/**
 * Spawn a built Vela runtime (`runtime/dist/server.js`) as a black box for the TCK.
 *
 * The process is configured entirely through environment variables, bound to an
 * ephemeral loopback port (`VELA_PORT=0`), and cleaned up together with its mock
 * model server and temp directories even when startup or a test fails.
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
export const DEFAULT_DATABASE_URL = "postgresql://vela:local-vela-only@127.0.0.1:55439/vela";

const RUNTIME_DIR = fileURLToPath(new URL("../../runtime/", import.meta.url));
const START_TIMEOUT_MS = 30000;

function buildEnv({ adapter, harnessId, token, workspaceRoot, stateDir, mockUrl, databaseUrl, schema }) {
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
    env.VELA_LLM_API = "chat_completions";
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

export async function startRuntime(adapter, options = {}) {
  if (!ADAPTERS.includes(adapter)) {
    throw new Error(`unknown adapter ${JSON.stringify(adapter)}; expected ${ADAPTERS.join(" or ")}`);
  }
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
  const schema =
    options.schema ??
    (process.env.TCK_SCHEMA?.trim() || process.env.VELA_SCHEMA?.trim() || "vela");

  const env = buildEnv({
    adapter,
    harnessId,
    token,
    workspaceRoot,
    stateDir,
    mockUrl: mock.url,
    databaseUrl,
    schema,
  });

  let stderr = "";
  let stdout = "";
  let stdoutBuffer = "";
  const events = [];
  let resolveListening;
  let rejectListening;
  const listening = new Promise((resolve, reject) => {
    resolveListening = resolve;
    rejectListening = reject;
  });
  let listeningTimer;
  let child;

  try {
    await mkdir(workspaceRoot, { recursive: true });
    await mkdir(stateDir, { recursive: true });

    child = spawn(process.execPath, ["dist/server.js"], {
      cwd: RUNTIME_DIR,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });

    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      stdout += chunk;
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
      stderr += chunk;
      if (stderr.length > 16384) stderr = stderr.slice(-16384);
    });
    child.once("exit", (code, signal) => {
      rejectListening(
        new Error(
          `runtime ${adapter} exited before listening (code=${code}, signal=${signal})\nstderr:\n${stderr}\nstdout:\n${stdout.slice(-2000)}`,
        ),
      );
    });

    listeningTimer = setTimeout(() => {
      rejectListening(
        new Error(
          `runtime ${adapter} did not report listening within ${START_TIMEOUT_MS}ms\nstderr:\n${stderr}\nstdout:\n${stdout.slice(-2000)}`,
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
        throw new Error(`runtime ${adapter} exited before /health was ready\nstderr:\n${stderr}`);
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
        `runtime ${adapter} /health did not return 200 within 5000ms; last=${JSON.stringify(lastHealth)}\nstderr:\n${stderr}`,
      );
    }

    let stopped = false;
    const runtime = {
      adapter,
      baseUrl,
      token,
      harnessId,
      mock,
      client,
      child,
      events,
      tempRoot,
      workspaceRoot,
      stateDir,
      health: healthBody,
      stderr: () => stderr,
      stdout: () => stdout,
      async stop() {
        if (stopped) return;
        stopped = true;
        await stopChild(child);
        await mock.close().catch(() => {});
        await rm(tempRoot, { recursive: true, force: true }).catch(() => {});
      },
    };
    return runtime;
  } catch (error) {
    clearTimeout(listeningTimer);
    await stopChild(child);
    await mock.close().catch(() => {});
    await rm(tempRoot, { recursive: true, force: true }).catch(() => {});
    throw error;
  }
}
