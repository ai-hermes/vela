import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, before, after } from "node:test";

const token = "local-test-token-not-for-production";
const HELLO_DIGEST = "sha256:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
const children = new Set<ChildProcess>();
let tempDir = "";
let modulePath = "";

const FAKE_ADAPTER_SOURCE = `
import { createHash } from "node:crypto";
import { Readable } from "node:stream";

const body = "hello";
const digest = "sha256:" + createHash("sha256").update(body).digest("hex");
const good = {
  uri: "vela-runtime-artifact:art_ok",
  name: "report.txt",
  mediaType: "text/plain",
  size: body.length,
  digest,
};

export function createOpenAIHarnessAdapter(options) {
  const harnessId = options.harnessId;
  const enabled = process.env.VELA_FAKE_NO_ARTIFACTS !== "1";
  const bad = process.env.VELA_FAKE_BAD_ARTIFACTS === "1";
  const adapter = {
    harnessId,
    capabilities() {
      return {
        protocolVersion: "2",
        harness: "openai-agents",
        features: { cancel: "cooperative", ...(enabled ? { artifacts: true } : {}) },
      };
    },
    async open() { return { state: "ready", harnessId }; },
    async close() {},
    health() { return { state: "ready", harnessId }; },
    async ready() {},
    async submit() { return { submissionId: 1, status: "placed" }; },
    async status(submissionId) {
      if (submissionId !== 1) return undefined;
      return {
        submissionId: 1,
        status: "done",
        // Always present so the envelope's undeclared-producer strip is exercised.
        artifacts: bad ? [{ uri: "s3://bucket/legacy.pdf" }] : [good],
      };
    },
    async progress() {},
    async toolCalls() { return { tools: [], nextCursor: null }; },
    async prepareSleep() {},
    async wake() {},
    async cancel() { return { state: "aborted" }; },
  };
  if (enabled) {
    adapter.artifactContent = async (submissionId, artifactId) => {
      if (submissionId !== 1 || artifactId !== "art_ok") return undefined;
      return { mediaType: "text/plain", size: body.length, digest, stream: Readable.from([body]) };
    };
  }
  return adapter;
}
`;

before(() => {
  tempDir = mkdtempSync(join(tmpdir(), "vela-artifact-route-"));
  modulePath = join(tempDir, "fake-artifact-adapter.mjs");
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
  const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
  try { await exited; } finally { clearTimeout(timer); children.delete(child); }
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
  "VELA_WORKSPACE_ROOT", "VELA_STATE_DIR", "VELA_ACTOR_METADATA_DIR", "VELA_HARNESS_PREFIX",
  "VELA_HARNESS_ADAPTER", "VELA_HARNESS_ID", "VELA_OPENAI_ADAPTER_MODULE",
  "VELA_FAKE_NO_ARTIFACTS", "VELA_FAKE_BAD_ARTIFACTS",
  "AGENTGATEWAY_API_KEY", "VELA_MODEL_PROVIDER", "VELA_MODEL_ID", "VELA_LLM_BASE_URL",
  "VELA_LLM_PROVIDER", "VELA_LLM_MODEL", "VELA_LLM_API_KEY", "VELA_LLM_API",
  "VELA_LLM_CONTEXT_WINDOW", "VELA_LLM_MAX_TOKENS",
];

async function launch(overrides: Record<string, string> = {}) {
  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const name of CLEAR_ENV) delete env[name];
  Object.assign(env, {
    VELA_API_TOKEN: token,
    VELA_HARNESS_ID: "artifact-route-test",
    VELA_HOST: "127.0.0.1",
    VELA_PORT: "0",
    VELA_HARNESS_ADAPTER: "openai-agents",
    VELA_OPENAI_ADAPTER_MODULE: modulePath,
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
  async function get(path: string, auth = token) {
    const headers: Record<string, string> = {};
    if (auth !== "") headers.authorization = `Bearer ${auth}`;
    const response = await fetch(base + path, {
      headers,
      signal: AbortSignal.timeout(10000),
    });
    return { status: response.status, headers: response.headers, text: await response.text() };
  }
  return { get, stop: () => terminate(child) };
}

test("artifact route: declared producer exposes refs and streams content", async () => {
  const actor = await launch();
  try {
    const status = await actor.get("/submissions/1");
    assert.equal(status.status, 200, status.text);
    const record = JSON.parse(status.text);
    assert.deepEqual(record.artifacts, [{
      uri: "vela-runtime-artifact:art_ok",
      name: "report.txt",
      mediaType: "text/plain",
      size: 5,
      digest: HELLO_DIGEST,
    }]);

    const content = await actor.get("/submissions/1/artifacts/art_ok/content");
    assert.equal(content.status, 200, content.text);
    assert.equal(content.text, "hello");
    assert.equal(content.headers.get("content-type"), "text/plain");
    assert.equal(content.headers.get("content-length"), "5");
    assert.equal(content.headers.get("x-content-type-options"), "nosniff");
    assert.equal(content.headers.get("digest"), HELLO_DIGEST);
    assert.equal(content.headers.get("repr-digest"), content.headers.get("digest"));
    assert.equal(content.headers.get("cache-control"), "no-store");

    assert.equal((await actor.get("/submissions/1/artifacts/art_unknown/content")).status, 404);
    assert.equal((await actor.get("/submissions/999/artifacts/art_ok/content")).status, 404);
    assert.equal((await actor.get("/submissions/1/artifacts/art_ok/content", "")).status, 401);
    assert.equal((await actor.get("/submissions/1/artifacts/bad%20id/content")).status, 404);
  } finally {
    await actor.stop();
  }
});

test("artifact route: undeclared producer hides artifacts and the endpoint", async () => {
  const actor = await launch({ VELA_FAKE_NO_ARTIFACTS: "1" });
  try {
    const caps = JSON.parse((await actor.get("/capabilities")).text);
    assert.equal("artifacts" in caps.features, false);
    const status = JSON.parse((await actor.get("/submissions/1")).text);
    assert.equal("artifacts" in status, false, "legacy artifacts must be stripped");
    assert.equal((await actor.get("/submissions/1/artifacts/art_ok/content")).status, 404);
  } finally {
    await actor.stop();
  }
});

test("artifact route: malformed published refs are dropped instead of exposed", async () => {
  const actor = await launch({ VELA_FAKE_BAD_ARTIFACTS: "1" });
  try {
    const status = JSON.parse((await actor.get("/submissions/1")).text);
    assert.equal("artifacts" in status, false);
  } finally {
    await actor.stop();
  }
});
