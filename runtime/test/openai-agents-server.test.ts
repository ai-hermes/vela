import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { BusyError, UnsupportedError, createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { createOpenAIHarnessServer } from "../src/adapters/openai-agents/server.js";
import { FileSessionStore, FileWorkspaceStore } from "../src/adapters/openai-agents/store.js";
import type { OpenAIHarnessAdapter } from "../src/adapters/openai-agents/types.js";
import { currentToolContext, type ToolContext } from "../src/tool-context.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const TOKEN = "test-token-at-least-16-chars";

async function jsonFetch(url: string, init: RequestInit = {}): Promise<{ status: number; body: unknown }> {
  const response = await fetch(url, {
    ...init,
    headers: { authorization: `Bearer ${TOKEN}`, "content-type": "application/json", ...(init.headers ?? {}) },
  });
  const text = await response.text();
  return { status: response.status, body: text === "" ? undefined : JSON.parse(text) };
}

test("server exposes the protocol endpoints end to end", async () => {
  const mock = await createMockModelServer((call) =>
    call.index % 2 === 1
      ? { toolCalls: [{ id: "call_http", name: "bash", arguments: { command: "echo over-http" } }] }
      : { text: "http answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-server-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const invocations: ToolContext[] = [];
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
    env: {},
    now: () => {
      const invocation = currentToolContext();
      if (invocation) invocations.push(invocation);
      return Date.now();
    },
  });
  const app = createOpenAIHarnessServer({ adapter, token: TOKEN });
  const { port } = await app.listen(0, "127.0.0.1");
  const base = `http://127.0.0.1:${port}`;
  try {
    // Unauthenticated /readyz is allowed and opens the adapter.
    const ready = await fetch(`${base}/readyz`);
    assert.equal(ready.status, 200);

    // Missing token is a 401.
    const unauthorized = await fetch(`${base}/capabilities`);
    assert.equal(unauthorized.status, 401);

    const caps = await jsonFetch(`${base}/capabilities`);
    assert.equal(caps.status, 200);
    assert.equal((caps.body as { harness: string }).harness, "openai-agents");

    const tenantId = " tenant ";
    const agentId = "ABCD0000-0000-4000-8000-000000000001";
    const submit = await jsonFetch(`${base}/submissions`, {
      method: "POST",
      body: JSON.stringify({ requestId: "http-1", prompt: "echo", tenantId, agentId, runBudget: null }),
    });
    assert.equal(submit.status, 202);
    const submissionId = (submit.body as { submissionId: number }).submissionId;
    const withPolicy = (requestId: string, toolCallPolicy: unknown) => jsonFetch(`${base}/submissions`, {
      method: "POST",
      body: JSON.stringify({ requestId, prompt: "echo", toolCallPolicy }),
    });
    assert.deepEqual(await withPolicy("fresh-policy", { matchAll: true }), {
      status: 400, body: { error: "toolCallPolicy is not supported" },
    });
    assert.deepEqual(await withPolicy("http-1", null), submit);

    // Consume the SSE stream until it ends.
    const stream = await fetch(`${base}/submissions/${submissionId}/stream`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    assert.equal(stream.status, 200);
    const text = await stream.text();
    assert.match(text, /event: progress/);
    assert.match(text, /"callId":"call_http"/);

    const status = await jsonFetch(`${base}/submissions/${submissionId}`);
    assert.equal(status.status, 200);
    assert.equal((status.body as { status: string }).status, "done");
    assert.equal(await adapter.pricingTable(submissionId), undefined);
    assert.equal(Object.hasOwn(status.body as object, "tenantId"), false);
    assert.equal(Object.hasOwn(status.body as object, "agentId"), false);

    const assertToolKey = (requestId: string, agentId: string) => {
      const key = createHash("sha256").update(JSON.stringify([tenantId, agentId, "default", requestId, "call_http"])).digest("hex");
      assert.ok(invocations.length > 0);
      for (const invocation of invocations.splice(0)) {
        assert.deepEqual(invocation, { callId: "call_http", idempotencyKey: key });
      }
      return key;
    };
    const firstKey = assertToolKey("http-1", agentId);
    const secondAgentId = "abcd0000-0000-4000-8000-000000000002";
    const second = await jsonFetch(`${base}/submissions`, {
      method: "POST",
      body: JSON.stringify({ requestId: "http-2", prompt: "echo", tenantId, agentId: secondAgentId }),
    });
    assert.equal(second.status, 202);
    const secondId = (second.body as { submissionId: number }).submissionId;
    const secondStream = await fetch(`${base}/submissions/${secondId}/stream`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    assert.match(await secondStream.text(), /"callId":"call_http"/);
    assert.notEqual(assertToolKey("http-2", secondAgentId), firstKey);

    const tools = await jsonFetch(`${base}/submissions/${submissionId}/tools?limit=50`);
    assert.equal(tools.status, 200);
    assert.equal((tools.body as { tools: unknown[] }).tools.length, 1);

    const invalid = await jsonFetch(`${base}/submissions/${submissionId}/tools?limit=0`);
    assert.equal(invalid.status, 400);

    const health = await jsonFetch(`${base}/health`);
    assert.equal(health.status, 200);

    const sleep = await jsonFetch(`${base}/prepare-sleep`, { method: "POST" });
    assert.equal(sleep.status, 200);
    assert.equal((sleep.body as { state: string }).state, "sleeping");
  } finally {
    await app.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("pricing admission validates before writes and retains both exact snapshots across restart", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-pricing-"));
  const mock = await createMockModelServer(() => ({ text: "priced" }));
  const configDir = join(root, "config");
  const stateRoot = join(root, "state");
  const workspaceRoot = join(root, "workspace");
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
    env: { VELA_RUN_BUDGET_PRICING: "1", VELA_CONFIG_DIR: configDir, VELA_OPENAI_CONFIG_REVISION: "verify" },
  };
  let adapter = createOpenAIHarnessAdapter(options);
  let app = createOpenAIHarnessServer({ adapter, token: TOKEN });
  t.after(async () => {
    await app.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  });
  let { port } = await app.listen(0, "127.0.0.1");
  const url = () => `http://127.0.0.1:${port}`;
  const submit = (requestId: string, runBudget?: unknown, aggregateId = "default", config?: unknown) =>
    jsonFetch(`${url()}/submissions`, {
      method: "POST",
      body: JSON.stringify({ requestId, prompt: "echo", aggregateId, runBudget, config }),
    });

  // JCS orders "10" before "2"; JSON.stringify would reorder these keys.
  const bytes = Buffer.from('{"providers":{"p":{'
    + '"10":{"inputNanoUsdPerMillion":1,"outputNanoUsdPerMillion":2},'
    + '"2":{"inputNanoUsdPerMillion":3,"outputNanoUsdPerMillion":4}}},"schemaVersion":1}');
  const digestFor = (data: string | Buffer) => `sha256:${createHash("sha256").update(data).digest("hex")}`;
  const configBytes = Buffer.from("{}");
  const config = { revisionId: "priced", digest: digestFor(configBytes) };
  const revisionPath = join(configDir, "revisions", `sha256-${config.digest.slice(7)}`, "config.json");
  await mkdir(dirname(revisionPath), { recursive: true });
  await writeFile(revisionPath, configBytes);
  const pricing = { version: "v1", digest: digestFor(bytes) };
  const snapshotPath = ({ version, digest }: typeof pricing) =>
    join(configDir, "pricing", version, `sha256-${digest.slice(7)}`, "table.json");
  const mount = async (ref: typeof pricing, data: string | Buffer) => {
    const path = snapshotPath(ref);
    await mkdir(dirname(path), { recursive: true });
    await writeFile(path, data);
  };
  await mount(pricing, bytes);
  const missingFile = { ...pricing, version: "missing-file" };
  await mkdir(dirname(snapshotPath(missingFile)), { recursive: true });
  const mismatch = { ...pricing, version: "mismatch" };
  await mount(mismatch, '{"providers":{},"schemaVersion":1}');
  const invalidBytes = '{"providers":{},"schemaVersion":2}';
  const invalidTable = { ...pricing, digest: digestFor(invalidBytes) };
  await mount(invalidTable, invalidBytes);

  assert.equal((await fetch(`${url()}/readyz`)).status, 200);
  const index = new FileWorkspaceStore(join(stateRoot, "openai-agents"));
  const originalMapping = await readFile(index.conversationsFile);
  const entriesBefore = (await readdir(root, { recursive: true })).sort();
  const rejected = { status: 400, body: { error: "budget pricing snapshot unavailable" } };
  for (const [requestId, budget, aggregateId] of [
    ["missing-version", { pricing: { ...pricing, version: "absent" } }, "new-aggregate"],
    ["missing-file", { pricing: missingFile }, "default"],
    ["digest-mismatch", { pricing: mismatch }, "default"],
    ["invalid-table", { pricing: invalidTable }, "default"],
    ["invalid-budget", null, "default"],
    ["missing-pricing", {}, "default"],
    ["invalid-ref", { pricing: { ...pricing, digest: "invalid" } }, "default"],
  ] as const) {
    assert.deepEqual(await submit(requestId, budget, aggregateId, config), rejected, requestId);
    assert.deepEqual((await readdir(root, { recursive: true })).sort(), entriesBefore, requestId);
    assert.deepEqual(await readFile(index.conversationsFile), originalMapping, requestId);
    assert.deepEqual(await index.listSubmissionRefs(), [], requestId);
  }
  assert.equal(mock.calls.length, 0);

  const accepted = { status: 202, body: { requestId: "priced", submissionId: 1 } };
  assert.deepEqual(await Promise.all([
    submit("priced", { pricing }, "default", config),
    submit("priced", { pricing }, "default", config),
  ]), [accepted, accepted]);
  const assertStoredSnapshot = async () => {
    const store = new FileSessionStore(workspaceRoot, stateRoot, "default");
    const [record, ...others] = await store.readSubmissions();
    assert.deepEqual(others, []);
    assert.deepEqual(record?.config, config);
    assert.equal(record?.configBytesBase64, configBytes.toString("base64"));
    assert.deepEqual(record?.pricingSnapshot, { ...pricing, bytesBase64: bytes.toString("base64") });
    assert.deepEqual(await adapter.pricingTable(1), JSON.parse(bytes.toString("utf8")));
    const status = await jsonFetch(`${url()}/submissions/1`);
    assert.equal(status.status, 200);
    assert.deepEqual((status.body as { config?: unknown }).config, config);
    assert.equal(Object.hasOwn(status.body as object, "configBytesBase64"), false);
    assert.equal(Object.hasOwn(status.body as object, "pricingSnapshot"), false);
  };
  await assertStoredSnapshot();
  await mock.waitForCalls(1);
  await app.close();

  await rm(snapshotPath(pricing));
  await rm(revisionPath);
  adapter = createOpenAIHarnessAdapter(options);
  app = createOpenAIHarnessServer({ adapter, token: TOKEN });
  ({ port } = await app.listen(0, "127.0.0.1"));
  assert.deepEqual(await submit("priced", { pricing }, "default", config), accepted);
  assert.deepEqual(await submit("priced", null, "default", null), accepted);
  assert.deepEqual(await submit("fresh", { pricing }), rejected);
  await assertStoredSnapshot();
  assert.equal(mock.calls.length, 1);

  assert.deepEqual(await submit("unbudgeted"), {
    status: 202,
    body: { requestId: "unbudgeted", submissionId: 2 },
  });
  assert.equal(await adapter.pricingTable(2), undefined);
  assert.equal(await adapter.pricingTable(3), undefined);
  const caps = await jsonFetch(`${url()}/capabilities`);
  assert.equal(Object.hasOwn((caps.body as { features: object }).features, "runBudget"), false);
});

test("server maps BusyError to 409 and UnsupportedError to 501", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-server-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  void workspaceRoot;
  const fake = {
    capabilities: () => ({ protocolVersion: "2", harness: "openai-agents", features: {} }),
    health: () => ({ state: "ready", harness: "openai-agents", harnessId: "openai-agents" }),
    ready: () => true,
    open: async () => ({ state: "ready", harness: "openai-agents", harnessId: "openai-agents" }),
    close: async () => undefined,
    prepareSleep: async () => {
      throw new BusyError();
    },
    wake: async () => {
      throw new UnsupportedError("nope");
    },
    status: async () => {
      throw new Error("unused");
    },
    progress: async () => ({ start: () => undefined, stop: async () => undefined }),
    toolCalls: async () => ({ tools: [], nextCursor: null }),
    submit: async () => ({ submissionId: 1, requestId: "x" }),
  } as unknown as OpenAIHarnessAdapter;
  const app = createOpenAIHarnessServer({ adapter: fake, token: TOKEN });
  const { port } = await app.listen(0, "127.0.0.1");
  try {
    const busy = await jsonFetch(`http://127.0.0.1:${port}/prepare-sleep`, { method: "POST" });
    assert.equal(busy.status, 409);
    const unsupported = await jsonFetch(`http://127.0.0.1:${port}/wake`, { method: "POST" });
    assert.equal(unsupported.status, 501);
  } finally {
    await app.close().catch(() => undefined);
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});

test("server prepare-sleep returns 409 while a run is in flight", async () => {
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-server-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot,
    stateRoot,
  });
  const app = createOpenAIHarnessServer({ adapter, token: TOKEN });
  const { port } = await app.listen(0, "127.0.0.1");
  try {
    const submit = await jsonFetch(`http://127.0.0.1:${port}/submissions`, {
      method: "POST",
      body: JSON.stringify({ requestId: "busy-http", prompt: "slow" }),
    });
    assert.equal(submit.status, 202);
    await mock.waitForCalls(1);
    const sleep = await jsonFetch(`http://127.0.0.1:${port}/prepare-sleep`, { method: "POST" });
    assert.equal(sleep.status, 409);
    await delay(10);
  } finally {
    await app.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
});
