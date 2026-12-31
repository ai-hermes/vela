import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { BusyError, UnsupportedError, createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { createOpenAIHarnessServer } from "../src/adapters/openai-agents/server.js";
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
      body: JSON.stringify({ requestId: "http-1", prompt: "echo", tenantId, agentId }),
    });
    assert.equal(submit.status, 202);
    const submissionId = (submit.body as { submissionId: number }).submissionId;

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
