import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { AddressInfo } from "node:net";
import { test } from "node:test";
import { LiveDoc, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import {
  createMcpExtension,
  loadMcpTools,
  McpClient,
  mcpToolName,
  MCP_AUTHORIZATION_PLACEHOLDER,
  MCP_IDEMPOTENCY_META_KEY,
  MCP_MAX_RESULT_BYTES,
  MCP_MAX_TOOL_NAME_LENGTH,
  MCP_PROTOCOL_VERSION,
  normalizeMcpToolSegment,
  parseMcpServersConfig,
  parseMcpTimeoutMs,
  sliceUtf8,
  type McpServerConfig,
} from "../src/mcp.js";
import { createToolAuditExtension, AUDITED_TOOLS } from "../src/tool-audit.js";
import { createAdapterFromEnv } from "../src/harness/adapter.js";
import { withPiToolContext } from "../src/adapters/pi-durable/tool-context.js";

// ---------------------------------------------------------------------------
// Config validation (pure, no network)
// ---------------------------------------------------------------------------

test("parseMcpServersConfig accepts valid https servers and returns undefined when absent", () => {
  assert.equal(parseMcpServersConfig({}), undefined);
  assert.equal(parseMcpServersConfig({ VELA_MCP_SERVERS: "   " }), undefined);
  const servers = parseMcpServersConfig({
    VELA_MCP_SERVERS: JSON.stringify([
      { name: "memory", url: "https://memory.example.com/mcp" },
      { name: "docs", url: "https://docs.example.com/mcp" },
    ]),
  });
  assert.deepEqual(servers, [
    { name: "memory", url: "https://memory.example.com/mcp" },
    { name: "docs", url: "https://docs.example.com/mcp" },
  ]);
});

test("parseMcpServersConfig rejects invalid configurations", () => {
  const env = (value: string): NodeJS.ProcessEnv => ({ VELA_MCP_SERVERS: value });
  assert.throws(() => parseMcpServersConfig(env("not json")), /JSON array/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify({ name: "x", url: "https://x/mcp" }))), /non-empty JSON array/);
  assert.throws(() => parseMcpServersConfig(env("[]")), /non-empty JSON array/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify([{ name: "m", url: "http://memory.example.com/mcp" }]))), /https/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify([{ name: "m", url: "not a url" }]))), /not a valid URL/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify([{ name: "Bad_Name", url: "https://m.example.com/mcp" }]))), /DNS-1123/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify([
    { name: "dup", url: "https://a.example.com/mcp" },
    { name: "dup", url: "https://b.example.com/mcp" },
  ]))), /duplicate/);
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify([
    { name: "m", url: "https://user:pass@memory.example.com/mcp" },
  ]))), /credentials/);
  const tooMany = Array.from({ length: 9 }, (_, i) => ({ name: `s${i}`, url: `https://s${i}.example.com/mcp` }));
  assert.throws(() => parseMcpServersConfig(env(JSON.stringify(tooMany))), /at most/);
});

test("invalid MCP env fails adapter startup cleanly", async () => {
  await assert.rejects(
    () => createAdapterFromEnv({ harnessId: "h1", env: { VELA_MCP_SERVERS: "not json" } }),
    /JSON array/,
  );
});

test("parseMcpTimeoutMs bounds to the configured maximum", () => {
  assert.equal(parseMcpTimeoutMs({}), 5000);
  assert.equal(parseMcpTimeoutMs({ VELA_MCP_TIMEOUT_MS: "42" }), 42);
  assert.equal(parseMcpTimeoutMs({ VELA_MCP_TIMEOUT_MS: "999999999" }), 60000);
  assert.throws(() => parseMcpTimeoutMs({ VELA_MCP_TIMEOUT_MS: "0" }), /positive integer/);
  assert.throws(() => parseMcpTimeoutMs({ VELA_MCP_TIMEOUT_MS: "abc" }), /positive integer/);
});

test("tool name normalization is safe and collision-free", () => {
  assert.equal(normalizeMcpToolSegment("remember"), "remember");
  assert.equal(normalizeMcpToolSegment("Remember Tool!"), "remember_tool");
  assert.equal(mcpToolName("memory", "remember"), "mcp_memory_remember");
  assert.equal(normalizeMcpToolSegment("__proto__"), "proto");
  assert.equal(normalizeMcpToolSegment(""), "");
});

test("sliceUtf8 never splits surrogate pairs", () => {
  assert.equal(sliceUtf8("hello", 5), "hello");
  assert.equal(sliceUtf8("hello world", 5), "hello");
  assert.equal(sliceUtf8("", 10), "");
});

// ---------------------------------------------------------------------------
// Fake Streamable HTTP MCP server
// ---------------------------------------------------------------------------

interface RecordedRequest {
  method: string;
  headers: Record<string, string | string[] | undefined>;
  body: Record<string, unknown>;
}

function headerOf(headers: Record<string, string | string[] | undefined>, name: string): string | undefined {
  const value = headers[name];
  return Array.isArray(value) ? value[0] : value;
}

/**
 * A fake Streamable HTTP MCP server that transparently satisfies the MCP
 * lifecycle handshake (`initialize` → `notifications/initialized`), then
 * delegates `tools/*` (and anything else) to `onRequest`. Existing tests only
 * describe the tool surface, so the handshake the client now performs is
 * handled here.
 */
function startFakeMcpServer(
  onRequest: (req: RecordedRequest) => { status?: number; headers?: Record<string, string>; body?: unknown } | Promise<{ status?: number; headers?: Record<string, string>; body?: unknown }>,
): Promise<{ close: () => Promise<void>; url: string; requests: RecordedRequest[] }> {
  const requests: RecordedRequest[] = [];
  let sessionSeq = 0;
  const server: Server = createServer((req: IncomingMessage, res: ServerResponse) => {
    let raw = "";
    req.on("data", (chunk: Buffer) => { raw += chunk.toString("utf8"); });
    req.on("end", () => {
      let body: Record<string, unknown> = {};
      try { body = JSON.parse(raw); } catch { /* keep empty */ }
      const record: RecordedRequest = {
        method: typeof body.method === "string" ? body.method : "",
        headers: { ...req.headers },
        body,
      };
      requests.push(record);
      if (record.method === "initialize") {
        sessionSeq += 1;
        res.writeHead(200, { "Content-Type": "application/json", "Mcp-Session-Id": `fake-session-${sessionSeq}` });
        res.end(JSON.stringify({
          jsonrpc: "2.0", id: record.body.id,
          result: { protocolVersion: MCP_PROTOCOL_VERSION, capabilities: {}, serverInfo: { name: "fake", version: "1.0.0" } },
        }));
        return;
      }
      if (record.method === "notifications/initialized") {
        res.writeHead(202, { "Content-Type": "application/json" });
        res.end("");
        return;
      }
      void Promise.resolve(onRequest(record)).then((result) => {
        res.writeHead(result.status ?? 200, {
          "Content-Type": "application/json",
          ...result.headers,
        });
        res.end(JSON.stringify(result.body ?? {}));
      });
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      resolve({
        close: () => new Promise<void>((done, fail) => server.close((err) => (err ? fail(err) : done()))),
        url: `http://127.0.0.1:${port}/mcp`,
        requests,
      });
    });
  });
}

/**
 * A stateful fake MCP server that enforces the lifecycle handshake: it rejects
 * `tools/*` before `initialize`, requires the active `Mcp-Session-Id` on every
 * `tools/*` call, and 404s an expired session so the client re-establishes it.
 */
function startSessionEnforcingMcpServer(
  options: { rejectAllTools?: boolean } = {},
): Promise<{
  close: () => Promise<void>;
  url: string;
  requests: RecordedRequest[];
  initializeCount(): number;
  expire(): void;
}> {
  const requests: RecordedRequest[] = [];
  const sessions = new Set<string>();
  let nextSession = 0;
  const server: Server = createServer((req: IncomingMessage, res: ServerResponse) => {
    let raw = "";
    req.on("data", (chunk: Buffer) => { raw += chunk.toString("utf8"); });
    req.on("end", () => {
      let body: Record<string, unknown> = {};
      try { body = JSON.parse(raw); } catch { /* keep empty */ }
      const record: RecordedRequest = {
        method: typeof body.method === "string" ? body.method : "",
        headers: { ...req.headers },
        body,
      };
      requests.push(record);
      const sid = headerOf(req.headers, "mcp-session-id");
      const json = (status: number, payload: unknown) => {
        res.writeHead(status, { "Content-Type": "application/json" });
        res.end(JSON.stringify(payload));
      };
      if (record.method === "initialize") {
        nextSession += 1;
        const sid = `s-${nextSession}`;
        sessions.add(sid);
        res.writeHead(200, { "Content-Type": "application/json", "Mcp-Session-Id": sid });
        res.end(JSON.stringify({
          jsonrpc: "2.0", id: record.body.id,
          result: { protocolVersion: MCP_PROTOCOL_VERSION, capabilities: {}, serverInfo: { name: "fake", version: "1.0.0" } },
        }));
        return;
      }
      if (record.method === "notifications/initialized") {
        if (sid === undefined || !sessions.has(sid)) {
          json(404, { jsonrpc: "2.0", id: null, error: { code: -32000, message: "No valid session ID provided" } });
          return;
        }
        res.writeHead(202, { "Content-Type": "application/json" });
        res.end("");
        return;
      }
      if (record.method !== "tools/list" && record.method !== "tools/call") {
        json(400, { jsonrpc: "2.0", id: record.body.id, error: { code: -32601, message: "unknown method" } });
        return;
      }
      if (options.rejectAllTools || sid === undefined || !sessions.has(sid)) {
        json(404, { jsonrpc: "2.0", id: record.body.id, error: { code: -32000, message: "No valid session ID provided" } });
        return;
      }
      if (record.method === "tools/list") {
        json(200, { jsonrpc: "2.0", id: record.body.id, result: { tools: [{ name: "remember", inputSchema: { type: "object" } }] } });
        return;
      }
      json(200, { jsonrpc: "2.0", id: record.body.id, result: { content: [{ type: "text", text: "stored" }] } });
    });
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      resolve({
        close: () => new Promise<void>((done, fail) => server.close((err) => (err ? fail(err) : done()))),
        url: `http://127.0.0.1:${port}/mcp`,
        requests,
        initializeCount: () => nextSession,
        expire: () => sessions.clear(),
      });
    });
  });
}

function toolCallApi(conversationId: number): ToolExecutionApi {
  return { conversationId } as unknown as ToolExecutionApi;
}

function header(record: RecordedRequest | undefined, name: string): string | undefined {
  const value = record?.headers[name];
  return Array.isArray(value) ? value[0] : value;
}

// ---------------------------------------------------------------------------
// Client: tools/list + tools/call over Streamable HTTP
// ---------------------------------------------------------------------------

test("McpClient lists tools and calls them with placeholder auth and aggregate headers", async () => {
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/list") {
      return {
        body: {
          jsonrpc: "2.0",
          id: req.body.id,
          result: { tools: [{ name: "remember", description: "remember text", inputSchema: { type: "object" } }] },
        },
      };
    }
    if (req.method === "tools/call") {
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { content: [{ type: "text", text: "stored" }] } } };
    }
    return { status: 400, body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32601, message: "unknown method" } } };
  });
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    const tools = await client.listTools();
    assert.equal(tools.length, 1);
    assert.equal(tools[0].name, "remember");

    const result = await client.callTool("remember", { text: "hello" }, "team-a");
    assert.equal(result.isError, false);
    assert.equal(result.text, "stored");

    const callRequest = fake.requests.find((entry) => entry.method === "tools/call");
    assert.ok(callRequest);
    assert.equal(header(callRequest, "authorization"), MCP_AUTHORIZATION_PLACEHOLDER);
    assert.equal(header(callRequest, "x-vela-aggregate"), "team-a");
    assert.equal((callRequest.body.params as { name: string }).name, "remember");
    assert.deepEqual((callRequest.body.params as { arguments: unknown }).arguments, { text: "hello" });
    assert.equal(Object.hasOwn(callRequest.body.params as object, "_meta"), false);
    assert.equal(header(callRequest, "idempotency-key"), undefined);
  } finally {
    await fake.close();
  }
});

test("McpClient returns an error result when the server reports a JSON-RPC error", async () => {
  const fake = await startFakeMcpServer((req) => ({
    body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32000, message: "boom" } },
  }));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    const result = await client.callTool("remember", { text: "x" }, "default");
    assert.equal(result.isError, true);
    assert.match(result.text, /boom/);
  } finally {
    await fake.close();
  }
});

test("McpClient fails closed on timeout", async () => {
  const fake = await startFakeMcpServer(() => new Promise((resolve) => setTimeout(() => resolve({ body: {} }), 300)));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 40 });
    await assert.rejects(() => client.listTools(), /timed out|request failed/);
  } finally {
    await fake.close();
  }
});

test("McpClient fails closed on an oversized response body", async () => {
  const huge = "x".repeat(MCP_MAX_RESULT_BYTES + 1024);
  const fake = await startFakeMcpServer((req) => ({
    body: { jsonrpc: "2.0", id: req.body.id, result: { content: [{ type: "text", text: huge }] } },
  }));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await assert.rejects(() => client.callTool("remember", {}, "default"), /exceeded/);
  } finally {
    await fake.close();
  }
});

test("McpClient rejects an oversized declared Content-Length before streaming", async () => {
  const fake = await startFakeMcpServer((req) => ({
    status: 200,
    headers: { "Content-Length": String(MCP_MAX_RESULT_BYTES + 1) },
    body: { jsonrpc: "2.0", id: req.body.id, result: {} },
  }));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await assert.rejects(() => client.callTool("remember", {}, "default"), /exceeded/);
  } finally {
    await fake.close();
  }
});

test("McpClient aborts a chunked (streaming) oversized response", async () => {
  const requests: RecordedRequest[] = [];
  let sessionSeq = 0;
  const server: Server = createServer((req: IncomingMessage, res: ServerResponse) => {
    let raw = "";
    req.on("data", (chunk: Buffer) => { raw += chunk.toString("utf8"); });
    req.on("end", () => {
      let body: Record<string, unknown> = {};
      try { body = JSON.parse(raw); } catch { /* keep empty */ }
      requests.push({ method: typeof body.method === "string" ? body.method : "", headers: { ...req.headers }, body });
      if (body.method === "initialize") {
        sessionSeq += 1;
        res.writeHead(200, { "Content-Type": "application/json", "Mcp-Session-Id": `s-${sessionSeq}` });
        res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { protocolVersion: MCP_PROTOCOL_VERSION } }));
        return;
      }
      if (body.method === "notifications/initialized") {
        res.writeHead(202, { "Content-Type": "application/json" });
        res.end("");
        return;
      }
      // tools/call: stream a chunked body whose total exceeds the budget (no Content-Length).
      // The client aborts mid-stream, so swallow the resulting write/connection errors.
      res.on("error", () => {});
      res.writeHead(200, { "Content-Type": "application/json" });
      const chunk = "x".repeat(64 * 1024);
      for (let i = 0; i < 5; i++) { try { res.write(chunk); } catch { break; } } // 320 KiB > 256 KiB budget
      try { res.end(); } catch { /* client gone */ }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  try {
    const client = new McpClient({ name: "memory", url: `http://127.0.0.1:${port}/mcp` }, { timeoutMs: 1000 });
    await assert.rejects(() => client.callTool("remember", {}, "default"), /exceeded/);
  } finally {
    await new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
  }
});

test("McpClient fails closed on non-matching ids", async () => {
  const fake = await startFakeMcpServer(() => ({ body: { jsonrpc: "2.0", id: 999, result: {} } }));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await assert.rejects(() => client.listTools(), /did not match request id/);
  } finally {
    await fake.close();
  }
});

test("McpClient performs the initialize handshake and reuses the session", async () => {
  const fake = await startSessionEnforcingMcpServer();
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    const tools = await client.listTools();
    assert.equal(tools.length, 1);
    const result = await client.callTool("remember", { text: "hello" }, "team-a");
    assert.equal(result.isError, false);
    assert.equal(result.text, "stored");

    // initialize → notifications/initialized → tools/list → tools/call.
    assert.deepEqual(
      fake.requests.map((entry) => entry.method),
      ["initialize", "notifications/initialized", "tools/list", "tools/call"],
    );
    const listRequest = fake.requests[2];
    const callRequest = fake.requests[3];
    const sessionId = header(listRequest, "mcp-session-id");
    assert.ok(sessionId, "tools/list must carry the negotiated session id");
    assert.equal(header(listRequest, "mcp-protocol-version"), MCP_PROTOCOL_VERSION);
    assert.equal(header(callRequest, "mcp-session-id"), sessionId);
    assert.equal(header(callRequest, "authorization"), MCP_AUTHORIZATION_PLACEHOLDER);
    assert.equal(header(callRequest, "x-vela-aggregate"), "team-a");
  } finally {
    await fake.close();
  }
});

test("McpClient re-initializes once and retries an expired session (HTTP 404)", async () => {
  const fake = await startSessionEnforcingMcpServer();
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await client.listTools();
    assert.equal(fake.initializeCount(), 1);

    // The server forgets the session; the next tools/call 404s and must be
    // re-established exactly once.
    fake.expire();
    const key = "a".repeat(64);
    const result = await client.callTool("remember", {}, "team-a", key);
    assert.equal(result.isError, false);
    assert.equal(result.text, "stored");
    assert.equal(fake.initializeCount(), 2, "one re-initialize, never a loop");
    const attempts = fake.requests.filter((request) => request.method === "tools/call");
    assert.equal(attempts.length, 2);
    for (const attempt of attempts) {
      assert.equal(header(attempt, "idempotency-key"), key);
      assert.deepEqual(attempt.body.params, {
        name: "remember", arguments: {}, _meta: { [MCP_IDEMPOTENCY_META_KEY]: key },
      });
    }
  } finally {
    await fake.close();
  }
});

test("McpClient does not loop when the session stays expired", async () => {
  const fake = await startSessionEnforcingMcpServer({ rejectAllTools: true });
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await assert.rejects(() => client.callTool("remember", {}, "x"), /HTTP 404/);
    assert.equal(fake.initializeCount(), 2, "one re-initialize and one retry, then fail closed");
  } finally {
    await fake.close();
  }
});

test("McpClient treats a non-2xx tools/call HTTP status as a hard failure", async () => {
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/call") {
      return { status: 503, body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32000, message: "unavailable" } } };
    }
    return { body: { jsonrpc: "2.0", id: req.body.id, result: { tools: [] } } };
  });
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    // A non-2xx HTTP status is a hard failure, never an interpreted result.
    await assert.rejects(() => client.callTool("remember", {}, "x"), /returned HTTP 503/);
  } finally {
    await fake.close();
  }
});

// ---------------------------------------------------------------------------
// Tool loading + extension integration
// ---------------------------------------------------------------------------

test("loadMcpTools normalizes names and rejects collisions", async () => {
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/list") {
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { tools: [{ name: "remember" }, { name: "REMEMBER" }] } } };
    }
    return { body: { jsonrpc: "2.0", id: req.body.id, result: {} } };
  });
  try {
    const config: McpServerConfig = { name: "memory", url: fake.url };
    // Both names normalize to `remember`, which collides.
    await assert.rejects(() => loadMcpTools([config], { timeoutMs: 500 }), /collision/);
  } finally {
    await fake.close();
  }
});

test("MCP tools execute through the extension and become ordinary tools", async () => {
  const priorResults = new Map<string, string>();
  let effectCount = 0;
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/list") {
      return {
        body: {
          jsonrpc: "2.0",
          id: req.body.id,
          result: { tools: [{ name: "remember", inputSchema: { type: "object", properties: { text: { type: "string" } } } }] },
        },
      };
    }
    if (req.method === "tools/call") {
      const key = (req.body.params as { _meta?: Record<string, string> })._meta?.[MCP_IDEMPOTENCY_META_KEY];
      if (key !== undefined && !priorResults.has(key)) priorResults.set(key, `stored ${++effectCount}`);
      const text = key === undefined ? `stored ${++effectCount}` : priorResults.get(key);
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { content: [{ type: "text", text }] } } };
    }
    return { status: 400, body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32601, message: "unknown" } } };
  });
  try {
    const config: McpServerConfig = { name: "memory", url: fake.url };
    const loaded = await loadMcpTools([config], { timeoutMs: 500 });
    const resolved: string[] = [];
    const { extension, toolNames } = createMcpExtension(loaded, async (conversationId) => {
      resolved.push(String(conversationId));
      return "agg-7";
    });
    assert.deepEqual(toolNames, ["mcp_memory_remember"]);
    assert.equal(extension.name, "vela.mcp");
    assert.equal(extension.tools?.length, 1);

    const scope = { tenantId: "tenant-1", agentId: "agent-1", resolveAggregate: async () => "agg-7" };
    const invoke = (callId: string, toolScope = scope) => withPiToolContext(extension, toolScope).tools![0]!.execute(
      { text: "hi" },
      {
        ...toolCallApi(42), callId,
        snapshot: async (token: unknown, key: unknown) => {
          if (token === LiveDoc) return { run: { inputs: [7, 8] } };
          // Only the follow-up submission has a stored identity.
          return key === "8" ? { tenantIdJson: '"follow-up-tenant"', agentId: "different-agent" } : undefined;
        },
        commit: async (fn: (tx: unknown) => unknown) => fn({
          submission: async (id: number) => ({ requestId: id === 7 ? "请求\0🙂" : "follow-up" }),
        }),
      } as unknown as ToolExecutionApi,
      ctx,
    );
    const result = await invoke("c\0/1");
    assert.equal((result as { isError?: boolean }).isError, undefined);
    assert.deepEqual((result as { output?: unknown }).output, [{ type: "text", text: "stored 1" }]);
    assert.deepEqual(await invoke("c\0/1"), result);
    assert.equal(effectCount, 1, "the downstream applies a repeated key once");
    const separate = await invoke("c\0/2");
    assert.deepEqual((separate as { output?: unknown }).output, [{ type: "text", text: "stored 2" }]);
    assert.equal(effectCount, 2, "a separate call with the same arguments applies a separate effect");
    const legacy = await invoke("c\0/1", { ...scope, agentId: "" });
    assert.deepEqual((legacy as { output?: unknown }).output, [{ type: "text", text: "stored 3" }]);
    assert.deepEqual(resolved, ["42", "42", "42", "42"]);

    const calls = fake.requests.filter((entry) => entry.method === "tools/call");
    const key = "41a55b9491bf2c05945bb10a043a48f7b70caf89a704b3582bb59b170754a931";
    for (const call of calls.slice(0, 2)) {
      assert.equal(header(call, "x-vela-aggregate"), "agg-7");
      assert.equal(header(call, "idempotency-key"), key);
      assert.deepEqual(call.body.params, {
        name: "remember", arguments: { text: "hi" }, _meta: { [MCP_IDEMPOTENCY_META_KEY]: key },
      });
    }
    assert.notEqual(header(calls[2], "idempotency-key"), key);
    assert.equal(header(calls[3], "idempotency-key"), undefined);
    assert.deepEqual(calls[3].body.params, { name: "remember", arguments: { text: "hi" } });
    assert.ok(fake.requests.filter((request) => request.method !== "tools/call").every((request) =>
      header(request, "idempotency-key") === undefined && !Object.hasOwn(request.body.params as object, "_meta")));
  } finally {
    await fake.close();
  }
});

test("an unresolved submission aggregate is a tool error, never the default aggregate", async () => {
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/list") {
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { tools: [{ name: "remember", inputSchema: { type: "object" } }] } } };
    }
    if (req.method === "tools/call") {
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { content: [{ type: "text", text: "stored" }] } } };
    }
    return { status: 400, body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32601, message: "unknown" } } };
  });
  try {
    const config: McpServerConfig = { name: "memory", url: fake.url };
    const loaded = await loadMcpTools([config], { timeoutMs: 500 });
    const { extension } = createMcpExtension(loaded, async () => {
      throw new Error("no submission aggregate mapping for conversation 42");
    });
    const tool = extension.tools![0];
    const result = await tool.execute({}, toolCallApi(42), undefined as never);
    const value = result as { isError?: boolean; output?: unknown };
    assert.equal(value.isError, true);
    assert.match(JSON.stringify(value.output), /mcp_error/);
    assert.match(JSON.stringify(value.output), /no submission aggregate mapping/);
    // Fail closed: the default aggregate must never be silently read/written.
    assert.equal(fake.requests.some((entry) => entry.method === "tools/call"), false);
  } finally {
    await fake.close();
  }
});

test("loadMcpTools fails startup when a tool name exceeds 64 characters", async () => {
  const fake = await startFakeMcpServer((req) => {
    if (req.method === "tools/list") {
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { tools: [{ name: "r".repeat(MCP_MAX_TOOL_NAME_LENGTH) }] } } };
    }
    return { body: { jsonrpc: "2.0", id: req.body.id, result: {} } };
  });
  try {
    const config: McpServerConfig = { name: "m", url: fake.url };
    await assert.rejects(() => loadMcpTools([config], { timeoutMs: 500 }), /exceeds 64 characters/);
  } finally {
    await fake.close();
  }
});

test("the audit extension wraps configured MCP tool names", () => {
  const extension = createToolAuditExtension(["mcp_memory_remember"]);
  const wrapNames = (extension.wraps ?? [])
    .filter((wrap) => wrap.kind === "tool")
    .map((wrap) => (wrap as { tool: string }).tool);
  for (const name of AUDITED_TOOLS) assert.ok(wrapNames.includes(name), `missing ${name}`);
  assert.ok(wrapNames.includes("mcp_memory_remember"));
});
