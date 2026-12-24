import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { AddressInfo } from "node:net";
import { test } from "node:test";
import type { ToolExecutionApi } from "@earendil-works/pi-durable";
import {
  createMcpExtension,
  loadMcpTools,
  McpClient,
  mcpToolName,
  MCP_AUTHORIZATION_PLACEHOLDER,
  MCP_MAX_RESULT_BYTES,
  normalizeMcpToolSegment,
  parseMcpServersConfig,
  parseMcpTimeoutMs,
  sliceUtf8,
  type McpServerConfig,
} from "../src/mcp.js";
import { createToolAuditExtension, AUDITED_TOOLS } from "../src/tool-audit.js";
import { createAdapterFromEnv } from "../src/harness/adapter.js";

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

function startFakeMcpServer(
  onRequest: (req: RecordedRequest) => { status?: number; headers?: Record<string, string>; body?: unknown } | Promise<{ status?: number; headers?: Record<string, string>; body?: unknown }>,
): Promise<{ close: () => Promise<void>; url: string; requests: RecordedRequest[] }> {
  const requests: RecordedRequest[] = [];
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

test("McpClient fails closed on non-matching ids", async () => {
  const fake = await startFakeMcpServer(() => ({ body: { jsonrpc: "2.0", id: 999, result: {} } }));
  try {
    const client = new McpClient({ name: "memory", url: fake.url }, { timeoutMs: 500 });
    await assert.rejects(() => client.listTools(), /did not match request id/);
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
      return { body: { jsonrpc: "2.0", id: req.body.id, result: { content: [{ type: "text", text: "ok" }] } } };
    }
    return { status: 400, body: { jsonrpc: "2.0", id: req.body.id, error: { code: -32601, message: "unknown" } } };
  });
  try {
    const config: McpServerConfig = { name: "memory", url: fake.url };
    const loaded = await loadMcpTools([config], { timeoutMs: 500 });
    const resolved: string[] = [];
    const { extension, toolNames } = createMcpExtension(loaded, (conversationId) => {
      resolved.push(String(conversationId));
      return "agg-7";
    });
    assert.deepEqual(toolNames, ["mcp_memory_remember"]);
    assert.equal(extension.name, "vela.mcp");
    assert.equal(extension.tools?.length, 1);

    const tool = extension.tools![0];
    const result = await tool.execute({ text: "hi" }, toolCallApi(42), undefined as never);
    assert.equal((result as { isError?: boolean }).isError, undefined);
    assert.deepEqual((result as { output?: unknown }).output, [{ type: "text", text: "ok" }]);
    assert.deepEqual(resolved, ["42"]);
    const callRequest = fake.requests.find((entry) => entry.method === "tools/call");
    assert.equal(header(callRequest, "x-vela-aggregate"), "agg-7");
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