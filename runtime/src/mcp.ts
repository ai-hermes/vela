/**
 * Generic Streamable HTTP MCP client bridge for the pi-durable runtime.
 *
 * Design: `docs/reference-samples.md` §3–§4 (batch 5.4b). `VELA_MCP_SERVERS`
 * is a JSON array of `{name,url}` servers. Configuration is parsed and strictly
 * validated at construction with no network access; an invalid value fails
 * startup. MCP tools are loaded once on `ready()` (a single `tools/list` call,
 * cached) and exposed as `mcp_<server>_<tool>` — ordinary tools that flow
 * through `ToolCallRecord`/`tool-audit` and can be gated by
 * `VELA_APPROVAL_TOOLS` like any other tool.
 *
 * Every client performs the MCP lifecycle handshake before its first
 * `tools/list`: an `initialize` request (negotiating the protocol version),
 * followed by a `notifications/initialized` notification, capturing the
 * `Mcp-Session-Id` response header. Subsequent requests send that session id
 * and the negotiated `MCP-Protocol-Version`. A session that expired (HTTP 404)
 * is re-established once and the operation retried once — never more.
 *
 * Every `tools/call` sends the placeholder `Authorization: Bearer
 * vela-placeholder` header (replaced with a gateway-injected Actor JWT by the
 * egress gateway) and `X-Vela-Aggregate` resolved from the runtime's
 * conversation → aggregate mapping (never from model-supplied arguments).
 *
 * Calls are synchronous with a bounded timeout (default 5s, max 60s) and a
 * bounded result size (≤256 KiB); errors become tool error results — no
 * automatic retry and no long-running work that could block `prepare-sleep`.
 *
 * Security: only `https` server URLs are accepted; MCP responses are
 * fail-closed (invalid JSON-RPC / non-2xx / oversized all become errors);
 * secrets are never written to logs, prompts or the Actor environment.
 */

import type { Context } from "@earendil-works/chord/context";
import {
  defineExtension,
  defineTool,
  type Extension,
  type ToolExecutionApi,
  type ToolExecutionResult,
  type ToolRegistration,
} from "@earendil-works/pi-durable";
import { canonicalizeJsonSchema } from "./tool-schema.js";
import { currentToolContext } from "./tool-context.js";

export const MCP_SERVERS_ENV = "VELA_MCP_SERVERS";
export const MCP_TIMEOUT_ENV = "VELA_MCP_TIMEOUT_MS";
export const MCP_MAX_SERVERS = 8;
export const MCP_DEFAULT_TIMEOUT_MS = 5000;
export const MCP_MAX_TIMEOUT_MS = 60000;
export const MCP_MAX_RESULT_BYTES = 256 * 1024;
export const MCP_MAX_RESPONSE_BYTES = 256 * 1024;
export const MCP_AUTHORIZATION_PLACEHOLDER = "Bearer vela-placeholder";
export const MCP_AGGREGATE_HEADER = "X-Vela-Aggregate";
export const MCP_IDEMPOTENCY_META_KEY = "io.github.ai-hermes.vela/idempotencyKey";
/** Protocol version the client offers; the server may negotiate a different one. */
export const MCP_PROTOCOL_VERSION = "2025-06-18";
export const MCP_CLIENT_NAME = "vela-runtime-mcp";
export const MCP_CLIENT_VERSION = "1.0.0";
/** OpenAI/Anthropic tool names are capped at 64 characters. */
export const MCP_MAX_TOOL_NAME_LENGTH = 64;

export interface McpServerConfig {
  name: string;
  url: string;
}

const DNS1123_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;

function utf8Bytes(text: string): number {
  return Buffer.byteLength(text, "utf8");
}

/** Slice UTF-8 text to at most `maxBytes`, never splitting a surrogate pair. */
export function sliceUtf8(text: string, maxBytes: number): string {
  if (maxBytes <= 0) return "";
  if (utf8Bytes(text) <= maxBytes) return text;
  let low = 0;
  let high = text.length;
  while (low < high) {
    const mid = Math.floor((low + high + 1) / 2);
    if (utf8Bytes(text.slice(0, mid)) <= maxBytes) low = mid;
    else high = mid - 1;
  }
  if (low > 0 && low < text.length) {
    const code = text.charCodeAt(low - 1);
    if (code >= 0xd800 && code <= 0xdbff) low -= 1;
  }
  return text.slice(0, low);
}

/**
 * Parse and validate `VELA_MCP_SERVERS`. Absent/blank env returns `undefined`
 * (behaviour identical to a runtime without the bridge). A present but invalid
 * value throws so startup fails cleanly, before any network access.
 */
export function parseMcpServersConfig(
  env: NodeJS.ProcessEnv = process.env,
): McpServerConfig[] | undefined {
  const raw = env[MCP_SERVERS_ENV];
  if (raw === undefined || raw.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error(`${MCP_SERVERS_ENV} must be a JSON array of {name,url} objects`);
  }
  if (!Array.isArray(parsed) || parsed.length === 0) {
    throw new Error(`${MCP_SERVERS_ENV} must be a non-empty JSON array`);
  }
  if (parsed.length > MCP_MAX_SERVERS) {
    throw new Error(`${MCP_SERVERS_ENV} allows at most ${MCP_MAX_SERVERS} servers`);
  }
  const servers: McpServerConfig[] = [];
  const names = new Set<string>();
  for (const [index, entry] of parsed.entries()) {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] must be an object with name and url`);
    }
    const item = entry as Record<string, unknown>;
    const name = item.name;
    const url = item.url;
    if (typeof name !== "string" || typeof url !== "string") {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] requires string name and url`);
    }
    if (!DNS1123_LABEL.test(name)) {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] name ${JSON.stringify(name)} must be a DNS-1123 label`);
    }
    if (names.has(name)) {
      throw new Error(`${MCP_SERVERS_ENV} has duplicate server name ${JSON.stringify(name)}`);
    }
    names.add(name);
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(url);
    } catch {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] url ${JSON.stringify(url)} is not a valid URL`);
    }
    if (parsedUrl.protocol !== "https:") {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] url must use https`);
    }
    if (parsedUrl.username !== "" || parsedUrl.password !== "") {
      throw new Error(`${MCP_SERVERS_ENV}[${index}] url must not embed credentials`);
    }
    servers.push({ name, url });
  }
  return servers;
}

/** Read and bound the per-call timeout in milliseconds. */
export function parseMcpTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env[MCP_TIMEOUT_ENV];
  if (raw === undefined || raw.trim() === "") return MCP_DEFAULT_TIMEOUT_MS;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${MCP_TIMEOUT_ENV} must be a positive integer of milliseconds`);
  }
  return Math.min(value, MCP_MAX_TIMEOUT_MS);
}

/** An MCP tool as declared by `tools/list`. */
export interface McpToolDefinition {
  name: string;
  description?: string;
  inputSchema?: unknown;
}

/** The result of a bounded `tools/call` invocation. */
export interface McpCallResult {
  text: string;
  isError: boolean;
}

interface JsonRpcResponse {
  jsonrpc?: string;
  id?: unknown;
  result?: unknown;
  error?: { code?: number; message?: string; data?: unknown };
}

export type McpFetch = (url: string, init: RequestInit) => Promise<Response>;

/**
 * Streamable HTTP MCP client for one server. Construction performs no network;
 * `listTools`/`callTool` each send a JSON-RPC 2.0 request over HTTP with a
 * bounded timeout and response size.
 */
export class McpClient {
  private nextId = 1;
  private sessionId?: string;
  private protocolVersion?: string;
  private initialized = false;
  private initializing?: Promise<void>;

  constructor(
    private readonly config: { name: string; url: string },
    private readonly options: { timeoutMs: number; fetchImpl?: McpFetch } = {
      timeoutMs: MCP_DEFAULT_TIMEOUT_MS,
    },
  ) {}

  name(): string {
    return this.config.name;
  }

  private fetcher(): McpFetch {
    return this.options.fetchImpl ?? ((url: string, init: RequestInit) => fetch(url, init));
  }

  private captureSessionId(response: Response): void {
    const sessionId = response.headers.get("mcp-session-id");
    if (sessionId) this.sessionId = sessionId;
  }

  /**
   * One Streamable HTTP POST. Always writes the placeholder auth header (the
   * egress gateway replaces it with a real Actor JWT) plus any caller headers
   * such as `X-Vela-Aggregate`. `MCP-Protocol-Version` and `Mcp-Session-Id` are
   * added once the handshake has been performed. The body is read and bounded
   * here so a never-ending stream cannot pin the Actor.
   */
  private async post(
    method: string,
    params: Record<string, unknown>,
    extraHeaders: Record<string, string>,
    options: { notification: boolean },
  ): Promise<{ response: Response; id?: number; body: Uint8Array }> {
    const id = options.notification ? undefined : this.nextId++;
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      Authorization: MCP_AUTHORIZATION_PLACEHOLDER,
      ...extraHeaders,
    };
    if (this.protocolVersion !== undefined) {
      headers["MCP-Protocol-Version"] = this.protocolVersion;
    }
    if (this.sessionId !== undefined) headers["Mcp-Session-Id"] = this.sessionId;

    const payload = options.notification
      ? { jsonrpc: "2.0", method, params }
      : { jsonrpc: "2.0", id, method, params };

    let response: Response;
    try {
      response = await this.fetcher()(this.config.url, {
        method: "POST",
        headers,
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(this.options.timeoutMs),
        redirect: "error",
      });
    } catch (error) {
      throw new Error(`MCP ${this.config.name} request failed: ${messageOf(error)}`);
    }
    this.captureSessionId(response);
    const body = await readBoundedBody(response, MCP_MAX_RESPONSE_BYTES);
    return { response, id, body };
  }

  private parseBody(contentType: string, bytes: Uint8Array): JsonRpcResponse[] {
    const text = Buffer.from(bytes).toString("utf8");
    if (contentType.includes("text/event-stream")) {
      return parseSseResponses(text, this.config.name);
    }
    if (text.trim() === "") return [];
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      throw new Error(`MCP ${this.config.name} returned invalid JSON`);
    }
    return Array.isArray(parsed) ? (parsed as JsonRpcResponse[]) : [parsed as JsonRpcResponse];
  }

  /** MCP lifecycle handshake: `initialize`, then `notifications/initialized`. */
  private async initialize(): Promise<void> {
    // A fresh handshake starts a brand new session; never reuse a stale id.
    this.sessionId = undefined;
    this.protocolVersion = undefined;
    const { response, id, body } = await this.post(
      "initialize",
      {
        protocolVersion: MCP_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: MCP_CLIENT_NAME, version: MCP_CLIENT_VERSION },
      },
      {},
      { notification: false },
    );
    if (!response.ok) {
      throw new Error(`MCP ${this.config.name} initialize returned HTTP ${response.status}`);
    }
    const match = this.parseBody(response.headers.get("content-type") ?? "", body)
      .find((entry) => entry.id === id);
    if (match === undefined) {
      throw new Error(`MCP ${this.config.name} initialize response did not match request id ${String(id)}`);
    }
    if (match.error !== undefined) {
      throw new Error(`MCP ${this.config.name} initialize error: ${match.error.message ?? JSON.stringify(match.error)}`);
    }
    const result = match.result as { protocolVersion?: unknown } | undefined;
    this.protocolVersion = typeof result?.protocolVersion === "string" && result.protocolVersion !== ""
      ? result.protocolVersion
      : MCP_PROTOCOL_VERSION;
    await this.notify("notifications/initialized", {});
    this.initialized = true;
  }

  private async notify(method: string, params: Record<string, unknown>): Promise<void> {
    const { response } = await this.post(method, params, {}, { notification: true });
    if (!response.ok) {
      throw new Error(`MCP ${this.config.name} ${method} returned HTTP ${response.status}`);
    }
  }

  private async ensureInitialized(): Promise<void> {
    if (this.initialized) return;
    if (!this.initializing) {
      this.initializing = this.initialize().finally(() => { this.initializing = undefined; });
    }
    await this.initializing;
  }

  /**
   * One JSON-RPC request after the handshake. An HTTP 404 means the session
   * expired or the server never accepted it: re-initialize once and retry the
   * operation, and never more than once (a second 404 is a real failure).
   */
  private async request(
    method: string,
    params: Record<string, unknown>,
    extraHeaders: Record<string, string> = {},
  ): Promise<JsonRpcResponse> {
    await this.ensureInitialized();
    let posted = await this.post(method, params, extraHeaders, { notification: false });
    if (posted.response.status === 404) {
      this.initialized = false;
      await this.ensureInitialized();
      posted = await this.post(method, params, extraHeaders, { notification: false });
    }
    if (!posted.response.ok) {
      // Fail closed: never attempt to interpret an error body as a result.
      throw new Error(`MCP ${this.config.name} returned HTTP ${posted.response.status}`);
    }
    const match = this.parseBody(posted.response.headers.get("content-type") ?? "", posted.body)
      .find((entry) => entry.id === posted.id);
    if (match === undefined) {
      throw new Error(`MCP ${this.config.name} response did not match request id ${String(posted.id)}`);
    }
    return match;
  }

  /** `tools/list` (cached by the caller); no aggregate header at startup. */
  async listTools(): Promise<McpToolDefinition[]> {
    const response = await this.request("tools/list", {});
    if (response.error !== undefined) {
      throw new Error(`MCP ${this.config.name} tools/list error: ${response.error.message ?? JSON.stringify(response.error)}`);
    }
    const result = response.result as { tools?: unknown } | undefined;
    if (typeof result !== "object" || result === null || !Array.isArray(result.tools)) {
      throw new Error(`MCP ${this.config.name} tools/list returned an invalid result`);
    }
    const tools: McpToolDefinition[] = [];
    for (const [index, entry] of result.tools.entries()) {
      if (typeof entry !== "object" || entry === null || Array.isArray(entry)) {
        throw new Error(`MCP ${this.config.name} tools/list tool ${index} is invalid`);
      }
      const tool = entry as Record<string, unknown>;
      if (typeof tool.name !== "string" || tool.name === "") {
        throw new Error(`MCP ${this.config.name} tools/list tool ${index} has an invalid name`);
      }
      tools.push({
        name: tool.name,
        description: typeof tool.description === "string" ? tool.description : undefined,
        inputSchema: tool.inputSchema,
      });
    }
    return tools;
  }

  /** `tools/call` for one tool; `aggregateId` becomes the `X-Vela-Aggregate` header. */
  async callTool(toolName: string, args: unknown, aggregateId: string, idempotencyKey?: string): Promise<McpCallResult> {
    const params: Record<string, unknown> = { name: toolName, arguments: args ?? {} };
    const headers: Record<string, string> = { [MCP_AGGREGATE_HEADER]: aggregateId };
    if (idempotencyKey !== undefined) {
      params._meta = { [MCP_IDEMPOTENCY_META_KEY]: idempotencyKey };
      headers["Idempotency-Key"] = idempotencyKey;
    }
    const response = await this.request(
      "tools/call",
      params,
      headers,
    );
    if (response.error !== undefined) {
      return {
        isError: true,
        text: truncateMessage(response.error.message ?? `MCP error ${response.error.code ?? ""}`.trim()),
      };
    }
    return resultToCallResult(response.result);
  }
}

/**
 * Bound and read an HTTP body in full, failing closed when it exceeds
 * `maxBytes`. A declared `Content-Length` is rejected before any bytes stream;
 * otherwise the body is consumed chunk-by-chunk and the stream is cancelled the
 * moment the budget is exceeded, so an oversize body cannot be buffered first.
 */
async function readBoundedBody(response: Response, maxBytes: number): Promise<Uint8Array> {
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null) {
    const parsed = Number(contentLength);
    if (Number.isFinite(parsed) && parsed > maxBytes) {
      throw new Error(`MCP response exceeded ${maxBytes} bytes`);
    }
  }
  const reader = response.body?.getReader();
  if (!reader) {
    // No stream available (HEAD/204 or a mock): bound the buffered fallback too.
    const buffer = await response.arrayBuffer();
    if (buffer.byteLength > maxBytes) {
      throw new Error(`MCP response exceeded ${maxBytes} bytes`);
    }
    return new Uint8Array(buffer);
  }
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => {});
      throw new Error(`MCP response exceeded ${maxBytes} bytes`);
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

function parseSseResponses(text: string, serverName: string): JsonRpcResponse[] {
  const responses: JsonRpcResponse[] = [];
  for (const line of text.split(/\r?\n/)) {
    if (!line.startsWith("data:")) continue;
    const payload = line.slice("data:".length).trim();
    if (payload === "") continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(payload);
    } catch {
      continue; // ignore non-JSON SSE events (e.g. notifications)
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      throw new Error(`MCP ${serverName} returned an invalid SSE event`);
    }
    responses.push(parsed as JsonRpcResponse);
  }
  return responses;
}

function resultToCallResult(result: unknown): McpCallResult {
  if (typeof result !== "object" || result === null) {
    return { isError: false, text: "" };
  }
  const value = result as Record<string, unknown>;
  const isError = value.isError === true;
  const content = Array.isArray(value.content) ? value.content : [];
  const parts: string[] = [];
  for (const item of content) {
    if (typeof item !== "object" || item === null) continue;
    const entry = item as Record<string, unknown>;
    if (entry.type === "text" && typeof entry.text === "string") {
      parts.push(entry.text);
    } else if (typeof entry.type === "string" && entry.type !== "") {
      parts.push(`[${entry.type} content omitted]`);
    }
  }
  return { isError, text: sliceUtf8(parts.join("\n"), MCP_MAX_RESULT_BYTES) };
}

function truncateMessage(message: string): string {
  const single = message.replace(/\s+/g, " ").trim();
  return sliceUtf8(single === "" ? "MCP tool error" : single, 4096);
}

function messageOf(error: unknown): string {
  if (error instanceof Error) {
    const cause = error.name === "TimeoutError" || error.name === "AbortError" ? "timed out" : error.message;
    return truncateMessage(cause === "" ? error.name : cause);
  }
  if (typeof error === "string") return truncateMessage(error);
  try {
    return truncateMessage(JSON.stringify(error));
  } catch {
    return truncateMessage(String(error));
  }
}

/**
 * Normalize an MCP tool name into a safe tool-name segment. Lowercases and maps
 * any character outside `[a-z0-9_-]` to `_`, then trims leading/trailing
 * separators. Returns an empty string when the result is unusable.
 */
export function normalizeMcpToolSegment(raw: string): string {
  const lower = raw.toLowerCase();
  let out = "";
  for (const ch of lower) {
    if (/[a-z0-9_-]/.test(ch)) out += ch;
    else out += "_";
  }
  out = out.replace(/_+/g, "_").replace(/^[^a-z0-9]+/, "").replace(/[^a-z0-9]+$/, "");
  return out;
}

export function mcpToolName(server: string, tool: string): string {
  return `mcp_${server}_${tool}`;
}

/** A server whose tools have been listed and normalized. */
export interface LoadedMcpServer {
  client: McpClient;
  config: McpServerConfig;
  tools: Array<{ name: string; rawName: string; description: string; inputSchema: unknown }>;
}

/**
 * Load and normalize the tool surface of every configured server. This performs
 * one `tools/list` call per server (network) and must be called once on
 * `ready()`. Throws (fail-start) on any server failure.
 */
export async function loadMcpTools(
  servers: readonly McpServerConfig[],
  options: { timeoutMs: number; fetchImpl?: McpFetch },
): Promise<LoadedMcpServer[]> {
  const loaded: LoadedMcpServer[] = [];
  const seenToolNames = new Set<string>();
  for (const config of servers) {
    const client = new McpClient(config, options);
    const definitions = await client.listTools();
    const tools: LoadedMcpServer["tools"] = [];
    for (const definition of definitions) {
      const segment = normalizeMcpToolSegment(definition.name);
      if (segment === "") {
        continue; // skip unusable names rather than inventing a tool identity
      }
      if (segment === "__proto__" || segment === "constructor" || segment === "prototype") {
        continue;
      }
      const name = mcpToolName(config.name, segment);
      if (name.length > MCP_MAX_TOOL_NAME_LENGTH) {
        // Fail-start: an over-long name would make the whole model request fail
        // at provider validation. Skipping would silently hide a tool the model
        // was configured to use, so refuse to start with a clear error instead.
        throw new Error(
          `MCP tool name ${name} exceeds ${MCP_MAX_TOOL_NAME_LENGTH} characters (` +
          `server ${config.name}, tool ${definition.name})`,
        );
      }
      if (seenToolNames.has(name)) {
        // Collision within or across servers: fail closed at startup.
        throw new Error(`MCP tool name collision for ${name}`);
      }
      seenToolNames.add(name);
      tools.push({
        name,
        rawName: definition.name,
        description: truncateMessage(definition.description ?? definition.name).slice(0, 1024),
        inputSchema: definition.inputSchema,
      });
    }
    loaded.push({ client, config, tools });
  }
  return loaded;
}

export type McpAggregateResolver = (conversationId: number) => Promise<string>;

/**
 * Build the `vela.mcp` extension exposing every loaded MCP tool as an ordinary
 * pi-durable tool. `resolveAggregate` translates the calling conversation id
 * into the submission aggregate for the `X-Vela-Aggregate` header.
 */
export function createMcpExtension(
  loaded: readonly LoadedMcpServer[],
  resolveAggregate: McpAggregateResolver,
): { extension: Extension; toolNames: string[] } {
  const toolNames: string[] = [];
  const registrations: ToolRegistration[] = [];
  for (const server of loaded) {
    for (const tool of server.tools) {
      toolNames.push(tool.name);
      registrations.push(createMcpToolRegistration(server, tool, resolveAggregate));
    }
  }
  return {
    extension: defineExtension({ name: "vela.mcp", tools: registrations }),
    toolNames,
  };
}

function createMcpToolRegistration(
  server: LoadedMcpServer,
  tool: LoadedMcpServer["tools"][number],
  resolveAggregate: McpAggregateResolver,
): ToolRegistration {
  const parameters = canonicalizeJsonSchema(
    (tool.inputSchema ?? {}) as object,
  );
  const registration = defineTool({
    name: tool.name,
    description: tool.description || `MCP tool ${tool.name}`,
    parameters: parameters as never,
    // External side effects must not be replayed after an interrupted call.
    replay: "unsafe",
    execute: async (args: unknown, api: ToolExecutionApi): Promise<ToolExecutionResult> => {
      let aggregateId: string;
      try {
        aggregateId = await resolveAggregate(Number(api.conversationId));
      } catch (error) {
        // Never silently re-read/write the shared `default` aggregate: an
        // unresolved submission aggregate is a tool error, fail-closed.
        return errorResult("mcp_error", `cannot resolve submission aggregate: ${messageOf(error)}`);
      }
      try {
        const result = await server.client.callTool(
          tool.rawName, args, aggregateId, currentToolContext()?.idempotencyKey,
        );
        if (result.isError) {
          return errorResult("mcp_error", result.text);
        }
        return { output: [{ type: "text", text: result.text }] };
      } catch (error) {
        return errorResult("mcp_error", messageOf(error));
      }
    },
  });
  return registration as unknown as ToolRegistration;
}

function errorResult(code: string, message: string): ToolExecutionResult {
  return {
    isError: true,
    output: [{ type: "text", text: `${code}: ${message}` }],
    diagnostics: [{ severity: "error", code, message }],
  };
}
