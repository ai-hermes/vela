/**
 * Self-contained HTTP envelope for the OpenAI Agents adapter spike.
 *
 * This intentionally does **not** modify or import the shared `runtime/src/server.ts` (a separate
 * agent owns that file): the spike ships its own minimal server so it can be run and tested in
 * isolation. It exposes the Runtime Protocol v1 surface — `/capabilities`, `/readyz`, `/health`,
 * `/submissions`, `/submissions/:id`, `/submissions/:id/stream` (SSE), `/submissions/:id/tools`,
 * `/prepare-sleep`, `/wake` — with the same bearer auth and error mapping.
 *
 * The framework agent wires `createOpenAIHarnessAdapter` into the real server; this one is for the
 * spike.
 */

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { pathToFileURL } from "node:url";
import { createOpenAISpikeHarnessAdapter, AdapterHttpError } from "./adapter.js";
import {
  DEFAULT_TOOL_PAGE_LIMIT,
  MAX_TOOL_PAGE_LIMIT,
  MIN_TOOL_PAGE_LIMIT,
  decodeToolCursor,
} from "../../tool-audit.js";
import { validateConfigRef } from "../../protocol.js";
import { warnMissingToolRuntimeIdentity } from "../../tool-context.js";
import { isValidAggregateId } from "./store.js";
import type { OpenAIHarnessAdapter } from "./types.js";

export interface OpenAIHarnessServerOptions {
  adapter: OpenAIHarnessAdapter;
  /** Defaults to `VELA_API_TOKEN`; must be at least 16 characters. */
  token?: string;
}

export interface OpenAIHarnessServer {
  server: Server;
  adapter: OpenAIHarnessAdapter;
  listen(port?: number, host?: string): Promise<{ host: string; port: number }>;
  close(): Promise<void>;
}

const MAX_BODY_BYTES = 64 * 1024;

function authorized(req: IncomingMessage, token: string): boolean {
  const actual = Buffer.from(req.headers.authorization ?? "");
  const expected = Buffer.from(`Bearer ${token}`);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

async function readBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req) {
    length += (chunk as Buffer).length;
    if (length > MAX_BODY_BYTES) throw new AdapterHttpError(413, "Body exceeds 64 KiB");
    chunks.push(chunk as Buffer);
  }
  if (length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    throw new AdapterHttpError(400, "Invalid JSON");
  }
}

function errorStatus(error: unknown): { status: number; message: string } {
  if (error instanceof AdapterHttpError) return { status: error.status, message: error.message };
  return { status: 500, message: error instanceof Error ? error.message : "Internal error" };
}

export function createOpenAIHarnessServer(options: OpenAIHarnessServerOptions): OpenAIHarnessServer {
  const token = options.token ?? process.env.VELA_API_TOKEN;
  if (!token || token.length < 16) throw new Error("VELA_API_TOKEN must contain at least 16 characters");
  const adapter = options.adapter;

  let opening: Promise<unknown> | undefined;
  const ensureOpen = async (): Promise<void> => {
    if (adapter.ready()) return;
    opening ??= adapter.open().finally(() => {
      opening = undefined;
    });
    await opening;
  };

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    let streaming = false;
    const respond = (status: number, body: unknown) => {
      if (res.writableEnded) return;
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify(body));
    };
    try {
      const url = new URL(req.url ?? "/", "http://localhost");
      const path = url.pathname;

      // `/readyz` is intentionally unauthenticated, matching the shared runtime in actor mode.
      if (req.method === "GET" && path === "/readyz") {
        try {
          await ensureOpen();
          respond(200, adapter.health());
        } catch {
          respond(503, adapter.health());
        }
        return;
      }

      if (!authorized(req, token)) throw new AdapterHttpError(401, "Unauthorized");

      if (req.method === "GET" && path === "/capabilities") {
        respond(200, adapter.capabilities());
      } else if (req.method === "GET" && path === "/health") {
        const health = adapter.health();
        respond(health.state === "ready" ? 200 : 503, health);
      } else if (req.method === "POST" && path === "/submissions") {
        await ensureOpen();
        const input = (await readBody(req)) as Record<string, unknown>;
        if (
          !input ||
          typeof input.requestId !== "string" ||
          input.requestId.trim() === "" ||
          input.requestId.length > 200 ||
          typeof input.prompt !== "string" ||
          input.prompt.trim() === ""
        ) {
          throw new AdapterHttpError(400, "requestId (1-200 chars) and prompt are required");
        }
        const aggregateId = input.aggregateId === undefined ? "default" : input.aggregateId;
        if (!isValidAggregateId(aggregateId)) throw new AdapterHttpError(400, "invalid aggregateId");
        const parsedConfig = validateConfigRef(input.config);
        if (parsedConfig.error !== undefined) throw new AdapterHttpError(400, parsedConfig.error);
        const { tenantId, agentId, runBudget } = input;
        respond(
          202,
          await adapter.submit(
            input.requestId, input.prompt, aggregateId, parsedConfig.config, { tenantId, agentId }, runBudget,
          ),
        );
      } else if (req.method === "GET" && /^\/submissions\/\d+$/.test(path)) {
        const id = Number(path.split("/").at(-1));
        respond(200, await adapter.status(id));
      } else if (req.method === "GET"
        && /^\/submissions\/[1-9]\d*\/artifacts\/[A-Za-z0-9_-]{1,64}\/content$/.test(path)) {
        await ensureOpen();
        const match = /^\/submissions\/([1-9]\d*)\/artifacts\/([A-Za-z0-9_-]{1,64})\/content$/.exec(path);
        const id = Number(match![1]);
        const artifactId = match![2]!;
        const content = await adapter.artifactContent(id, artifactId);
        if (content === undefined) throw new AdapterHttpError(404, "Unknown artifact");
        res.writeHead(200, {
          "content-type": content.mediaType,
          "content-length": String(content.size),
          "x-content-type-options": "nosniff",
          "digest": content.digest,
          "repr-digest": content.digest,
          "cache-control": "no-store",
        });
        streaming = true;
        content.stream.once("error", () => res.destroy());
        res.once("close", () => content.stream.destroy());
        content.stream.pipe(res);
      } else if (req.method === "GET" && /^\/submissions\/\d+\/stream$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        const feed = await adapter.progress(id);
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        });
        streaming = true;
        let cleaned = false;
        const cleanup = () => {
          if (cleaned) return;
          cleaned = true;
          void feed.stop();
        };
        res.on("close", cleanup);
        feed.start({
          onSnapshot(snapshot) {
            if (!res.writableEnded) res.write(`event: progress\ndata: ${JSON.stringify(snapshot)}\n\n`);
          },
          onEnd() {
            if (cleaned) return;
            cleaned = true;
            if (!res.writableEnded) res.end();
          },
        });
      } else if (req.method === "GET" && /^\/submissions\/\d+\/tools$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        const query = url.searchParams;
        const rawLimit = query.get("limit");
        const limit = rawLimit === null ? DEFAULT_TOOL_PAGE_LIMIT : Number(rawLimit);
        if (!Number.isInteger(limit) || limit < MIN_TOOL_PAGE_LIMIT || limit > MAX_TOOL_PAGE_LIMIT) {
          throw new AdapterHttpError(
            400,
            `limit must be an integer between ${MIN_TOOL_PAGE_LIMIT} and ${MAX_TOOL_PAGE_LIMIT}`,
          );
        }
        const cursor = query.get("cursor") ?? undefined;
        if (cursor !== undefined && decodeToolCursor(cursor) === undefined) {
          throw new AdapterHttpError(400, "invalid cursor");
        }
        respond(200, await adapter.toolCalls(id, limit, cursor));
      } else if (req.method === "POST" && path === "/prepare-sleep") {
        respond(200, await adapter.prepareSleep());
      } else if (req.method === "POST" && path === "/wake") {
        respond(200, await adapter.wake());
      } else {
        throw new AdapterHttpError(404, "Not found");
      }
    } catch (error) {
      const { status, message } = errorStatus(error);
      if (streaming || res.headersSent) {
        if (!res.writableEnded) res.end();
        return;
      }
      respond(status, { error: message });
    }
  });

  return {
    server,
    adapter,
    listen(port = 0, host = "127.0.0.1") {
      return new Promise((resolve, reject) => {
        server.once("error", reject);
        server.listen(port, host, () => {
          server.removeListener("error", reject);
          const address = server.address();
          if (address === null || typeof address === "string") {
            resolve({ host, port });
            return;
          }
          resolve({ host: address.address, port: address.port });
        });
      });
    },
    async close() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await adapter.close();
    },
  };
}

async function main(): Promise<void> {
  const adapter = createOpenAISpikeHarnessAdapter();
  const app = createOpenAIHarnessServer({ adapter });
  warnMissingToolRuntimeIdentity();
  const port = Number(process.env.VELA_PORT ?? 8787);
  const host = process.env.VELA_HOST ?? "127.0.0.1";
  const bound = await app.listen(port, host);
  console.log(JSON.stringify({ event: "listening", harness: adapter.health().harness, ...bound }));
  const stop = () => {
    void app.close().finally(() => process.exit(0));
  };
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}
