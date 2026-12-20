/**
 * Generic HTTP envelope over a `HarnessAdapter`.
 *
 * This module owns authentication (`VELA_API_TOKEN`), routing, request validation, JSON/SSE
 * encoding, Substrate Actor activation, and error mapping. It never imports a harness-specific
 * type: all harness work goes through the adapter selected by `VELA_HARNESS_ADAPTER` (see
 * `harness/adapter.ts`). Existing protocol behaviour (status codes, error bodies, response
 * shapes) is unchanged for the default `pi-durable` adapter.
 */

import { createServer, type IncomingMessage } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
  AdapterBusyError,
  AdapterNotFoundError,
  AdapterUnsupportedError,
  HttpError,
  createAdapterFromEnv,
  type AdapterHealth,
  type HarnessAdapter,
} from "./harness/adapter.js";
import { DEFAULT_AGGREGATE_ID, isValidAggregateId } from "./protocol.js";
import { decodeToolCursor, DEFAULT_TOOL_PAGE_LIMIT, MAX_TOOL_PAGE_LIMIT, MIN_TOOL_PAGE_LIMIT } from "./tool-audit.js";
import { workspaceRoot } from "./config.js";

const token = process.env.VELA_API_TOKEN;
if (!token || token.length < 16) throw new Error("VELA_API_TOKEN must contain at least 16 characters");
const metadataDir = process.env.VELA_ACTOR_METADATA_DIR;
const actorMode = metadataDir !== undefined;
const staticHarnessId = process.env.VELA_HARNESS_ID;
const harnessPrefix = process.env.VELA_HARNESS_PREFIX;
if (!actorMode && !staticHarnessId) {
  throw new Error("VELA_HARNESS_ID is required outside Substrate actor mode");
}
if (actorMode && (!harnessPrefix || !harnessPrefix.trim())) {
  throw new Error("VELA_HARNESS_PREFIX is required in Substrate actor mode");
}
const port = Number(process.env.VELA_PORT ?? 8787);
if (!Number.isSafeInteger(port) || port < 0 || port > 65535) throw new Error("Invalid VELA_PORT");

type ActorIdentity = { atespace: string; name: string; uid: string };
function actorIdentity(): ActorIdentity {
  if (!metadataDir) throw new Error("Actor metadata is not configured");
  const read = (name: string) => readFileSync(join(metadataDir, name), "utf8").trim();
  const identity = { atespace: read("atespace"), name: read("actor-name"), uid: read("actor-uid") };
  for (const [key, value] of Object.entries(identity)) {
    if (!value || value.length > 256 || value.includes("/")) {
      throw new Error(`Invalid actor metadata field: ${key}`);
    }
  }
  return identity;
}

function harnessIdForActor(identity: ActorIdentity): string {
  return `${harnessPrefix}:${identity.atespace}/${identity.name}`;
}

function newAdapter(harnessId: string): Promise<HarnessAdapter> {
  return createAdapterFromEnv({ harnessId, env: process.env, workspaceRoot: workspaceRoot() });
}

/**
 * Build the adapter once at startup. In Substrate actor mode the harness id derives from the
 * Actor metadata (mounted before the process starts); the adapter is constructed but not opened,
 * so `/capabilities` and `/readyz` stay side-effect free. A `ate-golden` Actor is served by
 * `/readyz` without ever opening a harness.
 */
const runtime: HarnessAdapter = await (async () => {
  if (staticHarnessId) return newAdapter(staticHarnessId);
  return newAdapter(harnessIdForActor(actorIdentity()));
})();

const activeStreams = new Set<() => void>();
let activation: Promise<AdapterHealth> | undefined;
let lastHealth: AdapterHealth | undefined;
/**
 * Whether a harness has been opened at least once. Static mode opens at startup; a Substrate
 * actor stays `dormant` until the first `/readyz`, exactly as before the adapter seam existed.
 */
let activated = !actorMode;
let activationRetryAt = 0;

async function activateActor() {
  const identity = actorIdentity();
  if (identity.atespace === "ate-golden") {
    return { state: "golden", identity };
  }
  const harnessId = harnessIdForActor(identity);
  if (runtime.health().harnessId !== harnessId) {
    throw new Error("Actor identity changed while a runtime was active");
  }
  if (runtime.health().state === "ready") { activated = true; return { ...runtime.health(), identity }; }
  if (Date.now() < activationRetryAt) throw new HttpError(503, "Activation retry backoff");
  if (!activation) {
    activation = runtime.open()
      .then((health) => {
        activated = true;
        lastHealth = health;
        activationRetryAt = 0;
        return health;
      })
      .catch((error) => {
        activationRetryAt = Date.now() + 250;
        throw error;
      })
      .finally(() => {
        activation = undefined;
      });
  }
  return { ...(await activation), identity };
}

function health(): AdapterHealth {
  // A Substrate actor that has not been woken yet answers `dormant` (and omits the harness id),
  // exactly as before the adapter seam existed.
  if (actorMode && !activated) {
    return { state: "dormant", harnessId: staticHarnessId as string, epoch: undefined };
  }
  return runtime.health() ?? lastHealth ?? {
    state: actorMode ? "dormant" : "closed",
    harnessId: staticHarnessId as string,
    epoch: undefined,
  };
}

function readyAdapter(): HarnessAdapter {
  if (!runtime) throw new HttpError(503, "Runtime is not ready");
  return runtime;
}

function authorized(req: IncomingMessage) {
  const actual = Buffer.from(req.headers.authorization ?? "");
  const expected = Buffer.from(`Bearer ${token}`);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

async function body(req: IncomingMessage) {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req) {
    length += chunk.length;
    if (length > 65536) throw new HttpError(413, "Body exceeds 64 KiB");
    chunks.push(chunk);
  }
  try { return JSON.parse(Buffer.concat(chunks).toString("utf8")); }
  catch { throw new HttpError(400, "Invalid JSON"); }
}

const SSE_HEADERS = {
  "content-type": "text/event-stream",
  "cache-control": "no-cache",
  "connection": "keep-alive",
} as const;

const server = createServer(async (req, res) => {
  try {
    const path = new URL(req.url ?? "/", "http://localhost").pathname;
    let result: unknown;
    let status = 200;
    if (actorMode && req.method === "GET" && path === "/readyz") {
      result = await activateActor();
    } else {
      if (!authorized(req)) throw new HttpError(401, "Unauthorized");
      if (req.method === "GET" && path === "/health") {
        const current = health();
        result = current;
        status = current.state === "ready" ? 200 : 503;
      } else if (req.method === "GET" && path === "/capabilities") {
        // Static: served without opening a harness, so a control plane can negotiate before waking one.
        result = readyAdapter().capabilities();
      } else if (req.method === "GET" && path === "/readyz") {
        const adapter = readyAdapter();
        await adapter.ready();
        const current = adapter.health();
        result = current;
        status = current.state === "ready" ? 200 : 503;
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*\/tools$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const query = new URL(req.url ?? "/", "http://localhost").searchParams;
        const rawLimit = query.get("limit");
        const limit = rawLimit === null ? DEFAULT_TOOL_PAGE_LIMIT : Number(rawLimit);
        if (!Number.isInteger(limit) || limit < MIN_TOOL_PAGE_LIMIT || limit > MAX_TOOL_PAGE_LIMIT) {
          throw new HttpError(400, `limit must be an integer between ${MIN_TOOL_PAGE_LIMIT} and ${MAX_TOOL_PAGE_LIMIT}`);
        }
        const cursor = query.get("cursor") ?? undefined;
        if (cursor !== undefined && decodeToolCursor(cursor) === undefined) {
          throw new HttpError(400, "invalid cursor");
        }
        result = await readyAdapter().toolCalls(id, cursor === undefined ? { limit } : { limit, cursor });
      } else if (req.method === "POST" && path === "/submissions") {
        const input = await body(req);
        if (!input || typeof input.requestId !== "string" || !input.requestId.trim() ||
            input.requestId.length > 200 || typeof input.prompt !== "string" || !input.prompt.trim()) {
          throw new HttpError(400, "requestId (1–200 chars) and prompt are required");
        }
        const aggregateId = input.aggregateId === undefined ? DEFAULT_AGGREGATE_ID : input.aggregateId;
        if (!isValidAggregateId(aggregateId)) throw new HttpError(400, "invalid aggregateId");
        const submission = await readyAdapter().submit({
          requestId: input.requestId,
          prompt: input.prompt,
          aggregateId,
        });
        result = { submissionId: submission.submissionId, requestId: input.requestId };
        status = 202;
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*$/.test(path)) {
        const id = Number(path.split("/").at(-1));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const record = await readyAdapter().status(id);
        if (!record) throw new HttpError(404, "Unknown submission");
        result = record;
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*\/stream$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        // The adapter resolves the submission before emitting its first frame; an unknown id
        // throws before any byte is written, so the JSON envelope below still applies.
        const controller = new AbortController();
        const cleanup = () => controller.abort();
        activeStreams.add(cleanup);
        res.on("close", cleanup);
        let started = false;
        const emit = (snapshot: unknown) => {
          if (res.writableEnded) return;
          if (!started) {
            started = true;
            res.writeHead(200, SSE_HEADERS);
          }
          res.write(`event: progress\ndata: ${JSON.stringify(snapshot)}\n\n`);
        };
        try {
          await readyAdapter().progress(id, controller.signal, emit);
        } catch (error) {
          activeStreams.delete(cleanup);
          if (!started) throw error;
          if (!res.writableEnded) res.end();
          return;
        }
        activeStreams.delete(cleanup);
        if (!res.writableEnded) {
          if (!started) res.writeHead(200, SSE_HEADERS);
          res.end();
        }
        return;
      } else if (req.method === "POST" && path === "/prepare-sleep") {
        const adapter = readyAdapter();
        await adapter.prepareSleep();
        const slept = adapter.health();
        lastHealth = slept;
        result = slept;
      } else if (req.method === "POST" && path === "/wake") {
        if (actorMode) {
          result = await activateActor();
        } else {
          await readyAdapter().wake();
          result = readyAdapter().health();
        }
      } else {
        throw new HttpError(404, "Not found");
      }
    }
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(result));
  } catch (error) {
    let status = 503;
    let message = "Runtime unavailable; retry safely with the same requestId";
    if (error instanceof HttpError) {
      status = error.status;
      message = error.message;
    } else if (error instanceof AdapterBusyError) {
      status = 409;
      message = error.message;
    } else if (error instanceof AdapterNotFoundError) {
      status = 404;
      message = error.message;
    } else if (error instanceof AdapterUnsupportedError) {
      status = 501;
      message = error.message;
    } else {
      const cause = error as Error & { code?: string };
      console.error(JSON.stringify({
        event: "request-failed",
        name: cause.name,
        code: cause.code,
        message: cause.message,
      }));
    }
    if (res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: message }));
  }
});
server.requestTimeout = 15000;
server.headersTimeout = 10000;
if (!actorMode) {
  lastHealth = await readyAdapter().open();
  activated = true;
}
server.listen(port, process.env.VELA_HOST ?? "127.0.0.1", () => {
  console.log(JSON.stringify({ event: "listening", address: server.address(), ...health() }));
});
let stopping = false;
async function stop() {
  if (stopping) return;
  stopping = true;
  for (const cleanup of [...activeStreams]) cleanup();
  server.close();
  const timeout = setTimeout(() => process.exit(1), 15000);
  timeout.unref();
  try { await runtime.close(); }
  catch { process.exitCode = 1; }
}
process.on("SIGTERM", () => { void stop(); });
process.on("SIGINT", () => { void stop(); });
server.on("error", () => {
  process.exitCode = 1;
  void stop();
});
