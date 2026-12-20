import { createServer, type IncomingMessage } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { AgentRuntime, DEFAULT_AGGREGATE_ID, HttpError, isValidAggregateId } from "./runtime.js";
import { buildCapabilities } from "./protocol.js";
import { decodeToolCursor, DEFAULT_TOOL_PAGE_LIMIT, MAX_TOOL_PAGE_LIMIT, MIN_TOOL_PAGE_LIMIT } from "./tool-audit.js";
import { databaseConfig, schemaName } from "./config.js";
import type { Hold } from "./deterministic.js";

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
const hold = process.env.VELA_TEST_HOLD;
if (hold && !["model", "tool"].includes(hold)) throw new Error("Invalid VELA_TEST_HOLD");
const leaseMs = Number(process.env.VELA_LEASE_MS ?? 30000);
const port = Number(process.env.VELA_PORT ?? 8787);
if (!Number.isSafeInteger(leaseMs) || leaseMs < 100 || leaseMs > 3600000) {
  throw new Error("VELA_LEASE_MS must be an integer between 100 and 3600000");
}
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

function newRuntime(harnessId: string) {
  return new AgentRuntime({
    connection: databaseConfig(), schema: schemaName(), harnessId,
    hold: hold as Hold,
    leaseDurationMs: leaseMs,
    event: (event) => console.log(JSON.stringify({ event })),
  });
}

let runtime = staticHarnessId ? newRuntime(staticHarnessId) : undefined;
const activeStreams = new Set<() => void>();
let activation: Promise<ReturnType<AgentRuntime["health"]>> | undefined;
let lastHealth: ReturnType<AgentRuntime["health"]> | undefined;
let activationRetryAt = 0;

async function activateActor() {
  const identity = actorIdentity();
  if (identity.atespace === "ate-golden") {
    return { state: "golden", identity };
  }
  const harnessId = `${harnessPrefix}:${identity.atespace}/${identity.name}`;
  if (runtime && runtime.health().harnessId !== harnessId) {
    throw new Error("Actor identity changed while a runtime was active");
  }
  runtime ??= newRuntime(harnessId);
  if (runtime.health().state === "ready") return { ...runtime.health(), identity };
  if (Date.now() < activationRetryAt) throw new HttpError(503, "Activation retry backoff");
  if (!activation) {
    const opening = runtime;
    activation = opening.open()
      .then((health) => {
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

function health() {
  return runtime?.health() ?? lastHealth ?? {
    state: actorMode ? "dormant" : "closed",
    harnessId: staticHarnessId,
    epoch: undefined,
  };
}

function readyRuntime() {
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

const server = createServer(async (req, res) => {
  let streaming = false;
  try {
    const path = new URL(req.url ?? "/", "http://localhost").pathname;
    let result: unknown;
    let status = 200;
    if (actorMode && req.method === "GET" && path === "/readyz") {
      result = await activateActor();
    } else {
      if (!authorized(req)) throw new HttpError(401, "Unauthorized");
      if (req.method === "GET" && path === "/health") {
        result = health();
        status = health().state === "ready" ? 200 : 503;
      } else if (req.method === "GET" && path === "/capabilities") {
        // Static: served without opening an actor, so a control plane can negotiate before waking one.
        result = buildCapabilities();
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
        result = await readyRuntime().listToolCalls(id, limit, cursor);
      } else if (req.method === "POST" && path === "/submissions") {
        const input = await body(req);
        if (!input || typeof input.requestId !== "string" || !input.requestId.trim() ||
            input.requestId.length > 200 || typeof input.prompt !== "string" || !input.prompt.trim()) {
          throw new HttpError(400, "requestId (1–200 chars) and prompt are required");
        }
        const aggregateId = input.aggregateId === undefined ? DEFAULT_AGGREGATE_ID : input.aggregateId;
        if (!isValidAggregateId(aggregateId)) throw new HttpError(400, "invalid aggregateId");
        result = await readyRuntime().submit(input.requestId, input.prompt, aggregateId);
        status = 202;
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*$/.test(path)) {
        const id = Number(path.split("/").at(-1));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        result = await readyRuntime().query(id);
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*\/stream$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const feed = await readyRuntime().openProgress(id);
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          "connection": "keep-alive",
        });
        streaming = true;
        let cleaned = false;
        const cleanup = () => {
          if (cleaned) return;
          cleaned = true;
          activeStreams.delete(cleanup);
          void feed.stop();
        };
        activeStreams.add(cleanup);
        res.on("close", cleanup);
        feed.start({
          onSnapshot(snapshot) {
            if (!res.writableEnded) {
              res.write(`event: progress\ndata: ${JSON.stringify(snapshot)}\n\n`);
            }
          },
          onEnd() {
            if (cleaned) return;
            cleaned = true;
            activeStreams.delete(cleanup);
            if (!res.writableEnded) res.end();
          },
        });
        return;
      } else if (req.method === "POST" && path === "/prepare-sleep") {
        const sleeping = runtime;
        if (!sleeping) throw new HttpError(503, "Runtime is not ready");
        const slept = await sleeping.prepareSleep();
        result = slept;
        lastHealth = slept;
        if (actorMode) runtime = undefined;
      } else if (req.method === "POST" && path === "/wake") {
        result = actorMode ? await activateActor() : await readyRuntime().open();
      } else {
        throw new HttpError(404, "Not found");
      }
    }
    if (streaming) return;
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify(result));
  } catch (error) {
    const status = error instanceof HttpError ? error.status : 503;
    if (!(error instanceof HttpError)) {
      const cause = error as Error & { code?: string };
      console.error(JSON.stringify({
        event: "request-failed",
        name: cause.name,
        code: cause.code,
        message: cause.message,
      }));
    }
    if (streaming || res.headersSent) {
      if (!res.writableEnded) res.end();
      return;
    }
    res.writeHead(status, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: error instanceof HttpError ? error.message : "Runtime unavailable; retry safely with the same requestId" }));
  }
});
server.requestTimeout = 15000;
server.headersTimeout = 10000;
if (!actorMode) {
  lastHealth = await readyRuntime().open();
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
  try { await runtime?.close(); }
  catch { process.exitCode = 1; }
}
process.on("SIGTERM", () => { void stop(); });
process.on("SIGINT", () => { void stop(); });
server.on("error", () => {
  process.exitCode = 1;
  void stop();
});
