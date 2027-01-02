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
import { pipeline } from "node:stream/promises";
import { createNodePgDriver, createPgSchema } from "pi-durable-pg";
import {
  AdapterUnsupportedError,
  HttpError,
  createAdapterFromEnv,
  mapAdapterError,
  resolveHarnessAdapterKind,
  type AdapterHealth,
  type HarnessAdapter,
} from "./harness/adapter.js";
import {
  CANCEL_REASON_MAX_CHARS,
  DEFAULT_AGGREGATE_ID,
  IDEMPOTENCY_KEY_MAX_CHARS,
  INPUT_PAYLOAD_MAX_BYTES,
  MODEL_SELECTION_ERROR_UNAVAILABLE,
  isValidAggregateId,
  validateConfigRef,
  type CancelRequest,
  type InputKind,
  type InputRequest,
} from "./protocol.js";
import { decodeToolCursor, DEFAULT_TOOL_PAGE_LIMIT, MAX_TOOL_PAGE_LIMIT, MIN_TOOL_PAGE_LIMIT } from "./tool-audit.js";
import {
  fileToolAuditStore, JOURNAL_ID, parseAuditSequence, postgresToolAuditStore, ToolAuditConflict, ToolAuditJournal,
} from "./tool-audit-journal.js";
import { validateArtifacts, validatePublishedArtifacts } from "./artifacts.js";
import { resolveStateRoot } from "./adapters/openai-agents/config.js";
import { databaseConfig, schemaName, workspaceRoot } from "./config.js";
import { warnMissingToolRuntimeIdentity } from "./tool-context.js";
import { TOOL_CALL_POLICY_UNSUPPORTED } from "./tool-call-policy.js";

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

/**
 * Build the adapter once at startup. In Substrate actor mode the harness id derives from the
 * Actor metadata (mounted before the process starts); the adapter is constructed but not opened,
 * so `/capabilities` and `/readyz` stay side-effect free. A `ate-golden` Actor is served by
 * `/readyz` without ever opening a harness.
 */
const harnessId = staticHarnessId || harnessIdForActor(actorIdentity());
const auditDriver = resolveHarnessAdapterKind() === "pi-durable" ? await createNodePgDriver(databaseConfig()) : undefined;
const toolAudit = new ToolAuditJournal(auditDriver
  ? postgresToolAuditStore(auditDriver, createPgSchema({ schema: schemaName() }), harnessId)
  : fileToolAuditStore(resolveStateRoot(undefined, process.env), harnessId), actorMode ? undefined : process.env);
const runtime: HarnessAdapter = await createAdapterFromEnv({
  harnessId, env: process.env, workspaceRoot: workspaceRoot(),
  ...(process.env.VELA_TOOL_AUDIT_ENABLED === "1" ? { toolAudit } : {}),
});

warnMissingToolRuntimeIdentity();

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

async function rawBody(
  req: IncomingMessage,
  maxBytes = 65536,
  limitLabel = "64 KiB",
): Promise<string> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of req) {
    length += chunk.length;
    if (length > maxBytes) throw new HttpError(413, `Body exceeds ${limitLabel}`);
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString("utf8");
}

async function body(req: IncomingMessage) {
  const raw = await rawBody(req);
  try { return JSON.parse(raw); }
  catch { throw new HttpError(400, "Invalid JSON"); }
}

/** v2 §3.1: strict JSON; empty body or `{}`, optional `reason` ≤200 chars, no unknown fields. */
async function cancelBody(req: IncomingMessage): Promise<CancelRequest> {
  const text = await rawBody(req);
  if (text.length === 0) return {};
  let parsed: unknown;
  try { parsed = JSON.parse(text); }
  catch { throw new HttpError(400, "Invalid JSON"); }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new HttpError(400, "Invalid cancel request");
  }
  const record = parsed as Record<string, unknown>;
  for (const key of Object.keys(record)) {
    if (key !== "reason") throw new HttpError(400, `Unknown field: ${key}`);
  }
  if (record.reason === undefined) return {};
  if (typeof record.reason !== "string") throw new HttpError(400, "reason must be a string");
  // Count Unicode code points (not UTF-16 code units) so emoji/surrogate pairs
  // use the same "characters" definition as the control plane's rune count.
  if ([...record.reason].length > CANCEL_REASON_MAX_CHARS) {
    throw new HttpError(400, `reason must be at most ${CANCEL_REASON_MAX_CHARS} characters`);
  }
  return { reason: record.reason };
}

const INPUT_BODY_MAX_BYTES = 320 * 1024;
const INPUT_BODY_LIMIT_LABEL = "320 KiB";
const INPUT_KINDS = ["approve", "reject", "message", "result", "error", "custom"] as const;

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function hasOwn(record: Record<string, unknown>, key: string): boolean {
  return Object.prototype.hasOwnProperty.call(record, key);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function isNonNegativeNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

function rejectUnknownFields(
  record: Record<string, unknown>,
  allowed: readonly string[],
  context: string,
): void {
  for (const key of Object.keys(record)) {
    if (!allowed.includes(key)) throw new HttpError(400, `Unknown ${context} field: ${key}`);
  }
}

function isInputKind(value: unknown): value is InputKind {
  return typeof value === "string" && (INPUT_KINDS as readonly string[]).includes(value);
}

function validateResultUsage(usage: unknown): void {
  if (!Array.isArray(usage)) throw new HttpError(400, "payload.usage must be an array");
  usage.forEach((item, index) => {
    const context = `payload.usage[${index}]`;
    if (!isPlainObject(item)) throw new HttpError(400, `${context} must be an object`);
    rejectUnknownFields(
      item,
      ["model", "inputTokens", "outputTokens", "cachedInputTokens", "reasoningTokens", "requests"],
      context,
    );
    if (typeof item.model !== "string") throw new HttpError(400, `${context}.model must be a string`);
    for (const field of ["inputTokens", "outputTokens"] as const) {
      if (!isNonNegativeNumber(item[field])) {
        throw new HttpError(400, `${context}.${field} must be a non-negative number`);
      }
    }
    for (const field of ["cachedInputTokens", "reasoningTokens", "requests"] as const) {
      if (item[field] !== undefined && !isNonNegativeNumber(item[field])) {
        throw new HttpError(400, `${context}.${field} must be a non-negative number`);
      }
    }
  });
}

function validateBudgetSettlement(value: unknown): void {
  if (!isPlainObject(value)) throw new HttpError(400, "payload.budgetSettlement must be an object");
  rejectUnknownFields(value, ["chargedTokens", "chargedCostNanoUsd"], "budgetSettlement");
  for (const field of ["chargedTokens", "chargedCostNanoUsd"] as const) {
    const amount = value[field];
    if (amount !== undefined && (!Number.isSafeInteger(amount) || (amount as number) < 0)) {
      throw new HttpError(400, `budgetSettlement.${field} must be a non-negative safe integer`);
    }
  }
}

function validateInputPayload(kind: InputKind, payload: unknown): unknown {
  const runBudgetTestMode = process.env.VELA_TEST_RUN_BUDGET === "1";
  if (kind === "custom") return payload;
  if (!isPlainObject(payload)) {
    throw new HttpError(400, `payload for ${kind} must be an object`);
  }
  switch (kind) {
    case "approve":
      rejectUnknownFields(payload, ["arguments"], "payload");
      if (payload.arguments !== undefined && !isPlainObject(payload.arguments)) {
        throw new HttpError(400, "payload.arguments must be an object");
      }
      return payload;
    case "reject":
      rejectUnknownFields(payload, ["reason"], "payload");
      if (payload.reason !== undefined && typeof payload.reason !== "string") {
        throw new HttpError(400, "payload.reason must be a string");
      }
      return payload;
    case "message":
      rejectUnknownFields(payload, ["text", "mode"], "payload");
      if (!isNonEmptyString(payload.text)) {
        throw new HttpError(400, "payload.text must be a non-empty string");
      }
      if (payload.mode !== undefined
        && payload.mode !== "steer" && payload.mode !== "followUp" && payload.mode !== "reject") {
        throw new HttpError(400, "payload.mode must be one of steer, followUp, reject");
      }
      return payload;
    case "result":
      rejectUnknownFields(payload, [
        "output", "usage", "artifacts", ...(runBudgetTestMode ? ["budgetSettlement"] : []),
      ], "payload");
      if (!hasOwn(payload, "output")) throw new HttpError(400, "payload.output is required");
      if (payload.usage !== undefined) validateResultUsage(payload.usage);
      if (payload.artifacts !== undefined) {
        const checked = validateArtifacts(payload.artifacts, "payload.artifacts");
        if (checked.error !== undefined) throw new HttpError(400, checked.error);
      }
      if (payload.budgetSettlement !== undefined) validateBudgetSettlement(payload.budgetSettlement);
      return payload;
    case "error":
      rejectUnknownFields(payload, [
        "code", "message", ...(runBudgetTestMode ? ["budgetSettlement"] : []),
      ], "payload");
      if (!isNonEmptyString(payload.code)) {
        throw new HttpError(400, "payload.code must be a non-empty string");
      }
      if (typeof payload.message !== "string") {
        throw new HttpError(400, "payload.message must be a string");
      }
      if (payload.budgetSettlement !== undefined) validateBudgetSettlement(payload.budgetSettlement);
      return payload;
  }
}

/** v2 §4.2/§6: strict input body, normalized request, 256 KiB serialized payload cap. */
async function inputBody(req: IncomingMessage): Promise<InputRequest> {
  const text = await rawBody(req, INPUT_BODY_MAX_BYTES, INPUT_BODY_LIMIT_LABEL);
  let parsed: unknown;
  try { parsed = JSON.parse(text); }
  catch { throw new HttpError(400, "Invalid JSON"); }
  if (!isPlainObject(parsed)) throw new HttpError(400, "Invalid input request");
  rejectUnknownFields(parsed, ["idempotencyKey", "kind", "target", "payload"], "input request");

  if (!isNonEmptyString(parsed.idempotencyKey) || parsed.idempotencyKey.trim() === "") {
    throw new HttpError(400, "idempotencyKey must be a non-empty string");
  }
  if ([...parsed.idempotencyKey].length > IDEMPOTENCY_KEY_MAX_CHARS) {
    throw new HttpError(400, `idempotencyKey must be at most ${IDEMPOTENCY_KEY_MAX_CHARS} characters`);
  }
  if (!isInputKind(parsed.kind)) throw new HttpError(400, "Invalid input kind");
  const kind = parsed.kind;

  const targetRequired = kind !== "message";
  let target: string | undefined;
  if (parsed.target !== undefined) {
    if (!isNonEmptyString(parsed.target)) {
      throw new HttpError(400, "target must be a non-empty string");
    }
    target = parsed.target;
  } else if (targetRequired) {
    throw new HttpError(400, `target is required for kind ${kind}`);
  }

  if (!hasOwn(parsed, "payload")) throw new HttpError(400, "payload is required");
  const payload = validateInputPayload(kind, parsed.payload);
  const serialized = JSON.stringify(payload);
  if (serialized === undefined) throw new HttpError(400, "payload is required");
  if (Buffer.byteLength(serialized, "utf8") > INPUT_PAYLOAD_MAX_BYTES) {
    throw new HttpError(413, "payload exceeds 256 KiB");
  }

  return {
    idempotencyKey: parsed.idempotencyKey,
    kind,
    ...(target === undefined ? {} : { target }),
    payload,
  } as InputRequest;
}

const SSE_HEADERS = {
  "content-type": "text/event-stream",
  "cache-control": "no-cache",
  "connection": "keep-alive",
} as const;

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? "/", "http://localhost");
    const path = url.pathname;
    const auditPath = /^\/submissions\/([1-9]\d*)\/tool-audit(\/ack)?$/.exec(path);
    let result: unknown;
    let status = 200;
    if (actorMode && req.method === "GET" && path === "/readyz") {
      result = await activateActor();
    } else {
      if (!authorized(req)) throw new HttpError(401, "Unauthorized");
      if (req.method === "GET" && path === "/health") {
        const current = health();
        // Control-plane history reads need pinned Actor identity without the
        // activation side effect of /readyz. The default response is unchanged.
        result = actorMode && url.searchParams.get("controlPlane") === "1"
          ? { ...current, identity: actorIdentity() }
          : current;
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
      } else if (auditPath && req.method === (auditPath[2] ? "POST" : "GET")) {
        const id = Number(auditPath[1]);
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        if (health().state !== "ready") throw new HttpError(503, "Runtime is not ready");
        if (!await readyAdapter().status(id)) throw new HttpError(404, "Unknown submission");
        if (req.method === "GET") {
          const after = parseAuditSequence(url.searchParams.get("after") ?? "0");
          const limit = Number(parseAuditSequence(url.searchParams.get("limit") ?? String(DEFAULT_TOOL_PAGE_LIMIT)));
          if (after === undefined || !Number.isInteger(limit) || limit < MIN_TOOL_PAGE_LIMIT || limit > MAX_TOOL_PAGE_LIMIT) {
            throw new HttpError(400, "Invalid tool audit query");
          }
          await readyAdapter().syncToolAudit?.(id);
          result = await toolAudit.page(id, after, limit);
        } else {
          const input: unknown = await body(req);
          if (!isPlainObject(input) || Object.keys(input).length !== 2
            || typeof input.journalId !== "string" || !JOURNAL_ID.test(input.journalId)) {
            throw new HttpError(400, "Invalid tool audit acknowledgment");
          }
          const through = parseAuditSequence(input.through);
          if (through === undefined) throw new HttpError(400, "Invalid tool audit acknowledgment");
          result = await toolAudit.ack(id, input.journalId, through);
        }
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
        const { tenantId, agentId, runBudget, config, toolCallPolicy, model } = input as Record<string, unknown>;
        const adapter = readyAdapter();
        // §7.6: only a runtime that declares modelSelection receives `model`. An undeclared
        // runtime is never allowed to silently ignore it and answer with another model.
        if (model !== undefined && adapter.capabilities().features.modelSelection !== true) {
          throw new HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE);
        }
        const request = {
          requestId: input.requestId,
          prompt: input.prompt,
          aggregateId,
          ...(tenantId === undefined ? {} : { tenantId }),
          ...(agentId === undefined ? {} : { agentId }),
          ...(runBudget === undefined ? {} : { runBudget }),
          ...(toolCallPolicy === undefined ? {} : { toolCallPolicy }),
          ...(model === undefined ? {} : { model }),
        };
        if (toolCallPolicy !== undefined && adapter.deferToolCallPolicyValidation !== true) {
          throw new HttpError(400, TOOL_CALL_POLICY_UNSUPPORTED);
        }
        let submission;
        if (typeof adapter.submitWithRawConfig === "function") {
          submission = await adapter.submitWithRawConfig(request, config);
        } else {
          const parsedConfig = validateConfigRef(config);
          if (parsedConfig.error !== undefined) throw new HttpError(400, parsedConfig.error);
          submission = await adapter.submit({ ...request, ...parsedConfig });
        }
        result = { submissionId: submission.submissionId, requestId: input.requestId };
        status = 202;
      } else if (req.method === "POST" && /^\/submissions\/[1-9]\d*\/cancel$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const input = await cancelBody(req);
        const adapter = readyAdapter();
        if (typeof adapter.cancel !== "function" || !adapter.capabilities().features.cancel) {
          throw new AdapterUnsupportedError("not supported");
        }
        const cancelled = await adapter.cancel(id, input);
        status = cancelled.state === "settled" ? 200 : 202;
        result = { submissionId: id, cancel: { state: cancelled.state } };
      } else if (req.method === "POST" && /^\/submissions\/[1-9]\d*\/input$/.test(path)) {
        const id = Number(path.split("/").at(-2));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const adapter = readyAdapter();
        // Adapters expose `input` only when their durable-pending behaviour is enabled; without the
        // method the envelope answers 501 and capabilities omit the pending features.
        if (typeof adapter.input !== "function") {
          throw new AdapterUnsupportedError("not supported");
        }
        const input = await inputBody(req);
        const accepted = await adapter.input(id, input);
        const acceptedRecord = (accepted ?? {}) as { inputId?: unknown; createdSubmissionId?: unknown };
        const inputId = acceptedRecord.inputId;
        if (!isNonEmptyString(inputId)) throw new HttpError(503, "Invalid inputId from adapter");
        let createdSubmissionId: number | undefined;
        if (acceptedRecord.createdSubmissionId !== undefined) {
          const created = acceptedRecord.createdSubmissionId;
          if (typeof created !== "number" || !Number.isSafeInteger(created) || created <= 0) {
            throw new HttpError(503, "Invalid createdSubmissionId from adapter");
          }
          if (created !== id) createdSubmissionId = created;
        }
        result = {
          submissionId: id,
          inputId,
          accepted: true,
          ...(createdSubmissionId === undefined ? {} : { createdSubmissionId }),
        };
        status = 202;
      } else if (req.method === "GET" && /^\/submissions\/[1-9]\d*$/.test(path)) {
        const id = Number(path.split("/").at(-1));
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const record = await readyAdapter().status(id);
        if (!record) throw new HttpError(404, "Unknown submission");
        const artifactsEnabled = readyAdapter().capabilities().features.artifacts === true;
        // Undeclared producers must never expose top-level artifacts, even if legacy data has it.
        if (!artifactsEnabled && typeof record === "object" && record !== null
          && Object.hasOwn(record, "artifacts")) {
          const { artifacts: _omit, ...rest } = record as unknown as Record<string, unknown>;
          result = rest;
        } else if (artifactsEnabled && record.artifacts !== undefined) {
          // D3a §4.1: keep only well-formed published refs (measured size/digest, local scheme).
          const checked = validatePublishedArtifacts(record.artifacts);
          if (checked.error !== undefined) {
            console.error(JSON.stringify({ event: "invalid-published-artifacts", error: checked.error }));
            const { artifacts: _omit, ...rest } = record as unknown as Record<string, unknown>;
            result = rest;
          } else {
            result = { ...record, artifacts: checked.artifacts };
          }
        } else {
          result = record;
        }
      } else if (req.method === "GET"
        && /^\/submissions\/[1-9]\d*\/artifacts\/[A-Za-z0-9_-]{1,64}\/content$/.test(path)) {
        const contentMatch = /^\/submissions\/([1-9]\d*)\/artifacts\/([A-Za-z0-9_-]{1,64})\/content$/.exec(path);
        const id = Number(contentMatch![1]);
        const artifactId = contentMatch![2]!;
        if (!Number.isSafeInteger(id)) throw new HttpError(400, "Invalid submission ID");
        const adapter = readyAdapter();
        // The endpoint exists only for a producer that declares and implements artifacts (§4.2).
        if (adapter.capabilities().features.artifacts !== true
          || typeof adapter.artifactContent !== "function") {
          throw new HttpError(404, "Not found");
        }
        const content = await adapter.artifactContent(id, artifactId);
        if (!content) throw new HttpError(404, "Unknown artifact");
        res.writeHead(200, {
          "content-type": content.mediaType,
          "content-length": String(content.size),
          "x-content-type-options": "nosniff",
          "digest": content.digest,
          "repr-digest": content.digest,
          "cache-control": "no-store",
        });
        await pipeline(content.stream, res);
        return;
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
    // `mapAdapterError` keeps the `instanceof` branches and adds a name/`status` compatibility
    // mapping for errors thrown across an adapter boundary; unknown errors stay `503` and are
    // logged exactly as before.
    const mapped = mapAdapterError(error);
    if (!mapped.known) {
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
    res.writeHead(mapped.status, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: mapped.message, ...(error instanceof ToolAuditConflict && error.metadata) }));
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
  try { await Promise.all([runtime.close(), auditDriver?.close()]); }
  catch { process.exitCode = 1; }
}
process.on("SIGTERM", () => { void stop(); });
process.on("SIGINT", () => { void stop(); });
server.on("error", () => {
  process.exitCode = 1;
  void stop();
});
