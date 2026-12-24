/**
 * Retained tool audit: an extension that wraps the built-in pi-durable tools and writes one
 * bounded {@link ToolCallRecord} per settled call into conversation-scoped documents.
 *
 * Why a wrapper and not a `beforeTool`/`afterTool` hook: `HookApi` exposes only committed reads,
 * while `ToolExecutionApi` (the `api` a `wrapTool` wrapper spreads) has `commit` and `tx.doc()`,
 * so the record can be written in the same task scope as the call. A wrapper must not park: it
 * passes its base's park straight through, and writes the record only for a result.
 *
 * Storage:
 * - family `vela.tool-call`, key = the tool task's string id, value = the record plus the
 *   submission ids / run task id derived from `pi.live` at settlement (best effort: an unreadable
 *   live document leaves them empty/null);
 * - singleton `vela.tool-call-index`, value = `{ calls }`, one lightweight row per record so a
 *   reader can filter by submission and page without loading every detail document.
 *
 * Both documents are written in one commit per settled call. The index is capped at
 * {@link MAX_INDEX_ENTRIES}; the oldest detail documents are retired as the index overflows, so
 * neither the index nor the detail family grows without bound.
 *
 * Extension point: only the named built-ins are wrapped. A future dynamic tool (an MCP bridge,
 * for example) is not audited unless its name is added to {@link AUDITED_TOOLS} or the harness
 * grows a registry-wide wrapping mechanism.
 */

import type { Context } from "@earendil-works/chord/context";
import { copyJson, type JsonValue } from "@earendil-works/chord/json";
import {
  defineDoc,
  defineDocFamily,
  defineExtension,
  LiveDoc,
  wrapTool,
  type Extension,
  type ToolDiagnostic,
  type ToolExecutionApi,
  type ToolExecutionResult,
  type ToolPark,
  type ToolRegistration,
} from "@earendil-works/pi-durable";
import {
  AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS,
  type AgentIdentity,
  type ToolCallContent,
  type ToolCallContentOther,
  type ToolCallDiagnostic,
  type ToolCallKind,
  type ToolCallRecord,
  type ToolCallStatus,
  type ProtocolJson,
  type ProtocolObject,
} from "./protocol.js";

/** Per-field and overall byte budgets for one retained record. */
export const MAX_RECORD_BYTES = 64 * 1024;
export const MAX_ARGUMENTS_BYTES = 8 * 1024;
export const MAX_OUTPUT_BYTES = 24 * 1024;
export const MAX_DETAILS_BYTES = 24 * 1024;
export const MAX_STRUCTURED_BYTES = 8 * 1024;
export const MAX_USAGE_BYTES = 4 * 1024;
export const MAX_ERROR_CHARS = 512;
export const MAX_DIAGNOSTICS = 64;
export const MAX_DIAGNOSTIC_CHARS = 2048;

/** Retained index rows before the oldest detail documents are retired. */
export const MAX_INDEX_ENTRIES = 1024;

/** One lightweight index row, enough to filter by submission and page by start time. */
export type ToolCallIndexEntry = {
  taskId: string;
  callId: string;
  name: string;
  kind: ToolCallKind;
  parentCallId: string | null;
  submissionIds: number[];
  runTaskId: number | null;
  status: ToolCallStatus;
  startedAt: number | null;
};

/** The audited built-in tools. `echo` is only in the deterministic test/demo registry. */
export const AUDITED_TOOLS = [
  "read",
  "write",
  "edit",
  "bash",
  "codemode",
  "tool_search",
  "echo",
] as const;

export const TOOL_AUDIT_EXTENSION = "vela.tool-audit";

export type ToolCallIndexValue = { calls: ToolCallIndexEntry[] };

/** The detail document body: the public record plus internal routing the protocol does not expose. */
export type StoredToolCall = {
  taskId: string;
  submissionIds: number[];
  runTaskId: number | null;
  /** Serialized {@link ToolCallRecord}; already bounded when written. */
  record: ProtocolObject;
};

export const ToolCallDoc = defineDocFamily<StoredToolCall, null>({
  kind: "vela.tool-call",
  version: 1,
  scope: "conversation",
  history: "latest",
  fork: "current",
  family: true,
  initial: () => ({ taskId: "", submissionIds: [], runTaskId: null, record: {} }),
  checkpointWhen: () => true,
});

export const ToolCallIndexDoc = defineDoc<ToolCallIndexValue>({
  kind: "vela.tool-call-index",
  version: 1,
  scope: "conversation",
  history: "latest",
  fork: "current",
  initial: () => ({ calls: [] }),
  checkpointWhen: () => true,
});

/** The default pagination size and the enforced bounds of `GET /submissions/:id/tools`. */
export const DEFAULT_TOOL_PAGE_LIMIT = 50;
export const MIN_TOOL_PAGE_LIMIT = 1;
export const MAX_TOOL_PAGE_LIMIT = 200;

// ---------------------------------------------------------------------------------------------
// Pure JSON bounding
// ---------------------------------------------------------------------------------------------

function utf8Bytes(text: string): number {
  return Buffer.byteLength(text, "utf8");
}

/** Slice UTF-8 text to at most `maxBytes`, never splitting a surrogate pair. */
function sliceUtf8(text: string, maxBytes: number): string {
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
 * Bound a strict-JSON value to a byte budget while keeping valid JSON. Strings are sliced; arrays
 * and objects drop their tail once the budget is reached. Numbers and booleans cannot be shrunk
 * and are returned as they are (they are tiny by nature).
 */
export function boundProtocolJson(
  value: ProtocolJson,
  maxBytes: number,
): { value: ProtocolJson; bytes: number; truncated: boolean } {
  const serialized = JSON.stringify(value);
  const size = utf8Bytes(serialized);
  if (size <= maxBytes) return { value, bytes: size, truncated: false };

  if (typeof value === "string") {
    const bounded = sliceUtf8(value, Math.max(0, maxBytes - 2));
    return { value: bounded, bytes: utf8Bytes(JSON.stringify(bounded)), truncated: true };
  }
  if (value === null) return { value, bytes: 4, truncated: false };
  if (Array.isArray(value)) {
    const out: ProtocolJson[] = [];
    let bytes = 2;
    for (const item of value) {
      const overhead = out.length > 0 ? 1 : 0;
      if (bytes + overhead + 4 > maxBytes) return { value: out, bytes, truncated: true };
      const bounded = boundProtocolJson(item, maxBytes - bytes - overhead);
      out.push(bounded.value);
      bytes += overhead + bounded.bytes;
      if (bounded.truncated) return { value: out, bytes, truncated: true };
    }
    return { value: out, bytes, truncated: false };
  }
  if (typeof value === "object") {
    const out: ProtocolObject = {};
    let bytes = 2;
    let truncated = false;
    for (const [key, item] of Object.entries(value)) {
      const keyCost = utf8Bytes(JSON.stringify(key)) + 1;
      const overhead = (Object.keys(out).length > 0 ? 1 : 0) + keyCost;
      if (bytes + overhead + 4 > maxBytes) {
        truncated = true;
        break;
      }
      const bounded = boundProtocolJson(item as ProtocolJson, maxBytes - bytes - overhead);
      out[key] = bounded.value;
      bytes += overhead + bounded.bytes;
      if (bounded.truncated) {
        truncated = true;
        break;
      }
    }
    return { value: out, bytes, truncated };
  }
  return { value, bytes: size, truncated: false };
}

function isPlainObject(value: unknown): value is { [key: string]: UnknownJson } {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

type UnknownJson = ProtocolJson;

function normalizeDiagnostic(input: unknown): ToolCallDiagnostic | undefined {
  if (!isPlainObject(input)) return undefined;
  const severity = input.severity;
  if (severity !== "info" && severity !== "warn" && severity !== "error") return undefined;
  const message = typeof input.message === "string" ? input.message : String(input.message ?? "");
  const diagnostic: ToolCallDiagnostic = {
    severity,
    message: sliceUtf8(message, MAX_DIAGNOSTIC_CHARS),
  };
  if (typeof input.code === "string" && input.code !== "") {
    diagnostic.code = sliceUtf8(input.code, MAX_DIAGNOSTIC_CHARS);
  }
  return diagnostic;
}

/** Bound the diagnostics list: count and per-message length. */
export function boundDiagnostics(
  diagnostics: readonly ToolCallDiagnostic[],
): { diagnostics: ToolCallDiagnostic[]; truncated: boolean } {
  const out: ToolCallDiagnostic[] = [];
  let truncated = false;
  for (const diagnostic of diagnostics) {
    if (out.length >= MAX_DIAGNOSTICS) {
      truncated = true;
      break;
    }
    const normalized = normalizeDiagnostic(diagnostic);
    if (!normalized) continue;
    if (utf8Bytes(normalized.message) > MAX_DIAGNOSTIC_CHARS) truncated = true;
    out.push(normalized);
  }
  return { diagnostics: out, truncated };
}

function normalizeError(error: string | null): { error: string | null; truncated: boolean } {
  if (error === null || error === "") return { error: null, truncated: false };
  const single = error.replace(/\s+/g, " ").trim();
  const bounded = single.length > MAX_ERROR_CHARS ? single.slice(0, MAX_ERROR_CHARS) : single;
  return { error: bounded === "" ? null : bounded, truncated: bounded !== single };
}

/** Validate and bound an optional §5 agent identity (summary ≤512 code points). */
function boundAgentIdentity(
  agent: AgentIdentity | undefined,
): { agent: AgentIdentity | undefined; truncated: boolean } {
  if (agent === undefined) return { agent: undefined, truncated: false };
  if (
    typeof agent.id !== "string" || agent.id.trim() === "" ||
    typeof agent.name !== "string" || agent.name.trim() === ""
  ) {
    return { agent: undefined, truncated: true };
  }
  let truncated = false;
  let handoffFrom = agent.handoffFrom;
  if (handoffFrom !== undefined && handoffFrom !== null && typeof handoffFrom !== "string") {
    handoffFrom = null;
    truncated = true;
  }
  let summary = agent.instructionsSummary;
  if (summary !== undefined && summary !== null) {
    if (typeof summary !== "string") {
      summary = null;
      truncated = true;
    } else {
      const chars = [...summary];
      if (chars.length > AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS) {
        summary = `${chars.slice(0, AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS - 1).join("")}…`;
        truncated = true;
      }
    }
  }
  return {
    agent: {
      id: agent.id,
      name: agent.name,
      ...(handoffFrom === undefined ? {} : { handoffFrom }),
      ...(summary === undefined ? {} : { instructionsSummary: summary }),
    },
    truncated,
  };
}

/**
 * Bound one record to the per-field budgets and the overall {@link MAX_RECORD_BYTES}. Sets
 * `truncated` when anything was cut and `originalBytes` to the pre-bound serialized size.
 */
export function boundToolCallRecord(record: ToolCallRecord): ToolCallRecord {
  const original = utf8Bytes(JSON.stringify(record));
  let truncated = false;
  const boundedAgent = boundAgentIdentity(record.agent);
  if (boundedAgent.truncated) truncated = true;

  const bound = (value: unknown, maxBytes: number): ProtocolJson | undefined => {
    if (value === undefined) return undefined;
    const result = boundProtocolJson(value as ProtocolJson, maxBytes);
    if (result.truncated) truncated = true;
    return result.value;
  };

  const bounded: ToolCallRecord = {
    ...record,
    agent: boundedAgent.agent,
    arguments: (bound(record.arguments, MAX_ARGUMENTS_BYTES) ?? {}) as ProtocolObject,
    output: (bound(record.output, MAX_OUTPUT_BYTES) ?? []) as ToolCallContent[],
    details: bound(record.details, MAX_DETAILS_BYTES),
    structuredOutput: bound(record.structuredOutput, MAX_STRUCTURED_BYTES),
    usage: (bound(record.usage, MAX_USAGE_BYTES) as ProtocolObject | undefined) ?? undefined,
  };

  if (bounded.agent === undefined) delete bounded.agent;

  const diagnostics = boundDiagnostics(record.diagnostics);
  bounded.diagnostics = diagnostics.diagnostics;
  if (diagnostics.truncated) truncated = true;

  const normalizedError = normalizeError(record.error);
  bounded.error = normalizedError.error;
  if (normalizedError.truncated) truncated = true;

  const size = (): number => utf8Bytes(JSON.stringify(bounded));
  // Progressive degradation, cheapest-first, so the record always fits the overall budget.
  const steps: Array<{ label: string; run: () => void }> = [
    { label: "structuredOutput", run: () => { bounded.structuredOutput = undefined; } },
    { label: "usage", run: () => { bounded.usage = undefined; } },
    { label: "details", run: () => { bounded.details = bound(bounded.details, 8 * 1024); } },
    { label: "output", run: () => { bounded.output = (bound(bounded.output, 8 * 1024) ?? []) as ToolCallContent[]; } },
    { label: "diagnostics", run: () => { bounded.diagnostics = bounded.diagnostics.slice(0, 8); } },
    { label: "details-drop", run: () => { bounded.details = undefined; } },
    { label: "output-drop", run: () => { bounded.output = []; } },
    { label: "diagnostics-drop", run: () => { bounded.diagnostics = []; } },
  ];
  for (const step of steps) {
    if (size() <= MAX_RECORD_BYTES) break;
    step.run();
    truncated = true;
  }

  bounded.truncated = truncated;
  if (truncated) bounded.originalBytes = original;
  return bounded;
}

// ---------------------------------------------------------------------------------------------
// Identity, index, pagination
// ---------------------------------------------------------------------------------------------

/** Derive `kind` and `parentCallId` from a call id; a nested call id is `<parentCallId>/<key>`. */
export function deriveCallIdentity(callId: string): { kind: ToolCallKind; parentCallId: string | null } {
  const slash = callId.lastIndexOf("/");
  if (slash > 0 && slash < callId.length - 1) {
    return { kind: "nested", parentCallId: callId.slice(0, slash) };
  }
  return { kind: "model", parentCallId: null };
}

function taskIdOrder(a: string, b: string): number {
  const na = Number(a);
  const nb = Number(b);
  if (Number.isSafeInteger(na) && Number.isSafeInteger(nb)) return na - nb;
  return a < b ? -1 : a > b ? 1 : 0;
}

function comparisonKey(item: { startedAt: number | null; taskId: string }): { at: number; id: string } {
  return { at: item.startedAt ?? Number.MAX_SAFE_INTEGER, id: item.taskId };
}

function compareKeys(a: { startedAt: number | null; taskId: string }, b: { startedAt: number | null; taskId: string }): number {
  const ka = comparisonKey(a);
  const kb = comparisonKey(b);
  if (ka.at !== kb.at) return ka.at - kb.at;
  return taskIdOrder(ka.id, kb.id);
}

export function compareIndexEntries(a: ToolCallIndexEntry, b: ToolCallIndexEntry): number {
  const byKey = compareKeys(a, b);
  if (byKey !== 0) return byKey;
  return a.callId < b.callId ? -1 : a.callId > b.callId ? 1 : 0;
}

export function encodeToolCursor(item: { startedAt: number | null; taskId: string }): string {
  return Buffer.from(JSON.stringify({ v: 1, s: item.startedAt, t: item.taskId }), "utf8").toString("base64url");
}

export function decodeToolCursor(cursor: string): { startedAt: number | null; taskId: string } | undefined {
  try {
    const parsed = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8")) as Record<string, unknown>;
    if (parsed?.v !== 1 || typeof parsed.t !== "string") return undefined;
    if (parsed.s !== null && typeof parsed.s !== "number") return undefined;
    return { startedAt: parsed.s as number | null, taskId: parsed.t };
  } catch {
    return undefined;
  }
}

/**
 * Upsert an index row by task id (a rerun or crash recovery rewrites the same task) and retire the
 * oldest rows past {@link MAX_INDEX_ENTRIES}. Returns the retired detail-document keys so the caller
 * can `tx.retireDoc()` them in the same commit.
 */
export function applyIndexEntry(calls: ToolCallIndexEntry[], entry: ToolCallIndexEntry): string[] {
  const at = calls.findIndex((call) => call.taskId === entry.taskId);
  if (at >= 0) calls[at] = entry;
  else calls.push(entry);
  const retired: string[] = [];
  while (calls.length > MAX_INDEX_ENTRIES) {
    const oldest = calls.shift();
    if (oldest) retired.push(oldest.taskId);
  }
  return retired;
}

/** Page a `startedAt`-ordered list. Stable: the cursor is `(startedAt, taskId)`, unique per row. */
export function paginateByStartedAt<T extends { startedAt: number | null; taskId: string }>(
  items: readonly T[],
  limit: number,
  cursor: string | undefined,
): { page: T[]; nextCursor: string | null } {
  const sorted = [...items].sort(compareKeys);
  const decoded = cursor === undefined ? undefined : decodeToolCursor(cursor);
  let start = 0;
  if (decoded) {
    const cursorKey = comparisonKey(decoded);
    start = sorted.findIndex((item) => {
      const key = comparisonKey(item);
      if (key.at !== cursorKey.at) return key.at > cursorKey.at;
      return taskIdOrder(key.id, cursorKey.id) > 0;
    });
    if (start < 0) start = sorted.length;
  }
  const upper = start + limit;
  const page = sorted.slice(start, upper);
  const last = page.at(-1);
  const nextCursor = upper < sorted.length && last
    ? encodeToolCursor({ startedAt: last.startedAt, taskId: last.taskId })
    : null;
  return { page, nextCursor };
}

// ---------------------------------------------------------------------------------------------
// The wrapper
// ---------------------------------------------------------------------------------------------

type AuditedApi = ToolExecutionApi<JsonValue, JsonValue>;
type AuditedTool = ToolRegistration<object, JsonValue, JsonValue>;
type AuditedResult = ToolExecutionResult<JsonValue> | ToolPark<JsonValue>;

interface AuditCapture {
  details: JsonValue | undefined;
  diagnostics: ToolCallDiagnostic[];
}

function messageOf(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (typeof error === "string") return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

/** Wrap `execute` with a spread `api` that records the last `details()` and every `diagnostic()`. */
function captureApi(api: AuditedApi): { api: AuditedApi; capture: AuditCapture } {
  const capture: AuditCapture = { details: undefined, diagnostics: [] };
  const wrapped = {
    ...api,
    details: (value: JsonValue, context: Context) => {
      capture.details = value;
      return api.details(value, context);
    },
    diagnostic: (diagnostic: ToolDiagnostic) => {
      const normalized = normalizeDiagnostic(diagnostic);
      if (normalized) capture.diagnostics.push(normalized);
      api.diagnostic(diagnostic);
    },
  } as unknown as AuditedApi;
  return { api: wrapped, capture };
}

function isPark(value: unknown): value is ToolPark<JsonValue> {
  if (typeof value !== "object" || value === null) return false;
  const kind = (value as { kind?: unknown }).kind;
  return kind === "sleep" || kind === "wait";
}

function toPlainObject(value: unknown): ProtocolObject {
  const copied = copyJson(value, { omitUndefinedProperties: true });
  return isPlainObject(copied) ? (copied as ProtocolObject) : {};
}

function toContent(value: unknown): ToolCallContent[] {
  if (!Array.isArray(value)) return [];
  const out: ToolCallContent[] = [];
  for (const item of value) {
    const copied = copyJson(item, { omitUndefinedProperties: true });
    if (!isPlainObject(copied) || typeof copied.type !== "string") continue;
    if (copied.type === "text" && typeof copied.text === "string") {
      out.push({ type: "text", text: copied.text });
    } else {
      out.push(copied as ToolCallContentOther);
    }
  }
  return out;
}

function firstErrorDiagnostic(diagnostics: readonly ToolCallDiagnostic[]): string | null {
  for (const diagnostic of diagnostics) {
    if (diagnostic.severity === "error" && diagnostic.message) return diagnostic.message;
  }
  return null;
}

interface RecordInput {
  name: string;
  callId: string;
  args: unknown;
  result: ToolExecutionResult<JsonValue> | undefined;
  retained: { text: string; truncated: boolean } | undefined;
  capture: AuditCapture;
  error: unknown;
  startedAt: number;
  endedAt: number;
}

function buildRecord(input: RecordInput): ToolCallRecord {
  const { kind, parentCallId } = deriveCallIdentity(input.callId);
  const thrown = input.error !== undefined;
  const result = input.result;
  const diagnostics = [...input.capture.diagnostics];
  for (const diagnostic of result?.diagnostics ?? []) {
    const normalized = normalizeDiagnostic(diagnostic);
    if (normalized) diagnostics.push(normalized);
  }
  const isError = thrown || (result?.isError ?? false);
  const detailsFromStructured = result?.details === undefined && isPlainObject(result?.structuredOutput)
    ? (result?.structuredOutput as ProtocolJson)
    : undefined;
  const output = result?.output !== undefined
    ? toContent(result.output)
    : input.retained && input.retained.text !== ""
      ? [{ type: "text", text: input.retained.text }]
      : [];
  return {
    callId: input.callId,
    name: input.name,
    kind,
    parentCallId,
    status: isError ? "error" : "done",
    isError,
    error: thrown ? messageOf(input.error) : firstErrorDiagnostic(diagnostics),
    arguments: toPlainObject(input.args),
    output,
    details: result?.details !== undefined ? (result.details as ProtocolJson) : input.capture.details ?? detailsFromStructured,
    structuredOutput: result?.structuredOutput as ProtocolJson | undefined,
    diagnostics,
    usage: isPlainObject(result?.usage) ? (copyJson(result?.usage, { omitUndefinedProperties: true }) as ProtocolObject) : undefined,
    startedAt: input.startedAt,
    endedAt: input.endedAt,
    durationMs: Math.max(0, input.endedAt - input.startedAt),
    truncated: false,
  };
}

async function readLiveRun(
  api: AuditedApi,
  context: Context,
): Promise<{ submissionIds: number[]; runTaskId: number | null }> {
  try {
    const live = await api.snapshot(LiveDoc, api.conversationId, context);
    const run = live?.run;
    const submissionIds = Array.isArray(run?.inputs)
      ? run.inputs.map((id) => Number(id)).filter((id) => Number.isSafeInteger(id))
      : [];
    const runTaskId = run?.taskId === undefined ? null : Number(run.taskId);
    return { submissionIds, runTaskId };
  } catch {
    // Best effort: an unreadable live document leaves the routing fields empty.
    return { submissionIds: [], runTaskId: null };
  }
}

async function persistRecord(api: AuditedApi, record: ToolCallRecord, context: Context): Promise<void> {
  const bounded = boundToolCallRecord(record);
  const routing = await readLiveRun(api, context);
  const taskId = String(api.taskId);
  const entry: ToolCallIndexEntry = {
    taskId,
    callId: bounded.callId,
    name: bounded.name,
    kind: bounded.kind,
    parentCallId: bounded.parentCallId,
    submissionIds: routing.submissionIds,
    runTaskId: routing.runTaskId,
    status: bounded.status,
    startedAt: bounded.startedAt,
  };
  const stored = copyJson(bounded, { omitUndefinedProperties: true }) as ProtocolObject;
  await api.commit(async (tx) => {
    const doc = await tx.doc(ToolCallDoc, api.conversationId, taskId, null);
    doc.taskId = taskId;
    doc.submissionIds = routing.submissionIds;
    doc.runTaskId = routing.runTaskId;
    doc.record = stored;

    const index = await tx.doc(ToolCallIndexDoc, api.conversationId);
    const retired = applyIndexEntry(index.calls, entry);
    for (const retiredTaskId of retired) {
      try {
        await tx.retireDoc(ToolCallDoc, api.conversationId, retiredTaskId);
      } catch {
        // A detail document already gone is fine; the index row is what matters.
      }
    }
    return undefined;
  }, context);
}

async function safePersist(api: AuditedApi, record: ToolCallRecord, context: Context): Promise<void> {
  try {
    await persistRecord(api, record, context);
  } catch {
    // The audit must never change the tool's semantics; a failed write is dropped.
  }
}

async function startedAtOf(api: AuditedApi, context: Context, fallback: number): Promise<number> {
  try {
    const task = await api.getTask(api.taskId, context);
    return task?.startedAt ?? fallback;
  } catch {
    return fallback;
  }
}

async function executeAudited(
  base: AuditedTool,
  args: unknown,
  api: AuditedApi,
  context: Context,
): Promise<AuditedResult> {
  const observedAt = api.now();
  const { api: wrappedApi, capture } = captureApi(api);
  let result: AuditedResult | undefined;
  let error: unknown;
  try {
    result = (await (base.execute as (
      args: unknown,
      api: AuditedApi,
      context: Context,
    ) => Promise<AuditedResult>)(args, wrappedApi, context));
  } catch (caught) {
    error = caught;
  }

  if (error === undefined && isPark(result)) {
    // A park is not a result: pass it through and record on the completed attempt.
    return result;
  }

  const endedAt = api.now();
  const startedAt = await startedAtOf(api, context, observedAt);
  let retained: { text: string; truncated: boolean } | undefined;
  try {
    retained = wrappedApi.retainedOutput();
  } catch {
    retained = undefined;
  }
  const record = buildRecord({
    name: base.name,
    callId: api.callId,
    args,
    result: error === undefined ? (result as ToolExecutionResult<JsonValue>) : undefined,
    retained,
    capture,
    error,
    startedAt,
    endedAt,
  });
  await safePersist(api, record, context);

  if (error !== undefined) throw error;
  return result as AuditedResult;
}

function auditedTool(name: string): AuditedTool {
  return { name } as unknown as AuditedTool;
}

/**
 * The audit extension: a `vela.tool-audit` extension whose wraps target the built-in tool names
 * plus any dynamically loaded tool names (the MCP bridge). Install it after the extensions that
 * provide or wrap those tools, so the audit wrapper is the outermost one.
 */
export function createToolAuditExtension(additionalNames: readonly string[] = []): Extension<ToolRegistration> {
  const names = [...new Set([...AUDITED_TOOLS, ...additionalNames])];
  const wraps = names.map((name) =>
    wrapTool(auditedTool(name), (tool) => ({
      ...tool,
      execute: (args, api, context) =>
        executeAudited(tool as AuditedTool, args, api as AuditedApi, context),
    })),
  );
  return defineExtension({ name: TOOL_AUDIT_EXTENSION, wraps });
}

/** Statuses the progress channel can carry for a still-live call. */
export function isKnownToolCallStatus(status: string): status is ToolCallStatus {
  return (["pending", "running", "sleeping", "waiting", "done", "error", "blocked", "interrupted", "aborted", "unavailable"] as const)
    .includes(status as ToolCallStatus);
}

// Keep the named budgets reachable for documentation and tests without re-exporting each one.
export const TOOL_RECORD_BUDGETS = {
  total: MAX_RECORD_BYTES,
  arguments: MAX_ARGUMENTS_BYTES,
  output: MAX_OUTPUT_BYTES,
  details: MAX_DETAILS_BYTES,
  structuredOutput: MAX_STRUCTURED_BYTES,
  usage: MAX_USAGE_BYTES,
  errorChars: MAX_ERROR_CHARS,
  diagnostics: MAX_DIAGNOSTICS,
} as const;
