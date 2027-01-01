/**
 * Durable pending-input primitives shared by the pi-durable runtime wiring.
 *
 * The protocol contract lives in `docs/runtime-protocol-v2.md` §4 and the adapter design in
 * `docs/runtime-durable-pending.md` §2/§4. Nothing here creates a separate pending table: pending
 * inputs are derived from durable `pi.tool` task records (gate checkpoints for `tool_approval`,
 * parked checkpoints for `call_agent` / `wait_for_event`), and `/input` decisions are delivered as
 * `vela.pending-input` signals + a session-document receipt in the same `Harness.commit`.
 */

import { createHash } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import { copyJson, type JsonValue } from "@earendil-works/chord/json";
import {
  defineDoc,
  defineDocFamily,
  defineExtension,
  defineSignal,
  defineTool,
  hook,
  LiveDoc,
  ToolTask,
  type Extension,
  type HookApi,
  type JsonObject,
  type TaskId,
  type TaskRecord,
  type ToolExecutionApi,
  type ToolExecutionResult,
  type ToolHookCall,
  type ToolPark,
  type ToolRegistration,
} from "@earendil-works/pi-durable";
import type { Harness } from "@earendil-works/pi-durable";
import { obj, str, unknown } from "@earendil-works/pi-schema";
import {
  CALL_AGENT_PARAMETERS,
  CALL_AGENT_TOOL_NAME,
  PENDING_SUMMARY_MAX_CHARS,
  WAIT_FOR_EVENT_PARAMETERS,
  WAIT_FOR_EVENT_TOOL_NAME,
  pendingArgumentsMaxBytes,
  type InputKind,
  type InputMessageMode,
  type PendingInput,
  type PendingInputKind,
  type ProtocolJson,
  type ProtocolObject,
} from "./protocol.js";
import {
  normalizeCallAgentArguments,
  renderResultOutputText,
  validateResultInputArtifacts,
} from "./artifacts.js";

/** Signal kind/value for a pending decision, delivered under key `approval` or `resolution`. */
export const PENDING_INPUT_SIGNAL_NAME = "vela.pending-input";
export const PENDING_SIGNAL_KEY_APPROVAL = "approval";
export const PENDING_SIGNAL_KEY_RESOLUTION = "resolution";
const PENDING_SIGNAL_KEY_RECOVERY = "tool_recovery";
const PENDING_SIGNAL_KEY_HOOK = "tool_call_hook";

export const PendingInputSignal = defineSignal({
  name: PENDING_INPUT_SIGNAL_NAME,
  version: 1,
  schema: obj({
    kind: str(),
    idempotencyKey: str(),
    payload: unknown(),
  }),
});

export type PendingSignalValue = {
  kind: string;
  idempotencyKey: string;
  payload: ProtocolJson;
};

/** Task memo holding the ownership + presentation snapshot of a gated approval call. */
export const PENDING_META_MEMO = "vela.pending-meta";
const HOOK_META_MEMO = "vela.tool-call-hook";
const BUDGET_RESERVATION_MEMO = "vela.budget-reservation";
export const TOOL_CALL_HOOK_BLOCK = "vela.tool-call-policy:";

export type PendingMeta = {
  owner: number | null;
  callId: string | null;
  name: string;
  arguments: ProtocolObject;
  createdAt: number;
};

/**
 * Session-scoped `/input` receipt family, keyed by the numeric submission id as a string. Kept
 * after the pending disappears and after the submission settles (§2.4).
 */
export type PendingInputReceipt = {
  /** Resolved pending id, or `null` for a message injected without a target. */
  pendingId: string | null;
  kind: InputKind;
  /** Pending kind at decision time (lets a replay/conflict check validate kind before 409). */
  pendingKind?: PendingInputKind;
  idempotencyKey: string;
  digest: string;
  inputId: string;
  outcome: "accepted";
  at: number;
  /** Present for `kind:"message"` injections without a target (queue semantics, v2 §6). */
  message?: {
    mode: InputMessageMode;
    /** The pi-durable submission admitted for the injected message. */
    submissionId: number;
  };
  /** Public additive 202 field when the injected message got its own trackable submission. */
  createdSubmissionId?: number;
};

/** v2 §6 default when `payload.mode` is omitted. */
export const DEFAULT_MESSAGE_MODE: InputMessageMode = "followUp";

/** Deterministic `/input` id for a message injected without a target; unique per submission/key. */
export function messageInputId(submissionId: number, idempotencyKey: string): string {
  const hash = createHash("sha256")
    .update(`${submissionId}\u0000${idempotencyKey}`)
    .digest("hex")
    .slice(0, 24);
  return `msg_${hash}`;
}

type PendingReceiptDoc = {
  receipts: { [key: string]: PendingInputReceipt };
};

export const PendingInputReceiptDoc = defineDocFamily<PendingReceiptDoc, null>({
  kind: "vela.pending-input-receipt",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ receipts: {} }),
  checkpointWhen: () => true,
});

/**
 * Approval policy convention shared with the 4.2/4.2b TCK:
 * `VELA_APPROVAL_TOOLS` is a comma-separated list of tool names (trimmed; empty/unset = none need
 * approval). A configured tool parks in `beforeTool` until `/input` approve/reject/error arrives.
 */
export function parseApprovalTools(value: string | undefined): string[] {
  if (value === undefined) return [];
  return value.split(",").map((name) => name.trim()).filter((name) => name.length > 0);
}

/**
 * Unified durable-pending switch shared with the OpenAI Agents adapter (4.2/4.2b):
 * `VELA_DURABLE_PENDING` defaults to OFF until the control-plane wait state machine lands (4.3/4.4b–d).
 * Enabled (`1`/`true`/`yes`/`on`) registers park tools, the approval gate and `/input` and declares
 * the pending capabilities; disabled/unset keeps v1 behaviour and omits them. Unrecognized values
 * fail startup instead of silently changing the rollout state.
 */
export function parseDurablePending(value: string | undefined): boolean {
  if (value === undefined) return false;
  const normalized = value.trim().toLowerCase();
  if (normalized === "") return false;
  if (["0", "false", "no", "off"].includes(normalized)) return false;
  if (["1", "true", "yes", "on"].includes(normalized)) return true;
  throw new Error(
    `VELA_DURABLE_PENDING must be 1/true/yes/on or 0/false/no/off (got ${JSON.stringify(value)})`,
  );
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function toProtocolObject(value: unknown): ProtocolObject {
  if (!isPlainObject(value)) return {};
  return JSON.parse(JSON.stringify(value)) as ProtocolObject;
}

function boundedSummary(text: string): string {
  const chars = Array.from(text);
  return chars.length <= PENDING_SUMMARY_MAX_CHARS ? text : chars.slice(0, PENDING_SUMMARY_MAX_CHARS).join("");
}

function utf8Bytes(value: unknown): number {
  return Buffer.byteLength(JSON.stringify(value ?? {}), "utf8");
}

export function errorResult(code: string, message: string): ToolExecutionResult {
  return {
    isError: true,
    output: [{ type: "text", text: `${code}: ${message}` }],
    diagnostics: [{ severity: "error", code, message }],
  };
}

/** The submission that owns the current run (its first input), or null while no run is live. */
export function ownerFromLive(
  live: Readonly<{ run?: { inputs?: readonly number[] } }> | undefined,
): number | null {
  const inputs = live?.run?.inputs;
  if (!Array.isArray(inputs) || inputs.length === 0) return null;
  const first = Number(inputs[0]);
  return Number.isSafeInteger(first) ? first : null;
}

async function readApprovalArgsFromTranscript(
  harness: Harness,
  conversationId: number,
  assistantEntry: unknown,
  callId: unknown,
  context: Context,
): Promise<Pick<PendingMeta, "callId" | "name" | "arguments"> | undefined> {
  if (typeof assistantEntry !== "number" || typeof callId !== "string") return undefined;
  try {
    const conversation = await harness.conversation(conversationId as never, context);
    if (!conversation) return undefined;
    const page = await conversation.entries(
      { minEntryId: assistantEntry as never, maxEntryId: assistantEntry as never, order: "ascending" },
      1,
      undefined,
      context,
    );
    const message = page.items[0]?.model?.[0] as { content?: unknown } | undefined;
    if (!Array.isArray(message?.content)) return undefined;
    for (const item of message.content) {
      const call = item as { type?: unknown; id?: unknown; name?: unknown; arguments?: unknown };
      if (call.type === "toolCall" && call.id === callId && typeof call.name === "string") {
        return { callId, name: call.name, arguments: toProtocolObject(call.arguments) };
      }
    }
  } catch {
    // Best effort fallback only; the gate stores the metadata durably before parking.
  }
  return undefined;
}

/** Resolve the original tool name of a model/nested tool task (for resolved-pending tombstones). */
export async function taskToolCallName(
  harness: Harness,
  record: Pick<TaskRecord<JsonValue, JsonValue, unknown>, "input" | "conversationId">,
  context: Context,
): Promise<string | undefined> {
  const input = record.input;
  if (isPlainObject(input) && input.kind === "nested" && isPlainObject(input.call)
    && typeof input.call.name === "string") {
    return input.call.name;
  }
  const assistantEntry = assistantEntryFromTaskInput(input);
  const callId = callIdFromTaskInput(input);
  if (typeof assistantEntry !== "number" || callId === null) return undefined;
  try {
    const conversation = await harness.conversation(record.conversationId as never, context);
    if (!conversation) return undefined;
    const page = await conversation.entries(
      { minEntryId: assistantEntry as never, maxEntryId: assistantEntry as never, order: "ascending" },
      1,
      undefined,
      context,
    );
    const message = page.items[0]?.model?.[0] as { content?: unknown } | undefined;
    if (!Array.isArray(message?.content)) return undefined;
    for (const item of message.content) {
      const call = item as { type?: unknown; id?: unknown; name?: unknown };
      if (call.type === "toolCall" && call.id === callId && typeof call.name === "string") {
        return call.name;
      }
    }
  } catch {
    // Best effort tombstone lookup.
  }
  return undefined;
}

export interface DerivedPendingInput {
  pending: PendingInput;
  taskId: number;
  signalKey: typeof PENDING_SIGNAL_KEY_APPROVAL | typeof PENDING_SIGNAL_KEY_RESOLUTION |
    typeof PENDING_SIGNAL_KEY_RECOVERY | typeof PENDING_SIGNAL_KEY_HOOK;
  pendingKind: PendingInputKind;
  argumentsLocked?: boolean;
}

function approvalKind(kind: PendingInputKind): boolean {
  return kind === "approval" || kind === "tool_approval";
}

function pendingSignalKey(kind: PendingInputKind): DerivedPendingInput["signalKey"] {
  if (kind === "tool_recovery") return PENDING_SIGNAL_KEY_RECOVERY;
  if (kind === "approval") return PENDING_SIGNAL_KEY_HOOK;
  return kind === "tool_approval" ? PENDING_SIGNAL_KEY_APPROVAL : PENDING_SIGNAL_KEY_RESOLUTION;
}

function pendingIdForRecord(record: StoredTask, kind: PendingInputKind): string {
  if (kind === "approval") return `tc_hook:${record.id}`;
  if (kind === "tool_approval" && record.memos?.[HOOK_META_MEMO] !== undefined) return `tc_human:${record.id}`;
  const checkpoint = record.state.checkpoint;
  if (kind === "tool_recovery" && isPlainObject(checkpoint) && isPlainObject(checkpoint.checkpoint)) {
    return `tr_${checkpoint.checkpoint.callIdentity}`;
  }
  return `pi_${record.id}`;
}

type StoredTask = TaskRecord<JsonValue, JsonValue, JsonValue>;

export function callIdFromTaskInput(input: unknown): string | null {
  if (!isPlainObject(input)) return null;
  if (typeof input.callId === "string") return input.callId;
  if (input.kind === "nested" && isPlainObject(input.call) && typeof input.call.id === "string") {
    return input.call.id;
  }
  return null;
}

function assistantEntryFromTaskInput(input: unknown): number | undefined {
  if (!isPlainObject(input)) return undefined;
  if (input.kind === "model" && typeof input.assistant === "number") return input.assistant;
  return undefined;
}

function pendingKindForRecord(record: StoredTask): PendingInputKind | undefined {
  const state = record.state;
  if (state.status !== "sleeping" && state.status !== "running" && state.status !== "pending") return undefined;
  if (!("checkpoint" in state) || !isPlainObject(state.checkpoint)) return undefined;
  const checkpoint = state.checkpoint;
  if (checkpoint.phase === "call") {
    if (isPlainObject(record.memos?.[PENDING_META_MEMO])) return "tool_approval";
    if (isPlainObject(record.memos?.[HOOK_META_MEMO])) return "approval";
  }
  if (checkpoint.phase === "parked") {
    const inner = checkpoint.checkpoint;
    if (!isPlainObject(inner) || inner.phase !== "parked") return undefined;
    if (inner.kind === "tool_recovery" && typeof inner.callIdentity === "string" && inner.callIdentity !== "") {
      return inner.kind;
    }
    if (inner.kind === "subagent_call" || inner.kind === "event" || inner.kind === "clarification") {
      return inner.kind;
    }
  }
  return undefined;
}

function pendingOwnerForRecord(record: StoredTask, kind: PendingInputKind, liveOwner: number | null): number | null {
  if (approvalKind(kind)) {
    const meta = record.memos?.[HOOK_META_MEMO] ?? record.memos?.[PENDING_META_MEMO];
    return isPlainObject(meta) && typeof meta.owner === "number" ? meta.owner : liveOwner;
  }
  const checkpoint = record.state.checkpoint;
  const inner = isPlainObject(checkpoint) ? checkpoint.checkpoint : undefined;
  return isPlainObject(inner) && typeof inner.submissionId === "number" ? inner.submissionId : liveOwner;
}

/** Whether a task record is one of the durable Vela pending kinds (used by prepare-sleep/snapshot). */
export function isVelaPendingRecord(record: StoredTask): boolean {
  return pendingKindForRecord(record) !== undefined;
}

async function pendingFromRecord(
  harness: Harness,
  record: StoredTask,
  pendingKind: PendingInputKind,
  context: Context,
): Promise<PendingInput | undefined> {
  const checkpoint = "checkpoint" in record.state && isPlainObject(record.state.checkpoint)
    ? record.state.checkpoint as Record<string, unknown>
    : {};
  const base = {
    id: pendingIdForRecord(record, pendingKind),
    kind: pendingKind,
    createdAt: typeof record.startedAt === "number" ? record.startedAt : 0,
    expiresAt: null as number | null,
  };
  if (approvalKind(pendingKind)) {
    const rawMeta = record.memos?.[pendingKind === "approval" ? HOOK_META_MEMO : PENDING_META_MEMO];
    const meta = isPlainObject(rawMeta) ? rawMeta as Partial<PendingMeta> & Record<string, unknown> : undefined;
    const input = record.input;
    let callId = typeof meta?.callId === "string" ? meta.callId : callIdFromTaskInput(input);
    let name = typeof meta?.name === "string" ? meta.name : undefined;
    let args = isPlainObject(meta?.arguments) ? toProtocolObject(meta.arguments) : undefined;
    if (name === undefined || args === undefined || callId === null) {
      const fallback = await readApprovalArgsFromTranscript(
        harness,
        record.conversationId,
        assistantEntryFromTaskInput(input),
        callId,
        context,
      );
      if (fallback) {
        callId ??= fallback.callId;
        name ??= fallback.name;
        args ??= fallback.arguments;
      }
    }
    if (name === undefined) return undefined;
    const createdAt = typeof meta?.createdAt === "number" ? meta.createdAt : base.createdAt;
    return {
      ...base,
      callId: callId ?? null,
      name,
      arguments: args ?? {},
      summary: boundedSummary(`approval required for ${name}`),
      createdAt,
    };
  }
  const inner = isPlainObject(checkpoint.checkpoint) ? checkpoint.checkpoint as Record<string, unknown> : {};
  if (pendingKind === "tool_recovery") {
    if (typeof inner.name !== "string" || typeof inner.callId !== "string") {
      return undefined;
    }
    return {
      ...base, callId: inner.callId, name: inner.name, arguments: toProtocolObject(inner.arguments),
      createdAt: typeof inner.createdAt === "number" ? inner.createdAt : base.createdAt,
      summary: boundedSummary(`${inner.name} may not have started or may have partially run and requires manual resolution`),
    };
  }
  let args = isPlainObject(checkpoint.arguments) ? toProtocolObject(checkpoint.arguments) : {};
  if (pendingKind === "subagent_call") {
    const checked = normalizeCallAgentArguments(args);
    if (checked.normalizedArguments !== undefined) args = checked.normalizedArguments;
  }
  const input = record.input;
  const callId = callIdFromTaskInput(input);
  const name = pendingKind === "subagent_call"
    ? CALL_AGENT_TOOL_NAME
    : pendingKind === "event"
      ? WAIT_FOR_EVENT_TOOL_NAME
      : typeof inner.name === "string" && inner.name !== "" ? inner.name : "clarification";
  const createdAt = typeof inner.createdAt === "number" ? inner.createdAt : base.createdAt;
  let summary = name;
  if (pendingKind === "subagent_call" && typeof args.agent === "string") summary = `call agent ${args.agent}`;
  else if (pendingKind === "event" && args.source === "webhook" && typeof args.key === "string") {
    summary = `wait for event ${args.key}`;
  } else if (pendingKind === "event" && args.source === "timer" && typeof args.at === "number") {
    summary = `wait until ${args.at}`;
  } else if (pendingKind === "clarification") {
    const question = typeof args.question === "string" ? args.question : typeof args.text === "string" ? args.text : "";
    summary = question === "" ? "clarification requested" : question;
  }
  const rawReservation = record.memos?.[BUDGET_RESERVATION_MEMO];
  const budgetReservation = isPlainObject(rawReservation) ? toProtocolObject(rawReservation) : undefined;
  return {
    ...base,
    callId,
    name,
    arguments: args,
    summary: boundedSummary(summary),
    createdAt,
    ...(budgetReservation === undefined ? {} : { budgetReservation }),
  };
}

type PendingCacheEntry = {
  key: string;
  value?: DerivedPendingInput[];
  promise?: Promise<DerivedPendingInput[]>;
};

const pendingCache = new WeakMap<Harness, Map<number, PendingCacheEntry>>();

function cacheFor(harness: Harness): Map<number, PendingCacheEntry> {
  let entries = pendingCache.get(harness);
  if (!entries) {
    entries = new Map();
    pendingCache.set(harness, entries);
  }
  return entries;
}

/** Durable per-submission tombstones for pending inputs resolved without an HTTP receipt. */
export const PendingTombstoneDoc = defineDocFamily<{ entries: Record<string, PendingInputKind> }, null>({
  kind: "vela.pending-tombstone",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ entries: {} }),
  checkpointWhen: () => true,
});

const ExpiredNestedTasksDoc = defineDoc<{ ids: number[] }>({
  kind: "vela.expired-nested-tasks",
  version: 1,
  scope: "task",
  initial: () => ({ ids: [] }),
  checkpointWhen: () => true,
});

/** Settle the pending children of an ending tool before Pi abandons its owned work. */
export async function expireNestedPendingInputs(
  api: ToolExecutionApi, context: Context, message = "parent tool timed out",
): Promise<void> {
  const live = await api.snapshot(LiveDoc, api.conversationId, context);
  const liveOwner = ownerFromLive(live);
  const parents = new Map(live?.nestedTools?.map((slot) => [slot.taskId, slot.parentTaskId]));
  const descendants: { id: TaskId; depth: number }[] = [];
  for (const id of parents.keys()) {
    let depth = 1;
    for (let parent = parents.get(id); parent !== undefined; parent = parents.get(parent)) {
      if (parent === api.taskId) {
        descendants.push({ id, depth });
        break;
      }
      depth += 1;
    }
  }
  const expired = await api.snapshot(ExpiredNestedTasksDoc, api.taskId, context);
  await Promise.all((expired?.ids ?? []).map((id) => api.waitForTask(id as TaskId, context)));
  // A woken child can finish and abandon work it owns. Resolve those deeper waits first.
  for (const { id } of descendants.sort((a, b) => b.depth - a.depth)) {
    const delivered = await api.commit(async (tx) => {
      const record = await tx.task(id);
      if (!record) return;
      const kind = pendingKindForRecord(record);
      if (kind === undefined) return;
      const owner = pendingOwnerForRecord(record, kind, liveOwner);
      const target = pendingIdForRecord(record, kind);
      const signal = await tx.signal(id, PendingInputSignal, pendingSignalKey(kind), {
        kind: "error",
        idempotencyKey: `expired_${target}`,
        payload: { code: "expired", message },
      });
      // An external input can win the signal slot with its own durable receipt.
      if (signal !== "delivered") return;
      if (owner !== null) {
        const tombstones = await tx.doc(PendingTombstoneDoc, String(owner), null);
        tombstones.entries[target] = kind;
      }
      const expired = await tx.doc(ExpiredNestedTasksDoc, api.taskId);
      expired.ids.push(id);
      return { owner };
    }, context);
    if (!delivered) continue;
    if (delivered.owner === null) {
      console.warn(JSON.stringify({
        event: "nested_pending_expired_without_owner",
        conversationId: api.conversationId, parentTaskId: api.taskId, taskId: id,
      }));
    }
    await api.waitForTask(id, context);
  }
}

export async function recordPendingTombstones(
  harness: Harness,
  submissionId: number,
  entries: readonly DerivedPendingInput[],
  context: Context,
): Promise<void> {
  if (entries.length === 0) return;
  await harness.commit(async (tx) => {
    const doc = await tx.doc(PendingTombstoneDoc, String(submissionId), null);
    for (const entry of entries) doc.entries[entry.pending.id] = entry.pendingKind;
  }, context);
}

export async function pendingTombstoneKind(
  harness: Harness,
  submissionId: number,
  target: string,
  context: Context,
): Promise<PendingInputKind | undefined> {
  const doc = await harness.snapshot(PendingTombstoneDoc, String(submissionId), context);
  const kind = doc?.entries?.[target];
  return typeof kind === "string" ? kind : undefined;
}

/** Drop the short-lived derived-pending cache for one submission (called after `/input` commits). */
export function invalidatePendingInputs(harness: Harness, submissionId: number): void {
  pendingCache.get(harness)?.delete(submissionId);
}


/**
 * Derive the authoritative unresolved `pendingInputs` of one submission from durable task state.
 * Only the submission recorded as owner sees a pending (follow-up submissions merged into the same
 * run do not expose it). Pending ids with a stored receipt or tombstone are already resolved.
 *
 * Concurrent callers share one in-flight derivation, and repeated calls with unchanged live doc +
 * receipt docs reuse the cached result instead of rescanning tasks (`h.inspect()`).
 */
export function derivePendingInputs(
  harness: Harness,
  submissionId: number,
  conversationId: number,
  context: Context,
): Promise<DerivedPendingInput[]> {
  const entries = cacheFor(harness);
  return (async () => {
    const receiptsDoc = await harness.snapshot(PendingInputReceiptDoc, String(submissionId), context);
    const tombstones = await harness.snapshot(PendingTombstoneDoc, String(submissionId), context);
    const live = await harness.snapshot(LiveDoc, conversationId as never, context);
    // Hash the documents instead of retaining full live snapshots as cache keys (streaming
    // agents can produce large LiveDoc JSON on every frame).
    const key = createHash("sha256")
      .update(JSON.stringify(live ?? null))
      .update("|")
      .update(JSON.stringify(receiptsDoc ?? null))
      .update("|")
      .update(JSON.stringify(tombstones ?? null))
      .digest("hex");
    const cached = entries.get(submissionId);
    if (cached && cached.key === key) {
      if (cached.promise) return cached.promise;
      return cached.value ?? [];
    }
    const promise = (async (): Promise<DerivedPendingInput[]> => {
      const liveOwner = ownerFromLive(live);
      const resolved = new Set(Object.keys(tombstones?.entries ?? {}));
      for (const receipt of Object.values(receiptsDoc?.receipts ?? {})) {
        if (typeof receipt?.pendingId === "string") resolved.add(receipt.pendingId);
      }
      const inspection = await harness.inspect(context);
      const out: DerivedPendingInput[] = [];
      for (const item of inspection.tasks) {
        const record = item.record;
        if (record.kind !== ToolTask.definition.name) continue;
        if (record.conversationId !== conversationId) continue;
        const pendingKind = pendingKindForRecord(record);
        if (pendingKind === undefined || pendingOwnerForRecord(record, pendingKind, liveOwner) !== submissionId) continue;
        const pending = await pendingFromRecord(harness, record, pendingKind, context);
        if (!pending || resolved.has(pending.id)) continue;
        out.push({
          pending,
          taskId: record.id,
          signalKey: pendingSignalKey(pendingKind),
          ...(approvalKind(pendingKind) && record.memos?.[HOOK_META_MEMO] !== undefined
            ? { argumentsLocked: true } : {}),
          pendingKind,
        });
      }
      out.sort((a, b) => a.taskId - b.taskId);
      return out;
    })();
    const entry: PendingCacheEntry = { key, promise };
    if (!entries.has(submissionId) && entries.size >= 512) {
      const oldest = entries.keys().next().value;
      if (oldest !== undefined) entries.delete(oldest);
    }
    entries.set(submissionId, entry);
    try {
      const value = await promise;
      const current = entries.get(submissionId);
      if (current === entry) entries.set(submissionId, { key, value });
      return value;
    } catch (error) {
      if (entries.get(submissionId) === entry) entries.delete(submissionId);
      throw error;
    }
  })();
}

/** Whether a pending kind accepts an `/input` kind (§2.4 / §4.1 mapping). */
export function acceptsInputKind(pendingKind: PendingInputKind, inputKind: InputKind): boolean {
  if (approvalKind(pendingKind) || pendingKind === "tool_recovery") {
    return inputKind === "approve" || inputKind === "reject" || inputKind === "error";
  }
  if (pendingKind === "subagent_call" || pendingKind === "event") {
    return inputKind === "result" || inputKind === "error";
  }
  if (pendingKind === "clarification") return inputKind === "message";
  if (pendingKind === "custom") return inputKind === "custom";
  return false;
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  if (isPlainObject(value)) {
    const keys = Object.keys(value).sort();
    return `{${keys.map((key) => `${JSON.stringify(key)}:${stableJson(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

/** Digest of `(target, kind, payload)` used by `/input` receipts for replay vs conflict. */
export function pendingInputDigest(target: string | undefined, kind: string, payload: unknown): string {
  return createHash("sha256")
    .update(stableJson({ target: target ?? null, kind, payload }))
    .digest("hex");
}

export interface PendingExtensionOptions {
  approvalTools?: readonly string[];
  durablePending?: boolean;
}

const TOO_LARGE_MARKER = "arguments_too_large:";
const APPROVAL_REQUIRED_MARKER = "approval_required:";
const EXPIRED_MARKER = "approval error (expired):";

/** Pi keeps the approval snapshot and decision in the tool task's durable memo and signal. */
export async function beforeToolCallApproval(
  call: ToolHookCall, api: HookApi, owner: number, durablePending: boolean, context: Context,
) {
  const block = (code: string) => ({ block: TOOL_CALL_HOOK_BLOCK + code });
  if (!durablePending) return block("approval_required");
  const signal = await api.readSignal(PendingInputSignal, PENDING_SIGNAL_KEY_HOOK, context);
  const memo = await api.memo(HOOK_META_MEMO, context);
  if (signal !== undefined) {
    if (signal.kind === "value" && signal.value.kind === "approve" &&
        isPlainObject(memo) && isPlainObject(memo.arguments)) {
      return { arguments: memo.arguments as JsonObject };
    }
    return block("tool_denied");
  }
  const args = toProtocolObject(call.arguments);
  if (utf8Bytes(args) > pendingArgumentsMaxBytes("approval")) return block("arguments_too_large");
  if (memo === undefined) {
    const meta: PendingMeta = { owner, callId: call.id, name: call.name, arguments: args, createdAt: api.now() };
    await api.memo(HOOK_META_MEMO, copyJson(meta) as unknown as JsonObject, context);
  }
  return { sleep: { signals: [PendingInputSignal.key(PENDING_SIGNAL_KEY_HOOK)] } };
}

export async function toolRecoveryDecision(
  call: { callId: string; callIdentity: string; name: string; arguments: JsonValue; submissionId: number },
  api: ToolExecutionApi, context: Context,
): Promise<"approve" | ToolExecutionResult | ToolPark> {
  const limit = pendingArgumentsMaxBytes("tool_recovery");
  if (utf8Bytes(call.arguments) > limit) return errorResult("arguments_too_large", `${call.name} arguments exceed ${limit} bytes`);
  const signal = await api.readSignal(PendingInputSignal, PENDING_SIGNAL_KEY_RECOVERY, context);
  if (signal?.kind === "expired") return errorResult("expired", "pending input expired");
  if (signal?.kind === "value") {
    const { kind, payload } = signal.value;
    const data = isPlainObject(payload) ? payload : {};
    if (kind === "approve" && !Object.hasOwn(data, "arguments")) return "approve";
    if (kind === "reject") return errorResult("rejected", typeof data.reason === "string" ? data.reason : "recovery rejected");
    if (kind === "error") return errorResult(String(data.code ?? "error"), String(data.message ?? ""));
    return errorResult("invalid_input", "invalid tool recovery decision");
  }
  const checkpoint = isPlainObject(api.checkpoint) ? api.checkpoint : {};
  return {
    kind: "sleep", signals: [PendingInputSignal.key(PENDING_SIGNAL_KEY_RECOVERY)],
    checkpoint: { ...call, phase: "parked", kind: "tool_recovery",
      createdAt: typeof checkpoint.createdAt === "number" ? checkpoint.createdAt : api.now() },
  };
}

async function parkForResolution(
  args: unknown,
  api: ToolExecutionApi,
  context: Context,
  pendingKind: "subagent_call" | "event",
): Promise<ToolExecutionResult | ToolPark> {
  let effectiveArgs = args;
  if (pendingKind === "subagent_call") {
    const checked = normalizeCallAgentArguments(args);
    if (checked.error !== undefined) {
      return errorResult("invalid_artifacts", checked.error);
    }
    if (checked.normalizedArguments !== undefined) {
      effectiveArgs = checked.normalizedArguments;
    }
  }
  const limit = pendingArgumentsMaxBytes(pendingKind);
  if (utf8Bytes(effectiveArgs) > limit) {
    return errorResult(
      "arguments_too_large",
      `${pendingKind === "subagent_call" ? CALL_AGENT_TOOL_NAME : WAIT_FOR_EVENT_TOOL_NAME} arguments exceed ${limit} bytes`,
    );
  }
  const signalState = await api.readSignal(PendingInputSignal, PENDING_SIGNAL_KEY_RESOLUTION, context);
  if (signalState !== undefined) {
    if (signalState.kind === "expired") return errorResult("expired", "pending input expired");
    const value = signalState.value as PendingSignalValue;
    if (value.kind === "result") {
      const payload = isPlainObject(value.payload) ? value.payload : {};
      if (!Object.hasOwn(payload, "output")) {
        return errorResult("invalid_result", "result payload is missing output");
      }
      const checked = validateResultInputArtifacts(payload);
      if (checked.error !== undefined) {
        return errorResult("invalid_artifacts", checked.error);
      }
      return {
        output: [{ type: "text", text: renderResultOutputText(payload.output, checked.artifacts) }],
      };
    }
    if (value.kind === "error") {
      const payload = isPlainObject(value.payload) ? value.payload : {};
      const code = typeof payload.code === "string" && payload.code.length > 0 ? payload.code : "error";
      const message = typeof payload.message === "string" ? payload.message : "";
      return errorResult(code, message);
    }
    if (value.kind === "message") {
      const payload = isPlainObject(value.payload) ? value.payload : {};
      if (typeof payload.text !== "string") {
        return errorResult("invalid_message", "message payload is missing text");
      }
      return { output: [{ type: "text", text: payload.text }] };
    }
    return errorResult(
      "unsupported_input_kind",
      `pending ${pendingKind} does not accept input kind ${String(value.kind)}`,
    );
  }
  const previous = isPlainObject(api.checkpoint) ? api.checkpoint as Record<string, unknown> : undefined;
  const createdAt = typeof previous?.createdAt === "number"
    ? previous.createdAt
    : api.now();
  const owner = previous && (typeof previous.submissionId === "number" || previous.submissionId === null)
    ? previous.submissionId
    : ownerFromLive(await api.snapshot(LiveDoc, api.conversationId, context));
  return {
    kind: "sleep",
    signals: [PendingInputSignal.key(PENDING_SIGNAL_KEY_RESOLUTION)],
    checkpoint: {
      phase: "parked",
      kind: pendingKind,
      submissionId: owner,
      createdAt,
    },
  };
}

function createCallAgentTool(): ToolRegistration {
  return defineTool({
    name: CALL_AGENT_TOOL_NAME,
    description: "Request another agent to perform a task. The call waits for an external result.",
    parameters: CALL_AGENT_PARAMETERS as unknown as object,
    replay: "safe",
    execute: async (args: unknown, api: ToolExecutionApi, context: Context) =>
      parkForResolution(args, api, context, "subagent_call"),
  } as unknown as ToolRegistration);
}

function createWaitForEventTool(): ToolRegistration {
  return defineTool({
    name: WAIT_FOR_EVENT_TOOL_NAME,
    description: "Wait for an external webhook event or timer before continuing.",
    parameters: WAIT_FOR_EVENT_PARAMETERS as unknown as object,
    replay: "safe",
    execute: async (args: unknown, api: ToolExecutionApi, context: Context) =>
      parkForResolution(args, api, context, "event"),
  } as unknown as ToolRegistration);
}

/**
 * The `vela.pending` extension: approval `beforeTool` gates plus optional neutral park tools.
 * Installed in both registries; tool schemas are canonicalized by the caller's install wrapper.
 */
export function createPendingExtension(options: PendingExtensionOptions = {}): Extension {
  const approvalTools = new Set(options.approvalTools ?? []);
  const durablePending = options.durablePending === true;
  const tools: ToolRegistration[] = durablePending
    ? [createCallAgentTool(), createWaitForEventTool()]
    : [];
  if (approvalTools.size === 0) {
    return defineExtension({ name: "vela.pending", tools, hooks: [] });
  }
  const approvalRequiredMessage = (name: string) =>
    `approval required for ${name}, but durable pending is not enabled`;
  const hooks = durablePending ? [hook(ToolTask, {
    beforeTool: async (call: ToolHookCall, api: HookApi, context: Context) => {
      if (!approvalTools.has(call.name)) return undefined;
      const args = toProtocolObject(call.arguments);
      const limit = pendingArgumentsMaxBytes("tool_approval");
      if (utf8Bytes(args) > limit) {
        return { block: `${TOO_LARGE_MARKER} arguments for ${call.name} exceed ${limit} bytes` };
      }
      const signalState = await api.readSignal(PendingInputSignal, PENDING_SIGNAL_KEY_APPROVAL, context);
      if (signalState !== undefined) {
        if (signalState.kind === "expired") return { block: `${EXPIRED_MARKER} pending input expired` };
        const value = signalState.value as PendingSignalValue;
        if (value.kind === "approve") {
          const payload = isPlainObject(value.payload) ? value.payload : {};
          const modified = payload.arguments;
          if (isPlainObject(modified)) return { arguments: toProtocolObject(modified) as JsonObject };
          return undefined;
        }
        if (value.kind === "reject") {
          const payload = isPlainObject(value.payload) ? value.payload : {};
          const reason = typeof payload.reason === "string" && payload.reason.length > 0
            ? payload.reason
            : "rejected";
          return { block: `approval rejected: ${reason}` };
        }
        if (value.kind === "error") {
          const payload = isPlainObject(value.payload) ? value.payload : {};
          const code = typeof payload.code === "string" ? payload.code : "error";
          const message = typeof payload.message === "string" ? payload.message : "";
          if (code === "expired") return { block: `${EXPIRED_MARKER} ${message || "pending input expired"}` };
          return { block: `approval error (${code})${message === "" ? "" : `: ${message}`}` };
        }
        return { block: `unsupported approval input: ${String(value.kind)}` };
      }
      const live = await api.snapshot(LiveDoc, api.conversationId, context);
      const existing = await api.memo(PENDING_META_MEMO, context);
      if (existing === undefined) {
        const meta: PendingMeta = {
          owner: ownerFromLive(live),
          callId: call.id,
          name: call.name,
          arguments: args,
          createdAt: api.now(),
        };
        await api.memo(
          PENDING_META_MEMO,
          copyJson(meta, { omitUndefinedProperties: true }) as unknown as JsonObject,
          context,
        );
      }
      return { sleep: { signals: [PendingInputSignal.key(PENDING_SIGNAL_KEY_APPROVAL)] } };
    },
    afterTool: (call: ToolHookCall, result: ToolExecutionResult, _api: HookApi) => {
      if (!approvalTools.has(call.name)) return undefined;
      const diagnostics = result.diagnostics ?? [];
      const expired = diagnostics.find((diagnostic) =>
        diagnostic.code === "blocked" && diagnostic.message.includes(EXPIRED_MARKER));
      if (expired) {
        const message = expired.message.slice(expired.message.indexOf(EXPIRED_MARKER) + EXPIRED_MARKER.length).trim();
        return {
          ...errorResult("expired", message),
          output: [{ type: "text", text: `${EXPIRED_MARKER} ${message}` }],
        };
      }
      const index = diagnostics.findIndex((diagnostic) =>
        diagnostic.code === "blocked"
        && typeof diagnostic.message === "string"
        && diagnostic.message.includes(TOO_LARGE_MARKER));
      if (index < 0) return undefined;
      const message = diagnostics[index]!.message;
      const detail = message.slice(message.indexOf(TOO_LARGE_MARKER) + TOO_LARGE_MARKER.length).trim();
      return {
        ...result,
        isError: true,
        output: [{ type: "text", text: `${TOO_LARGE_MARKER} ${detail}`.trim() }],
        diagnostics: diagnostics.map((diagnostic, at) => at === index
          ? { severity: "error", code: "arguments_too_large", message: detail }
          : diagnostic),
      };
    },
  })] : [hook(ToolTask, {
    // §2.7 fail-closed while durable pending is off and approvals are undeclared: the tool never
    // executes and the model gets the same error result as the OpenAI Agents adapter (#67).
    beforeTool: (call: ToolHookCall) => {
      if (!approvalTools.has(call.name)) return undefined;
      return { block: `${APPROVAL_REQUIRED_MARKER}${approvalRequiredMessage(call.name)}` };
    },
    afterTool: (call: ToolHookCall, result: ToolExecutionResult, _api: HookApi) => {
      if (!approvalTools.has(call.name)) return undefined;
      const diagnostics = result.diagnostics ?? [];
      const index = diagnostics.findIndex((diagnostic) =>
        diagnostic.code === "blocked"
        && typeof diagnostic.message === "string"
        && diagnostic.message.includes(APPROVAL_REQUIRED_MARKER));
      if (index < 0) return undefined;
      const message = approvalRequiredMessage(call.name);
      const text = JSON.stringify({ error: { code: "approval_required", message } });
      return {
        ...result,
        isError: true,
        output: [{ type: "text", text }],
        diagnostics: diagnostics.map((diagnostic, at) => at === index
          ? { severity: "error", code: "approval_required", message }
          : diagnostic),
      };
    },
  })];
  return defineExtension({ name: "vela.pending", tools, hooks });
}
