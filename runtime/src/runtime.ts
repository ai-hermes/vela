import { BACKGROUND_CONTEXT as ctx, type Context } from "@earendil-works/chord/context";
import {
  AgentDoc, AssistantEntry, ConversationBusy, Harness, InboxDoc, LiveDoc, ROOT_CONVERSATION_ID, defineDocFamily,
  type Conversation, type ConversationId, type Cursor, type DocumentWatch, type EntryRecord, type EnvTarget,
  type EntryId, type LiveState, type Registry, type Submission, type SubmissionId, type TaskId, type ToolSlot,
} from "@earendil-works/pi-durable";
import type { ExecutionEnv } from "@earendil-works/pi-durable/env";
import { NodeExecutionEnv } from "@earendil-works/pi-durable/env/node";
import { createModels, type MutableModels } from "@earendil-works/pi-ai/models";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { createNodePgDriver, createPgSchema, createStoragePoolFromDriver, type PostgresStoragePool } from "pi-durable-pg";
import type { PoolConfig } from "pg";
import { workspaceRoot } from "./config.js";
import { sanitizedShellEnv } from "./safe-env.js";
import {
  assertModelCredentials, availableModels, DETERMINISTIC_PROVIDER, installConfiguredProviders,
  isAvailableModel, selectedModel, toModelRef, type ModelSelection,
} from "./llm.js";
import { deterministicDependencies, type EventSink, type Hold } from "./deterministic.js";
import { createProductionRegistry } from "./tools.js";
import {
  createMcpExtension,
  loadMcpTools,
  MCP_DEFAULT_TIMEOUT_MS,
  normalizeMcpToolSegment,
  type McpServerConfig,
} from "./mcp.js";
import {
  DEFAULT_AGGREGATE_ID,
  MODEL_SELECTION_ERROR_UNAVAILABLE,
  isValidAggregateId,
  validateConfigRef,
  validateModelRef,
  validateRunBudgetPricing,
  validateSubmissionIdentity,
  type ModelRef,
  type CancelRequest,
  type CancelState,
  type InputRequest,
  type MessageInputPayload,
  type PendingInput,
  type PendingInputKind,
  type ProtocolJson,
  type ProtocolObject,
  type RunUsage,
  type SubmissionIdentityFields,
  type ToolCallDiagnostic,
  type ToolCallPage,
  type ToolCallRecord,
  type ToolCallKind,
  type AgentIdentity,
} from "./protocol.js";
import {
  acceptsInputKind,
  createPendingExtension,
  derivePendingInputs,
  invalidatePendingInputs,
  isVelaPendingRecord,
  ownerFromLive,
  pendingTombstoneKind,
  recordPendingTombstones,
  PendingInputReceiptDoc,
  PendingInputSignal,
  pendingInputDigest,
  type PendingSignalValue,
  DEFAULT_MESSAGE_MODE,
  messageInputId,
} from "./pending.js";
import { validateResultInputArtifacts } from "./artifacts.js";
import { ArtifactStore } from "./artifact-store.js";
import {
  artifactExpired, artifactRetentionDays, artifactTerminalAt, artifactTerminalObservedAt,
  scheduleArtifactRetention,
} from "./artifact-retention.js";
import {
  findPublishedArtifact,
  listPublishedArtifacts,
  publishedArtifactRef,
  type StoredArtifact,
} from "./artifact-publish.js";
import { canonicalizeExtensionToolSchemas } from "./tool-schema.js";
import { withPiToolContext } from "./adapters/pi-durable/tool-context.js";
import { SubmissionIdentityDoc } from "./adapters/pi-durable/submission-identity.js";
import {
  runConfig, SubmissionConfigDoc, submissionConfigExtension, type StoredSubmissionConfig,
} from "./adapters/pi-durable/submission-config.js";
import { createPiToolPolicyExtension, isPolicyRefusal } from "./adapters/pi-durable/tool-policy-extension.js";
import { snapshotToolPolicy } from "./adapters/pi-durable/tool-policy.js";
import { CONFIG_APPLICATION_VERSION, CONFIG_DIGEST, decodeConfig, loadConfigBytes } from "./submission-config.js";
import { SubmissionPricingDoc, type StoredSubmissionPricing } from "./adapters/pi-durable/submission-pricing.js";
import {
  ConversationModelDefaultDoc, SubmissionModelDoc, configureConversationModel, firstQueuedUserItem,
  installSubmissionModelExtension,
} from "./adapters/pi-durable/submission-model.js";
import { PiToolExecutions } from "./adapters/pi-durable/tool-executions.js";
import { PiToolAuditSource } from "./adapters/pi-durable/tool-audit-source.js";
import type { ToolAuditJournal } from "./tool-audit-journal.js";
import { parseToolCallPolicy, TOOL_CALL_POLICY_UNSUPPORTED } from "./tool-call-policy.js";
import { loadPricingSnapshot, type PricingTable } from "./run-budget-pricing.js";
import { parseRunBudgetConfig } from "./run-budget.js";
import { inspectPiRunBudget, PiRunBudget, type PiRunBudgetSnapshot } from "./pi-run-budget.js";
import { createPiRunBudgetExtension, wrapModelsWithRunBudget } from "./adapters/pi-durable/run-budget-extension.js";
import { assertRuntimeMigrations } from "./migrate.js";
import { hasToolRuntimeIdentity, type ToolRuntimeIdentity } from "./tool-context.js";
import {
  boundDiagnostics,
  boundProtocolJson,
  boundToolCallRecord,
  deriveCallIdentity,
  paginateByStartedAt,
  ToolCallDoc,
  ToolCallIndexDoc,
  type ToolCallIndexEntry,
} from "./tool-audit.js";

export class HttpError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

/** Factory for per-conversation execution environments; see {@link createExecutionEnvironments}. */
export type ExecutionEnvironmentFactory = {
  get(target: EnvTarget): Promise<ExecutionEnv>;
  cleanup(context: Context): Promise<void>;
};

/**
 * One `NodeExecutionEnv` per conversation, rooted at `<root>/<conversationId>` (`root` defaults to
 * `workspaceRoot()`, i.e. `$VELA_WORKSPACE_ROOT` or `$HOME/workspace`). Conversation directories
 * are created on first use (recursively, so the root too) and environments are cached by
 * `conversationId` so concurrent and repeated calls share one instance. `cleanup` kills child
 * processes any environment still runs; it is best-effort and never fails the caller.
 */
export function createExecutionEnvironments(root: string = workspaceRoot()): ExecutionEnvironmentFactory {
  const environments = new Map<string, Promise<NodeExecutionEnv>>();
  const ensure = (conversationId: ConversationId): Promise<NodeExecutionEnv> => {
    const key = String(conversationId);
    let pending = environments.get(key);
    if (!pending) {
      pending = (async () => {
        const cwd = join(root, key);
        await mkdir(cwd, { recursive: true });
        return new NodeExecutionEnv({
          cwd,
          shellPath: process.env.SHELL || "/bin/bash",
          // Never hand the host environment to a shell: secrets (`VELA_API_TOKEN`,
          // `VELA_LLM_API_KEY`, `VELA_DATABASE_URL`, `VELA_PG_CA_PEM`, ...) must not be readable
          // with `env`. The `coding-tools` extension additionally forces `inheritEnv: false`, so
          // this list is the environment even though pi-durable merges `process.env` when a shell
          // call leaves inheritance on.
          shellEnv: sanitizedShellEnv(),
        });
      })();
      // Never cache a failed initialization; the next call retries.
      pending.catch(() => environments.delete(key));
      environments.set(key, pending);
    }
    return pending;
  };
  return {
    get: (target) => ensure(target.conversationId),
    async cleanup(context) {
      const pending = [...environments.values()];
      environments.clear();
      await Promise.allSettled(pending.map(async (entry) => {
        try { await (await entry).cleanup(context); } catch { /* best effort */ }
      }));
    },
  };
}

/** Budgets for the additive `progress` fields; large live details must not force a full copy. */
const PROGRESS_ARGUMENTS_BYTES = 4 * 1024;
const PROGRESS_DETAILS_BYTES = 8 * 1024;

export interface ProgressTool {
  callId: string;
  name: string;
  kind?: ToolCallKind;
  parentCallId?: string | null;
  agent?: AgentIdentity;
  status: ToolSlot["status"] | "error";
  isError?: true;
  output?: string;
  droppedBytes?: number;
  droppedLines?: number;
  elapsedMs?: number;
  /** Model-issued arguments, mapped from the generation's tool calls by call id; bounded. */
  arguments?: ProtocolObject;
  /** The last running details; bounded, opaque. */
  details?: ProtocolJson;
  /** Diagnostics recorded through the tool api; bounded. */
  diagnostics?: ToolCallDiagnostic[];
}

export interface ProgressSnapshot {
  seq: number;
  submissionId: number;
  state: "running" | "waiting" | "interrupted";
  thinking: string;
  text: string;
  tools: ProgressTool[];
  pendingInputs?: PendingInput[];
  updatedAt: string;
}

export interface ElapsedEntry {
  startedAt: number;
  finishedAt?: number;
}

export type ElapsedTracker = Map<string, ElapsedEntry>;

/**
 * Live state of one submission, shared by progress snapshots and `GET /submissions/:id` (§4.1):
 * `waiting` when no live run owns this submission, otherwise `interrupted` when at least one
 * unresolved pending exists and no tool is executing, else `running`.
 */
export function liveSubmissionState(
  live: Readonly<LiveState> | undefined,
  submissionId: number,
  pendingCount: number,
): ProgressSnapshot["state"] {
  const running = Array.isArray(live?.run?.inputs)
    && live.run.inputs.some((input) => Number(input) === submissionId);
  if (!running) return "waiting";
  const slots = Array.isArray(live?.tools) ? live.tools : [];
  const executing = slots.some((slot) => slot.status === "running")
    || (Array.isArray(live?.nestedTools) && live.nestedTools.some((slot) => slot.status === "running"));
  return pendingCount > 0 && !executing ? "interrupted" : "running";
}

/**
 * Build one complete progress snapshot for `/submissions/:id/stream`. `elapsed` is the per-connection tracker:
 * first seen non-done records `startedAt`, first transition to done records `finishedAt`, and a call first seen done
 * has no elapsedMs. Waiting submissions never expose the active run's generation or tools.
 */
export function progressSnapshot(
  live: Readonly<LiveState> | undefined,
  submissionId: number,
  seq: number,
  elapsed: ElapsedTracker,
  now: number,
  pendingInputs: readonly PendingInput[] = [],
  reason?: string,
): ProgressSnapshot {
  const running = Array.isArray(live?.run?.inputs)
    && live.run.inputs.some((input) => Number(input) === submissionId);
  if (!running) {
    return {
      seq, submissionId, state: "waiting", thinking: "", text: "", tools: [],
      ...(reason === undefined ? {} : { reason }),
      updatedAt: new Date(now).toISOString(),
    };
  }

  let thinking = "";
  let text = "";
  // Model-issued arguments, by call id, from the in-flight assistant message.
  const generationArguments = new Map<string, ProtocolObject>();
  const message = live?.generation?.message as unknown as
    { content?: ReadonlyArray<Record<string, unknown>> } | undefined;
  if (Array.isArray(message?.content)) {
    for (const item of message.content) {
      if (!item || typeof item !== "object") continue;
      if (item.type === "thinking" && typeof item.thinking === "string") thinking += item.thinking;
      else if (item.type === "text" && typeof item.text === "string") text += item.text;
      else if (item.type === "toolCall" && typeof item.id === "string"
        && typeof item.arguments === "object" && item.arguments !== null && !Array.isArray(item.arguments)) {
        generationArguments.set(item.id, item.arguments as ProtocolObject);
      }
    }
  }

  const tools: ProgressTool[] = [];
  const slots = Array.isArray(live?.tools) ? live.tools : [];
  for (const slot of slots) {
    const entry: ProgressTool = {
      callId: slot.callId,
      name: slot.name,
      status: slot.status,
    };
    let seen = elapsed.get(slot.callId);
    if (slot.status === "done") {
      if (seen) {
        if (seen.finishedAt === undefined) seen.finishedAt = now;
      }
    } else if (!seen) {
      seen = { startedAt: now };
      elapsed.set(slot.callId, seen);
    }
    if (typeof slot.output === "string" && slot.output.length > 0) entry.output = slot.output;
    if (typeof slot.droppedBytes === "number") entry.droppedBytes = slot.droppedBytes;
    if (typeof slot.droppedLines === "number") entry.droppedLines = slot.droppedLines;
    if (seen) {
      const end = seen.finishedAt ?? now;
      entry.elapsedMs = Math.max(0, end - seen.startedAt);
    }
    const args = generationArguments.get(slot.callId);
    if (args !== undefined) entry.arguments = boundProtocolJson(args, PROGRESS_ARGUMENTS_BYTES).value as ProtocolObject;
    if (slot.details !== undefined) entry.details = boundProtocolJson(slot.details as ProtocolJson, PROGRESS_DETAILS_BYTES).value;
    if (Array.isArray(slot.diagnostics) && slot.diagnostics.length > 0) {
      const bounded = boundDiagnostics(slot.diagnostics);
      if (bounded.diagnostics.length > 0) entry.diagnostics = bounded.diagnostics;
    }
    tools.push(entry);
  }

  const state = liveSubmissionState(live, submissionId, pendingInputs.length);
  return {
    seq, submissionId, state, thinking, text, tools,
    ...(pendingInputs.length > 0 ? { pendingInputs: [...pendingInputs] } : {}),
    updatedAt: new Date(now).toISOString(),
  };
}

export interface ProgressListeners {
  onSnapshot(snapshot: ProgressSnapshot): void;
  onEnd(): void;
}

function budgetSnapshotState(snapshot: PiRunBudgetSnapshot | undefined): Record<string, unknown> | undefined {
  if (!snapshot?.budget) return undefined;
  try { return JSON.parse(snapshot.budget) as Record<string, unknown>; } catch { return undefined; }
}

function budgetPendingInput(snapshot: PiRunBudgetSnapshot | undefined): PendingInput | undefined {
  if (!snapshot || snapshot.terminal !== undefined) return undefined;
  const state = budgetSnapshotState(snapshot);
  const pending = state?.pending as
    { id: string; current: ProtocolObject; ceiling: ProtocolObject; minimum: ProtocolObject } | undefined;
  if (!pending) return undefined;
  return {
    id: pending.id,
    kind: "budget",
    callId: null,
    name: "budget",
    arguments: { current: pending.current, ceiling: pending.ceiling, minimum: pending.minimum },
    createdAt: snapshot.waiting?.createdAt ?? Date.now(),
    expiresAt: null,
  };
}

function budgetChargeFromSnapshot(snapshot: PiRunBudgetSnapshot | undefined): ProtocolObject | undefined {
  const state = budgetSnapshotState(snapshot);
  if (!state) return undefined;
  const charged = state.charged as { own?: { tokens?: string; cost?: string } } | undefined;
  const own = charged?.own ?? {};
  const out: Record<string, number | boolean> = { chargedTokens: Number(own.tokens ?? 0) };
  if (state.costCoverageIncomplete === true) out.costCoverageIncomplete = true;
  else out.chargedCostNanoUsd = Number(own.cost ?? 0);
  return out as ProtocolObject;
}

function budgetTerminalReason(snapshot: PiRunBudgetSnapshot | undefined): string | undefined {
  const reason = snapshot?.terminal?.reason;
  if (reason === "budget_exhausted") return "budget_exhausted";
  if (reason === "pricing_unavailable") return "pricing_unavailable";
  return undefined;
}

const STREAM_STATUS_POLL_MS = 300;
const STREAM_WATCH_RETRY_MS = 100;

/**
 * One `/submissions/:id/stream` connection. It holds no runtime `serial` lock while watching: the initial lookup is
 * done by `AgentRuntime.openProgress`, and all subsequent reads/watch/status polls run directly against the Session.
 */
export class ProgressFeed {
  private state: "active" | "ending" | "stopped" = "active";
  private started = false;
  private sequence = 0;
  private readonly elapsed: ElapsedTracker = new Map();
  private watch?: DocumentWatch<LiveState>;
  private statusTimer?: ReturnType<typeof setTimeout>;
  private watchTimer?: ReturnType<typeof setTimeout>;
  private listeners?: ProgressListeners;
  private lastLiveSignature?: string;
  private sawRunning = false;
  private queuedLive?: Readonly<LiveState>;
  private flushing = false;
  private pendingEmission: Promise<void> = Promise.resolve();
  private finalReason?: string;

  constructor(
    private readonly h: Harness,
    private readonly sub: Submission,
    private readonly conversationId: ConversationId,
    private readonly submissionId: number,
    private terminal: boolean,
    private readonly derivePending: boolean = true,
    private readonly budgetPending?: () => Promise<PendingInput[]>,
    private readonly terminalReason?: () => Promise<string | undefined>,
  ) {}

  start(listeners: ProgressListeners): void {
    if (this.started) return;
    this.started = true;
    this.listeners = listeners;
    void this.run();
  }

  async stop(): Promise<void> {
    if (this.state === "stopped") return;
    this.state = "stopped";
    this.clearTimers();
    const watch = this.watch;
    this.watch = undefined;
    try { await watch?.stop(); } catch { /* client already gone */ }
  }

  private async run(): Promise<void> {
    try {
      const live = await this.readLive();
      if (this.state !== "active") return;
      if (this.terminal) {
        this.finalReason = await this.terminalReason?.().catch(() => undefined);
      }
      this.emit(live ?? ({} as Readonly<LiveState>));
      if (this.terminal) {
        await this.pendingEmission;
        invalidatePendingInputs(this.h, this.submissionId);
        await this.finish(false);
        return;
      }
      this.scheduleStatusPoll();
      await this.attachWatch();
    } catch {
      await this.finish(false);
    }
  }

  private async readLive(): Promise<Readonly<LiveState> | undefined> {
    return await this.h.snapshot(LiveDoc, this.conversationId, ctx);
  }

  private emit(live: Readonly<LiveState>, force = false): void {
    if (this.state === "stopped" || !this.listeners) return;
    const signature = JSON.stringify(live);
    if (!force && signature === this.lastLiveSignature) return;
    this.lastLiveSignature = signature;
    // Coalesce rapid live updates to the latest snapshot instead of queuing one derivation per tick.
    this.queuedLive = live;
    if (this.flushing) return;
    this.flushing = true;
    this.pendingEmission = (async () => {
      try {
        while (this.queuedLive !== undefined && !this.isStopped()) {
          const queued = this.queuedLive;
          this.queuedLive = undefined;
          let pending: PendingInput[] = [];
          if (this.derivePending) {
            try {
              const derived = await derivePendingInputs(this.h, this.submissionId, Number(this.conversationId), ctx);
              pending = derived.map((entry) => entry.pending);
            } catch {
              pending = [];
            }
          }
          if (this.budgetPending) {
            try { pending = [...pending, ...(await this.budgetPending())]; } catch { /* best effort */ }
          }
          if (this.isStopped() || !this.listeners) break;
          await this.emitNow(queued, pending);
        }
      } finally {
        this.flushing = false;
      }
    })();
  }

  private async emitNow(live: Readonly<LiveState>, pendingInputs: PendingInput[]): Promise<void> {
    if (this.state === "stopped" || !this.listeners) return;
    const snapshot = progressSnapshot(
      live,
      this.submissionId,
      this.sequence + 1,
      this.elapsed,
      Date.now(),
      pendingInputs,
      this.finalReason,
    );
    if (snapshot.state === "waiting" && this.sawRunning && this.finalReason === undefined) {
      // The run this connection was following has ended. Do not flash "waiting"
      // after the answer: keep the last running snapshot until the status poll
      // closes the stream (the terminal request frame is authoritative).
      return;
    }
    if (snapshot.state === "running") {
      await Promise.all([...(live.tools ?? []), ...(live.nestedTools ?? [])].map(async (slot) => {
        if (slot.status !== "done" || slot.taskId === undefined) return;
        const retained = await this.h.snapshot(ToolCallDoc, this.conversationId, String(slot.taskId), ctx).catch(() => undefined);
        const diagnostic = (retained?.record as unknown as ToolCallRecord | undefined)?.diagnostics?.[0];
        if (!diagnostic || !isPolicyRefusal(diagnostic)) return;
        const tool = snapshot.tools.find((tool) => tool.callId === slot.callId);
        const error = {
          status: "error" as const, isError: true as const, arguments: {}, details: undefined, diagnostics: [diagnostic],
          output: JSON.stringify({ error: { code: diagnostic.code, message: diagnostic.message } }),
        };
        if (tool) Object.assign(tool, error);
        else snapshot.tools.push({ callId: slot.callId, name: slot.name, ...deriveCallIdentity(slot.callId), ...error });
      }));
    }
    if (this.isStopped()) return;
    this.sequence += 1;
    if (snapshot.state === "running" || snapshot.state === "interrupted") this.sawRunning = true;
    this.listeners.onSnapshot(snapshot);
  }

  private clearTimers(): void {
    if (this.statusTimer) clearTimeout(this.statusTimer);
    if (this.watchTimer) clearTimeout(this.watchTimer);
    this.statusTimer = undefined;
    this.watchTimer = undefined;
  }

  private scheduleStatusPoll(): void {
    if (this.state !== "active") return;
    this.statusTimer = setTimeout(() => { void this.pollStatus(); }, STREAM_STATUS_POLL_MS);
    this.statusTimer.unref?.();
  }

  private async pollStatus(): Promise<void> {
    if (this.state !== "active") return;
    try {
      const record = await this.sub.status(ctx);
      if (record.status === "done" || record.status === "unanswered") {
        await this.finish(true);
        return;
      }
      if (this.budgetPending) {
        const live = await this.readLive();
        if (live && this.state === "active") this.emit(live, true);
      }
    } catch {
      // Transient read errors are retried until the stream closes.
    }
    this.scheduleStatusPoll();
  }

  private async attachWatch(): Promise<void> {
    if (this.state !== "active") return;
    let watch: DocumentWatch<LiveState> | undefined;
    try {
      watch = await this.h.watchDoc(LiveDoc, this.conversationId, ctx);
    } catch {
      watch = undefined;
    }
    if (this.state !== "active") {
      try { await watch?.stop(); } catch { /* ignore */ }
      return;
    }
    if (!watch) {
      this.watchTimer = setTimeout(() => { void this.retryWatch(); }, STREAM_WATCH_RETRY_MS);
      this.watchTimer.unref?.();
      return;
    }
    this.watch = watch;
    this.emit(watch.value);
    watch.start(async (call) => {
      if (this.state !== "active" || call.kind !== "value") return;
      this.emit(call.value);
    });
    void watch.closed.then(() => {
      if (this.state === "active" && this.watch === watch) {
        void this.finish(false);
      }
    });
  }

  private async retryWatch(): Promise<void> {
    if (this.state !== "active") return;
    try {
      const live = await this.readLive();
      if (live && this.state === "active") this.emit(live);
    } catch {
      // keep retrying the watch below
    }
    await this.attachWatch();
  }

  private isStopped(): boolean {
    return this.state === "stopped";
  }

  private async finish(sendFinal: boolean): Promise<void> {
    if (this.state !== "active") return;
    this.state = "ending";
    this.clearTimers();
    if (sendFinal) {
      try {
        if (this.terminalReason) {
          this.finalReason = await this.terminalReason().catch(() => undefined);
        }
        const live = await this.readLive();
        if (this.isStopped()) return;
        this.emit(live ?? ({} as Readonly<LiveState>), true);
      } catch { /* best effort final snapshot */ }
    }
    try { await this.pendingEmission; } catch { /* best effort */ }
    if (this.isStopped()) return;
    this.state = "stopped";
    const watch = this.watch;
    this.watch = undefined;
    try { await watch?.stop(); } catch { /* ignore */ }
    this.listeners?.onEnd();
  }
}

/** A plain JSON object, as the fallback transcript path expects from an entry's model message. */
function isPlainJsonObject(value: unknown): value is ProtocolObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function fallbackContent(message: Record<string, unknown>): ToolCallRecord["output"] {
  const content = Array.isArray(message.content) ? message.content : [];
  const out: ToolCallRecord["output"] = [];
  for (const item of content) {
    if (typeof item !== "object" || item === null) continue;
    const record = item as Record<string, unknown>;
    if (typeof record.type !== "string") continue;
    if (record.type === "text" && typeof record.text === "string") out.push({ type: "text", text: record.text });
    else out.push(record as unknown as ToolCallRecord["output"][number]);
  }
  return out;
}

function fallbackDiagnostics(data: unknown, message: Record<string, unknown>): ToolCallDiagnostic[] {
  const raw = isPlainJsonObject(data) && Array.isArray((data as Record<string, unknown>).diagnostics)
    ? (data as Record<string, unknown>).diagnostics as unknown[]
    : Array.isArray(message.diagnostics) ? message.diagnostics as unknown[] : [];
  const out: ToolCallDiagnostic[] = [];
  for (const item of raw) {
    if (typeof item !== "object" || item === null) continue;
    const record = item as Record<string, unknown>;
    const severity = record.severity;
    if (severity !== "info" && severity !== "warn" && severity !== "error") continue;
    const diagnostic: ToolCallDiagnostic = {
      severity,
      message: typeof record.message === "string" ? record.message : String(record.message ?? ""),
    };
    if (typeof record.code === "string") diagnostic.code = record.code;
    out.push(diagnostic);
  }
  return out;
}

/** Derive one model-issued record from a `pi.tool-result` entry for the transcript fallback path. */
export function fallbackRecord(message: Record<string, unknown>, args: ProtocolObject | undefined, data: unknown): ToolCallRecord {
  const callId = String(message.toolCallId);
  const identity = deriveCallIdentity(callId);
  const diagnostics = fallbackDiagnostics(data, message);
  const timestamp = typeof message.timestamp === "number" ? message.timestamp : undefined;
  const durationMs = typeof message.durationMs === "number" ? message.durationMs : undefined;
  const isError = message.isError === true;
  const record: ToolCallRecord = {
    callId,
    name: typeof message.toolName === "string" ? message.toolName : "",
    kind: identity.kind,
    parentCallId: identity.parentCallId,
    status: isError ? "error" : "done",
    isError,
    error: diagnostics.find((diagnostic) => diagnostic.severity === "error")?.message ?? null,
    arguments: isError && diagnostics.some(isPolicyRefusal) ? {} : args ?? {},
    output: fallbackContent(message),
    details: message.details as ProtocolJson | undefined,
    diagnostics,
    usage: isPlainJsonObject(message.usage) ? message.usage : undefined,
    startedAt: timestamp === undefined ? 0 : timestamp - (durationMs ?? 0),
    endedAt: timestamp ?? null,
    durationMs: durationMs ?? null,
    truncated: false,
  };
  return boundToolCallRecord(record);
}

/**
 * Session-scoped mapping from aggregateId to the conversation created for it. Session documents are partitioned by
 * the storage harness_id, so this key never crosses harnesses even when many harnesses share one PG schema.
 */
const AggregateConversationDoc = defineDocFamily({
  kind: "vela.aggregate-conversation",
  version: 1,
  scope: "session",
  family: true,
  initial: (seed: number) => ({ conversationId: seed }),
  checkpointWhen: () => true,
});

/**
 * Reverse mapping from a conversation id back to the submission aggregate that
 * created it, persisted in the same init transaction as
 * {@link AggregateConversationDoc} so `resolveAggregate` survives Actor wake /
 * process restart. Keyed by the conversation id as a string (the same
 * session-scoped family pattern as the submission-config doc).
 */
const ConversationAggregateDoc = defineDocFamily({
  kind: "vela.conversation-aggregate",
  version: 1,
  scope: "session",
  family: true,
  initial: (seed: string) => ({ aggregateId: seed ?? "" }),
  checkpointWhen: () => true,
});

/**
 * Cached final usage for one terminal submission (v2 §7.1). Computing it scans
 * the submission's transcript range; store it once so repeated status reads do
 * not rescan long conversations.
 */
const SubmissionUsageDoc = defineDocFamily<{ usage: ProtocolJson }, null>({
  kind: "vela.submission-usage",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ usage: [] }),
  checkpointWhen: () => true,
});

/**
 * Aggregate per-model usage from a submission's own `pi.assistant` entries (v2 §7.1). Only
 * counters the provider actually reported are included; unknown optional values stay absent.
 */
export function aggregatePiUsage(entries: readonly Pick<EntryRecord, "kind" | "model">[]): RunUsage[] | undefined {
  type Bucket = {
    model: string;
    inputTokens: number;
    outputTokens: number;
    cachedInputTokens: number;
    hasCached: boolean;
    reasoningTokens: number;
    hasReasoning: boolean;
    requests: number;
  };
  const buckets = new Map<string, Bucket>();
  for (const entry of entries) {
    if (!AssistantEntry.is(entry as EntryRecord)) continue;
    for (const raw of entry.model ?? []) {
      const message = raw as unknown as Record<string, unknown>;
      if (message.role !== "assistant") continue;
      const model = typeof message.model === "string" && message.model.length > 0
        ? message.model
        : undefined;
      const usage = message.usage;
      if (model === undefined || usage === null || typeof usage !== "object" || Array.isArray(usage)) continue;
      const u = usage as Record<string, unknown>;
      if (typeof u.input !== "number" || !Number.isFinite(u.input)
        || typeof u.output !== "number" || !Number.isFinite(u.output)) continue;
      let bucket = buckets.get(model);
      if (!bucket) {
        bucket = {
          model,
          inputTokens: 0,
          outputTokens: 0,
          cachedInputTokens: 0,
          hasCached: false,
          reasoningTokens: 0,
          hasReasoning: false,
          requests: 0,
        };
        buckets.set(model, bucket);
      }
      bucket.requests += 1;
      bucket.inputTokens += u.input;
      bucket.outputTokens += u.output;
      if (typeof u.cacheRead === "number" && Number.isFinite(u.cacheRead) && u.cacheRead > 0) {
        bucket.cachedInputTokens += u.cacheRead;
        bucket.hasCached = true;
      }
      if (typeof u.reasoning === "number" && Number.isFinite(u.reasoning) && u.reasoning > 0) {
        bucket.reasoningTokens += u.reasoning;
        bucket.hasReasoning = true;
      }
    }
  }
  if (buckets.size === 0) return undefined;
  return [...buckets.values()].map((bucket) => {
    const usage: RunUsage = {
      model: bucket.model,
      inputTokens: bucket.inputTokens,
      outputTokens: bucket.outputTokens,
    };
    if (bucket.hasCached) usage.cachedInputTokens = bucket.cachedInputTokens;
    if (bucket.hasReasoning) usage.reasoningTokens = bucket.reasoningTokens;
    usage.requests = bucket.requests;
    return usage;
  });
}

function sameModel(a: ModelRef, b: ModelRef): boolean {
  return a.provider === b.provider && a.id === b.id;
}

/**
 * v2 §6 message mode normalization: omitted `mode` means the default `followUp`, and the
 * normalized payload feeds the receipt digest so omitted and explicit `"followUp"` are the same
 * request for idempotency.
 */
function normalizeInputRequest(request: InputRequest): InputRequest {
  if (request.kind !== "message") return request;
  const payload = request.payload as MessageInputPayload | null | undefined;
  if (payload === null || typeof payload !== "object" || Array.isArray(payload)) return request;
  if (payload.mode !== undefined) return request;
  return { ...request, payload: { ...payload, mode: DEFAULT_MESSAGE_MODE } } as InputRequest;
}

export class AgentRuntime {
  private pool?: PostgresStoragePool;
  private toolExecutions?: PiToolExecutions;
  private harness?: Harness;
  private state: "closed" | "opening" | "ready" | "quiescing" | "sleeping" | "failed" = "closed";
  private tail: Promise<unknown> = Promise.resolve();
  private epoch?: number;
  private selection?: ModelSelection;
  private environments?: ExecutionEnvironmentFactory;
  private dependencies?: Promise<{ models: MutableModels; registry: Registry }>;
  private readonly cancels = new Map<number, Promise<CancelState>>();
  private readonly conversationAggregates = new Map<number, string>();
  private rootConversationId?: number;
  private warnedIdentityMismatch = false;
  private stopArtifactRetention?: () => void;
  private readonly retentionDays: number;
  private readonly toolAudit?: PiToolAuditSource;

  constructor(private options: {
    connection: PoolConfig;
    schema: string;
    harnessId: string;
    toolIdentity?: ToolRuntimeIdentity;
    leaseDurationMs?: number;
    hold?: Hold;
    event?: EventSink;
    approvalTools?: readonly string[];
    durablePending?: boolean;
    /** Internal verification seam while the HTTP capability is undeclared. */
    toolCallPolicyAdmission?: boolean;
    /** Parsed and validated `VELA_MCP_SERVERS` (empty/undefined disables the bridge). */
    mcpServers?: readonly McpServerConfig[];
    /** Bounded per-call MCP timeout; defaults to {@link MCP_DEFAULT_TIMEOUT_MS}. */
    mcpTimeoutMs?: number;
    artifactRetentionDays?: number;
    configVerificationDir?: string;
    runBudgetPricing?: { configDir: string };
    runBudgetTestMode?: boolean;
    runBudgetUnenforceable?: boolean;
    toolAudit?: ToolAuditJournal;
  }) {
    const retentionDays = options.artifactRetentionDays ?? artifactRetentionDays();
    if (!Number.isSafeInteger(retentionDays) || retentionDays < 0) {
      throw new Error("VELA_ARTIFACT_RETENTION_DAYS must be a non-negative integer number of days");
    }
    this.retentionDays = retentionDays;
    if (options.toolAudit) this.toolAudit = new PiToolAuditSource(options.toolAudit);
  }

  // Serialize lifecycle and admission, NOT the duration of a submitted task.
  private serial<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.tail.then(fn);
    this.tail = next.catch(() => {});
    return next;
  }

  /**
   * Build the model catalog and tool registry once per runtime and reuse them: the image worker
   * and QuickJS/sandbox initialization must not run per conversation. The deterministic provider
   * gets the `echo` registry; every real model gets the full pi production registry. A failed
   * build is not cached, so a later open can retry.
   */
  private dependencyBundle(selection: ModelSelection): Promise<{ models: MutableModels; registry: Registry }> {
    if (this.dependencies) return this.dependencies;
    const approvalTools = this.options.approvalTools ?? [];
    const durablePending = this.options.durablePending === true;
    const toolScope = {
      ...this.options.toolIdentity,
      durablePending,
      resolveAggregate: (conversationId: number) => this.findAggregate(conversationId),
      executions: () => {
        if (!this.toolExecutions) throw new Error("Pi tool execution storage is closed");
        return this.toolExecutions;
      },
    };
    const pending = (async () => {
      const multiModel = availableModels().length > 1;
      if (selection.provider === DETERMINISTIC_PROVIDER) {
        const dependencies = deterministicDependencies(this.options.hold, this.options.event ?? (() => {}), toolScope);
        if (durablePending) {
          dependencies.registry.install(withPiToolContext(canonicalizeExtensionToolSchemas(
            createPendingExtension({ durablePending }),
          ), toolScope));
        }
        dependencies.registry.install(createPiToolPolicyExtension(
          dependencies.registry, new Map(), approvalTools, durablePending, () => this.harness,
        ));
        this.toolAudit?.install(dependencies.registry, () => this.harness);
        if (this.options.runBudgetTestMode === true) {
          dependencies.registry.install(createPiRunBudgetExtension(() => this.harness, {
            unenforceable: this.options.runBudgetUnenforceable === true,
          }));
        }
        installSubmissionModelExtension(dependencies.registry, multiModel);
        return dependencies;
      }
      const models = createModels();
      installConfiguredProviders(models);
      const mcpServers = this.options.mcpServers ?? [];
      const loaded = mcpServers.length > 0
        ? await loadMcpTools(mcpServers, {
            timeoutMs: this.options.mcpTimeoutMs ?? MCP_DEFAULT_TIMEOUT_MS,
          })
        : [];
      const mcp = createMcpExtension(loaded, (conversationId) => this.resolveAggregate(conversationId));
      const aliases = new Map(loaded.flatMap(({ config, tools }) => tools.map(({ name, rawName }) =>
        [name, { server: config.name, segment: normalizeMcpToolSegment(rawName) }] as const)));
      const registry = await createProductionRegistry({ durablePending, mcp, toolScope });
      registry.install(createPiToolPolicyExtension(registry, aliases, approvalTools, durablePending, () => this.harness));
      this.toolAudit?.install(registry, () => this.harness);
      if (this.options.runBudgetTestMode === true) {
        registry.install(createPiRunBudgetExtension(() => this.harness, {
          unenforceable: this.options.runBudgetUnenforceable === true,
        }));
      }
      installSubmissionModelExtension(registry, multiModel);
      return { models, registry };
    })();
    pending.catch(() => { if (this.dependencies === pending) this.dependencies = undefined; });
    this.dependencies = pending;
    return pending;
  }

  health() {
    return { state: this.state, harnessId: this.options.harnessId, epoch: this.epoch };
  }

  async syncToolAudit(submissionId: number): Promise<void> {
    await this.toolAudit?.sync(this.ready(), submissionId, ctx);
  }

  open() {
    return this.serial(async () => {
      if (this.state === "ready") return this.health();
      if (this.harness || this.pool) await this.dispose();
      this.state = "opening";
      try {
        const driver = await createNodePgDriver(this.options.connection);
        this.pool = createStoragePoolFromDriver(driver, {
          schema: this.options.schema,
          autoMigrate: false,
          leaseDurationMs: this.options.leaseDurationMs ?? 30000,
          ownerId: `runtime-${process.pid}`,
          lockTimeoutMs: 0,
        });
        const schema = createPgSchema({ schema: this.options.schema });
        await assertRuntimeMigrations(driver, schema);
        const storage = await this.pool.open(this.options.harnessId);
        this.toolExecutions = new PiToolExecutions(driver, schema, storage);
        this.epoch = storage.fencingToken;
        const selection = selectedModel();
        this.selection = selection;
        const environments = this.environments ??= createExecutionEnvironments();
        let harness: Harness;
        try {
          const dependencies = await this.dependencyBundle(selection);
          dependencies.registry.install(submissionConfigExtension);
          const modelsForHarness = this.options.runBudgetTestMode === true
            ? wrapModelsWithRunBudget(dependencies.models, () => this.harness, {
                unenforceable: this.options.runBudgetUnenforceable === true,
              })
            : dependencies.models;
          harness = await Harness.open(storage, {
            ...dependencies,
            models: modelsForHarness,
            env: (target) => environments.get(target),
          }, ctx);
        } catch (error) {
          await storage.close(ctx);
          throw error;
        }
        this.harness = harness;
        const h = harness;
        await this.toolExecutions.repair(h, storage, ctx);
        const root = await h.root(ctx, {
          agent: { model: { provider: selection.provider, modelId: selection.modelId } },
        });
        this.rootConversationId = Number(root.id);
        this.conversationAggregates.set(Number(root.id), DEFAULT_AGGREGATE_ID);
        // root() only applies options when creating the root. Apply the conversation's
        // deployment default and, after a restart, restore the model of active/queued work.
        await this.applyConversationModelPolicy(h, root, selection);
        this.state = "ready";
        void h.closed.then(() => {
          if (this.harness === h && this.state === "ready") {
            this.state = "failed";
            this.stopArtifactRetention?.();
            this.stopArtifactRetention = undefined;
          }
        });
        h.resume();
        if (this.retentionDays > 0) {
          this.stopArtifactRetention = scheduleArtifactRetention(
            (signal) => this.sweepArtifacts(h, Date.now(), signal),
            (error) => console.error("Artifact retention failed", error),
          );
        }
        return this.health();
      } catch (error) {
        this.state = "failed";
        await this.dispose();
        throw error;
      }
    });
  }

  private ready(): Harness {
    if (this.state !== "ready" || !this.harness) throw new HttpError(503, "Runtime is not ready");
    return this.harness;
  }

  /** Whether pending derivation can ever yield entries (OFF with no approval policy must be zero-cost). */
  private pendingDerivationEnabled(): boolean {
    return this.options.durablePending === true || (this.options.approvalTools?.length ?? 0) > 0;
  }

  /**
   * Map a conversation id back to the submission aggregate for the MCP bridge's
   * `X-Vela-Aggregate` header. Never derived from model arguments.
   *
   * Resolution order: the in-memory cache, then the root conversation (which is
   * always the `default` aggregate), then the durable reverse mapping persisted
   * on conversation creation / backfilled on submit. A conversation with no
   * known mapping fails closed (throws) so an MCP tool returns a tool error
   * instead of silently reading/writing the shared `default` aggregate.
   */
  async resolveAggregate(conversationId: number): Promise<string> {
    const aggregateId = await this.findAggregate(conversationId);
    if (aggregateId === undefined) {
      throw new Error(`no submission aggregate mapping for conversation ${conversationId}`);
    }
    return aggregateId;
  }

  private async findAggregate(conversationId: number): Promise<string | undefined> {
    const cached = this.conversationAggregates.get(conversationId);
    if (cached !== undefined) return cached;
    if (this.rootConversationId !== undefined && conversationId === this.rootConversationId) {
      this.conversationAggregates.set(conversationId, DEFAULT_AGGREGATE_ID);
      return DEFAULT_AGGREGATE_ID;
    }
    const h = this.harness;
    if (h) {
      const doc = await h.snapshot(ConversationAggregateDoc, String(conversationId), ctx);
      if (doc !== undefined && doc.aggregateId !== "") {
        this.conversationAggregates.set(conversationId, doc.aggregateId);
        return doc.aggregateId;
      }
    }
    return undefined;
  }

  private async configBytes(digest: string): Promise<string | undefined> {
    const dir = this.options.configVerificationDir;
    if (dir === undefined) return undefined;
    if (!CONFIG_DIGEST.test(digest)) throw new HttpError(400, "invalid config");
    try {
      return await loadConfigBytes(dir, digest);
    } catch {
      throw new HttpError(409, "config mismatch");
    }
  }

  submit(
    requestId: string,
    prompt: string,
    aggregateId: string = DEFAULT_AGGREGATE_ID,
    rawConfig?: unknown,
    identityFields: SubmissionIdentityFields = {},
    runBudget?: unknown,
    rawToolCallPolicy?: unknown,
    rawModel?: unknown,
  ) {
    return this.serial(async () => {
      if (!isValidAggregateId(aggregateId)) throw new HttpError(400, "invalid aggregateId");
      const h = this.ready();
      // The runtime queue and the harness lease serialize wire admissions. Resolve only
      // existing state so a failed preflight cannot allocate or reconfigure a conversation.
      const conversationId = aggregateId === DEFAULT_AGGREGATE_ID
        ? ROOT_CONVERSATION_ID
        : (await h.snapshot(AggregateConversationDoc, aggregateId, ctx))?.conversationId as ConversationId | undefined;
      if (conversationId !== undefined) {
        const existing = await h.commit((tx) => tx.submissionByRequest(conversationId, requestId), ctx);
        if (existing !== undefined) {
          if (existing.type !== "input") {
            throw new Error(`Request ${requestId} already identifies a submission of type ${existing.type}`);
          }
          return { submissionId: existing.id, requestId };
        }
      }

      // §7.6: validate only after requestId deduplication; a replay ignores `model` entirely.
      let requestedModel: ModelRef | undefined;
      if (rawModel !== undefined) {
        const checkedModel = validateModelRef(rawModel);
        if (checkedModel.error !== undefined) throw new HttpError(400, checkedModel.error);
        requestedModel = checkedModel.model!;
        if (!isAvailableModel(requestedModel)) {
          throw new HttpError(400, MODEL_SELECTION_ERROR_UNAVAILABLE);
        }
      }

      if (rawToolCallPolicy !== undefined &&
          (!this.options.toolCallPolicyAdmission || !this.options.durablePending)) {
        throw new HttpError(400, TOOL_CALL_POLICY_UNSUPPORTED);
      }
      const instruction = parseToolCallPolicy(rawToolCallPolicy);
      const toolCallPolicy: StoredSubmissionConfig["toolCallPolicy"] = instruction?.matchAll ? { matchAll: true }
        : instruction && { selectors: [...instruction.selectors] };
      const { config, error } = validateConfigRef(rawConfig);
      if (error !== undefined) {
        throw new HttpError(400, this.options.configVerificationDir === undefined ? error : "invalid config");
      }
      const bytesBase64 = config === undefined ? undefined : await this.configBytes(config.digest);
      const toolPolicy = bytesBase64 === undefined ? undefined : snapshotToolPolicy(
        decodeConfig(Buffer.from(bytesBase64, "base64")), this.options.approvalTools ?? [],
      );
      let pricingSnapshot: StoredSubmissionPricing | undefined;
      if (this.options.runBudgetPricing !== undefined && runBudget !== undefined) {
        const errorMessage = "budget pricing snapshot unavailable";
        const pricing = validateRunBudgetPricing(runBudget);
        if (pricing === undefined) throw new HttpError(400, errorMessage);
        const snapshot = await loadPricingSnapshot(pricing, this.options.runBudgetPricing);
        if (!snapshot.ok) throw new HttpError(400, errorMessage);
        pricingSnapshot = { ...pricing, bytesBase64: snapshot.bytes.toString("base64") };
        if (this.options.runBudgetTestMode === true) {
          if (pricingSnapshot === undefined) throw new HttpError(400, errorMessage);
          try {
            pricingSnapshot.runBudget = parseRunBudgetConfig(runBudget);
          } catch {
            throw new HttpError(400, "invalid runBudget");
          }
        }
      }
      const conversation = aggregateId === DEFAULT_AGGREGATE_ID
        ? await h.root(ctx)
        : await this.aggregateConversation(h, aggregateId);
      this.conversationAggregates.set(Number(conversation.id), aggregateId);
      const selection = this.selection ?? selectedModel();
      const selectionRef = toModelRef({ provider: selection.provider, modelId: selection.modelId });
      const draft = {
        type: "input", content: prompt, requestId, whenBusy: "followUp",
      } as const;
      const { id: submissionId, identity } = await h.commit(async (tx) => {
        const existing = await tx.submissionByRequest(conversation.id, requestId);
        // Let Pi enforce its submission-type check if an internal writer admitted the ID.
        if (existing) return { id: await conversation.admit(tx, draft) };

        const checked = validateSubmissionIdentity(identityFields);
        if (checked.error !== undefined) throw new HttpError(400, checked.error);
        const { identity } = checked;
        const liveBefore = await tx.doc(LiveDoc, conversation.id);
        // tx.doc is a live handle: conversation.admit() records the new run on it below, so the
        // idle state must be snapshotted before admission.
        const idleBefore = liveBefore.run === undefined;
        const inboxBefore = await tx.doc(InboxDoc, conversation.id);
        const agentBefore = await tx.doc(AgentDoc, conversation.id);
        const defaultDoc = await tx.doc(
          ConversationModelDefaultDoc, String(conversation.id), { model: selectionRef },
        );
        const effectiveModel = requestedModel ?? defaultDoc.model ?? selectionRef;
        const id = await conversation.admit(tx, draft);
        await tx.doc(SubmissionConfigDoc, String(id), {
          ...config,
          steer: false,
          ...(bytesBase64 === undefined ? {} : { bytesBase64, applicationVersion: CONFIG_APPLICATION_VERSION }),
          ...(toolPolicy === undefined ? {} : { toolPolicy }),
          ...(toolCallPolicy === undefined ? {} : { toolCallPolicy }),
        });
        if (identity !== undefined) {
          await tx.doc(SubmissionIdentityDoc, String(id), {
            tenantIdJson: JSON.stringify(identity.tenantId),
            agentId: identity.agentId,
          });
        }
        if (pricingSnapshot !== undefined) {
          await tx.doc(SubmissionPricingDoc, String(id), pricingSnapshot);
        }
        await tx.doc(SubmissionModelDoc, String(id), { model: effectiveModel });
        if (idleBefore) {
          let nextModel = effectiveModel;
          const queued = firstQueuedUserItem(inboxBefore.items);
          if (queued !== undefined) {
            const queuedDoc = await tx.doc(SubmissionModelDoc, String(queued.id), {});
            if (queuedDoc.model) nextModel = queuedDoc.model;
          }
          if (agentBefore.model?.provider !== nextModel.provider
            || agentBefore.model?.modelId !== nextModel.id) {
            await configureConversationModel(tx, conversation.id, nextModel);
          }
        }
        return { id, identity };
      }, ctx);
      if (toolPolicy && "invalid" in toolPolicy) {
        console.warn(JSON.stringify({ event: "invalid_tool_policy", submissionId }));
      }
      const env = this.options.toolIdentity;
      if (!this.warnedIdentityMismatch && identity && env && hasToolRuntimeIdentity(env) &&
          (identity.tenantId !== env.tenantId || identity.agentId.toLowerCase() !== env.agentId.toLowerCase())) {
        this.warnedIdentityMismatch = true;
        console.warn(JSON.stringify({
          event: "submission_identity_mismatch",
          message: "Submission identity differs from the runtime environment. Tool keys use the persisted identity.",
        }));
      }
      // submit resolves after durable admission; no wait for the model here.
      return { submissionId, requestId };
    });
  }

  /** Pricing for an admitted submission, including after reopen; older submissions have no snapshot. */
  async pricingTable(submissionId: number): Promise<PricingTable | undefined> {
    const snapshot = await this.ready().snapshot(SubmissionPricingDoc, String(submissionId), ctx);
    if (snapshot === undefined) return undefined;
    return JSON.parse(Buffer.from(snapshot.bytesBase64, "base64").toString("utf8")) as PricingTable;
  }

  /**
   * Resolve the durable conversation for a non-default aggregateId, creating it (and its mapping) atomically in one
   * commit on first use. Admission is serialized per runtime and one process owns the harness lease, so concurrent
   * requests for the same aggregate cannot mint two conversations.
   */
  private async aggregateConversation(h: Harness, aggregateId: string): Promise<Conversation> {
    const selection = this.selection ?? selectedModel();
    const mapped = await h.snapshot(AggregateConversationDoc, aggregateId, ctx);
    let conversation: Conversation | undefined;
    if (mapped !== undefined) {
      conversation = await h.conversation(mapped.conversationId as ConversationId, ctx);
      if (conversation) await this.applyConversationModelPolicy(h, conversation, selection);
    }
    if (!conversation) {
      conversation = await h.createConversation({
        ownership: { kind: "ownerless" },
        agent: { model: { provider: selection.provider, modelId: selection.modelId } },
        init: async (tx, conversationId) => {
          const draft = await tx.doc(AggregateConversationDoc, aggregateId, 0);
          draft.conversationId = conversationId;
          // Persist the reverse mapping in the same commit as the conversation.
          const reverse = await tx.doc(ConversationAggregateDoc, String(conversationId), aggregateId);
          reverse.aggregateId = aggregateId;
        },
      }, ctx);
      await this.applyConversationModelPolicy(h, conversation, selection);
    }
    this.conversationAggregates.set(Number(conversation.id), aggregateId);
    // Conversations created before the reverse mapping existed have the forward
    // mapping but not the reverse one; backfill it lazily on their next submit.
    await this.ensureReverseAggregateMapping(h, Number(conversation.id), aggregateId);
    return conversation;
  }

  /** Write the conversation → aggregate reverse mapping if it is still absent. */
  private async ensureReverseAggregateMapping(
    h: Harness,
    conversationId: number,
    aggregateId: string,
  ): Promise<void> {
    const existing = await h.snapshot(ConversationAggregateDoc, String(conversationId), ctx);
    if (existing !== undefined && existing.aggregateId !== "") return;
    await h.commit(async (tx) => {
      const doc = await tx.doc(ConversationAggregateDoc, String(conversationId), aggregateId);
      doc.aggregateId = aggregateId;
    }, ctx);
  }

  /**
   * Same model policy as the root conversation, extended for §7.6 per-submission models:
   * - record the conversation's deployment default (explicit operator selection migrates it);
   * - after a restart, point `pi.agent.model` at the active run's or next queued submission's
   *   persisted model so recovery never silently switches to the current deployment default;
   * - otherwise restore the deployment default when the conversation is idle.
   */
  private async applyConversationModelPolicy(
    h: Harness,
    conversation: Conversation,
    selection: ModelSelection,
  ): Promise<void> {
    const conversationId = conversation.id;
    const agentModel = (await conversation.agent(ctx)).model;
    const selectionRef = toModelRef({ provider: selection.provider, modelId: selection.modelId });
    const existingDefault = await h.snapshot(ConversationModelDefaultDoc, String(conversationId), ctx);
    let defaultModel: ModelRef;
    if (selection.explicitlyConfigured) defaultModel = selectionRef;
    else if (existingDefault?.model) defaultModel = existingDefault.model;
    else defaultModel = agentModel ? toModelRef(agentModel) : selectionRef;
    if (!existingDefault?.model || !sameModel(existingDefault.model, defaultModel)) {
      await h.commit(async (tx) => {
        const doc = await tx.doc(ConversationModelDefaultDoc, String(conversationId), { model: defaultModel });
        doc.model = defaultModel;
      }, ctx);
    }
    assertModelCredentials({ provider: defaultModel.provider, modelId: defaultModel.id });
    const live = await h.snapshot(LiveDoc, conversationId, ctx);
    const inbox = await h.snapshot(InboxDoc, conversationId, ctx);
    let desired: ModelRef | undefined;
    if (live?.run && live.run.inputs.length > 0) {
      const first = live.run.inputs[0];
      if (first !== undefined) {
        desired = (await h.snapshot(SubmissionModelDoc, String(first), ctx))?.model;
      }
    }
    if (desired === undefined) {
      const next = firstQueuedUserItem(inbox?.items ?? []);
      if (next !== undefined) {
        desired = (await h.snapshot(SubmissionModelDoc, String(next.id), ctx))?.model;
      }
    }
    desired ??= defaultModel;
    if (!agentModel || agentModel.provider !== desired.provider || agentModel.modelId !== desired.id) {
      await h.commit(async (tx) => {
        await configureConversationModel(tx, conversationId, desired!);
      }, ctx);
    }
  }

  query(id: number) {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "Unknown submission");
      const record = await sub.status(ctx);
      const budgetSnap = await inspectPiRunBudget(h, id, ctx);
      const budgetTerminal = budgetTerminalReason(budgetSnap);
      const budgetPending = budgetPendingInput(budgetSnap);
      const budgetCharge = budgetChargeFromSnapshot(budgetSnap);
      const effectiveStatus = budgetTerminal !== undefined ? "unanswered"
        : budgetPending !== undefined && (record.status === "done" || record.status === "unanswered")
          ? "placed" : record.status;
      const storedConfig = await h.snapshot(SubmissionConfigDoc, String(id), ctx);
      const config = storedConfig && !storedConfig.steer && storedConfig.revisionId && storedConfig.digest
        ? { revisionId: storedConfig.revisionId, digest: storedConfig.digest }
        : undefined;
      const out: Record<string, unknown> = {
        ...record,
        ...(config === undefined ? {} : { config }),
      };
      if (budgetTerminal !== undefined) {
        out.status = "unanswered";
        out.answer = null;
        out.reason = budgetTerminal;
        delete out.answerEntry;
      } else if (effectiveStatus !== record.status) {
        out.status = effectiveStatus;
        out.answer = null;
        delete out.reason;
        delete out.answerEntry;
      }
      if (budgetCharge !== undefined) out.budgetCharge = budgetCharge;
      // D3a §4.1: only artifacts this submission published itself (never child-result refs).
      out.artifacts = (await listPublishedArtifacts(h, id, ctx)).map(publishedArtifactRef);
      if (effectiveStatus === "done" || effectiveStatus === "unanswered") {
        if (this.retentionDays > 0 && (out.artifacts as unknown[]).length > 0) {
          try {
            await artifactTerminalAt(h, id, ctx);
          } catch (error) {
            // Supplemental retention bookkeeping must not turn a readable terminal GET into 5xx.
            console.error(`Artifact retention bookkeeping failed for submission ${id}`, error);
          }
        }
        // Terminal submissions never expose pending or state; release the derived-pending cache entry.
        invalidatePendingInputs(h, id);
      } else {
        let pendingCount = 0;
        let pendingList: PendingInput[] = [];
        if (this.pendingDerivationEnabled()) {
          const pending = await derivePendingInputs(h, id, Number(record.conversationId), ctx);
          pendingList = pending.map((entry) => entry.pending);
        }
        if (budgetPending !== undefined) pendingList.push(budgetPending);
        pendingCount = pendingList.length;
        if (pendingList.length > 0) out.pendingInputs = pendingList;
        const live = await h.snapshot(LiveDoc, record.conversationId, ctx);
        let state = liveSubmissionState(live, id, pendingCount);
        if (budgetPending !== undefined && state === "waiting") state = "interrupted";
        out.state = state;
      }
      if (effectiveStatus === "done" && record.type === "input" && record.answer !== undefined) {
        const answer = await h.commit((tx) => tx.entry(AssistantEntry, record.answer), ctx);
        out.answerEntry = answer;
      }
      if (effectiveStatus === "done" && record.type === "input"
        && record.entry !== undefined && record.answer !== undefined) {
        // Final usage is only attributed for answered submissions: an
        // unanswered run may share its transcript span with merged follow-up
        // inputs, so guessing a boundary could bill another submission's use.
        const cached = await h.snapshot(SubmissionUsageDoc, String(id), ctx);
        if (cached !== undefined && Array.isArray(cached.usage) && cached.usage.length > 0) {
          out.usage = cached.usage as unknown as RunUsage[];
        } else {
          const conversation = await h.conversation(record.conversationId, ctx);
          if (conversation) {
            const entries: EntryRecord[] = [];
            let cursor: Cursor | undefined;
            do {
              const page = await conversation.entries({
                minEntryId: record.entry,
                maxEntryId: record.answer,
                order: "ascending" as const,
              }, 1000, cursor, ctx);
              entries.push(...page.items);
              cursor = page.next;
            } while (cursor !== undefined);
            const usage = aggregatePiUsage(entries);
            if (usage !== undefined) {
              await h.commit(async (tx) => {
                const doc = await tx.doc(SubmissionUsageDoc, String(id), null);
                doc.usage = usage as unknown as ProtocolJson;
              }, ctx);
              out.usage = usage;
            }
          }
        }
      }
      // §7.6: GET echoes the effective model actually used for this submission.
      const storedModel = await h.snapshot(SubmissionModelDoc, String(id), ctx);
      let effectiveModel: ModelRef | undefined = storedModel?.model;
      if (effectiveModel === undefined && effectiveStatus === "done" && record.type === "input"
        && record.answer !== undefined) {
        const answer = (out.answerEntry ?? await h.commit((tx) => tx.entry(AssistantEntry, record.answer), ctx)) as
          { model?: Array<{ provider?: unknown; model?: unknown }> } | undefined;
        const message = answer?.model?.[0];
        if (typeof message?.provider === "string" && typeof message.model === "string") {
          effectiveModel = { provider: message.provider, id: message.model };
        }
      }
      if (effectiveModel === undefined) {
        const defaultDoc = await h.snapshot(ConversationModelDefaultDoc, String(record.conversationId), ctx);
        if (defaultDoc?.model) effectiveModel = defaultDoc.model;
        else {
          const selection = this.selection ?? selectedModel();
          effectiveModel = toModelRef({ provider: selection.provider, modelId: selection.modelId });
        }
      }
      out.model = effectiveModel;
      return out;
    });
  }

  async cleanupExpiredArtifacts(now = Date.now()): Promise<void> {
    const h = await this.serial(async () => this.ready());
    await this.sweepArtifacts(h, now);
  }

  private async sweepArtifacts(h: Harness, now: number, signal?: AbortSignal): Promise<void> {
    if (this.retentionDays === 0) return;
    const store = new ArtifactStore();
    for (const id of await store.submissionIds()) {
      if (signal?.aborted || this.harness !== h || this.state !== "ready") return;
      try {
        await this.serial(async () => {
          if (signal?.aborted || this.harness !== h || this.state !== "ready") return;
          const sub = await h.submission(id as SubmissionId, ctx);
          if (!sub) return;
          const record = await sub.status(ctx);
          if (record.status !== "done" && record.status !== "unanswered") return;
          const terminalAt = await artifactTerminalObservedAt(h, id, now, ctx);
          if (!artifactExpired(record.status, terminalAt, now, this.retentionDays)) return;
          for (const artifact of await listPublishedArtifacts(h, id, ctx)) {
            await store.remove(id, artifact.artifactId);
          }
          await store.pruneEmptySubmissionDir(id);
        });
      } catch (error) {
        console.error(`Artifact retention failed for submission ${id}`, error);
      }
    }
  }

  /** D3a §4.2: resolve one stored artifact record of a known submission, or undefined. */
  artifactContent(id: number, artifactId: string): Promise<StoredArtifact | undefined> {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) return undefined;
      return findPublishedArtifact(h, id, artifactId, ctx);
    });
  }

  /** v2 §3 cancel: withdraw queued input or abort the run holding a placed submission. */
  cancel(id: number, _options?: CancelRequest): Promise<CancelState> {
    const existing = this.cancels.get(id);
    if (existing) return existing;
    const task = (async (): Promise<CancelState> => {
      // The serialized phase only performs quick reads/commits. Waiting for a cooperative
      // abort can take as long as the in-flight tool allows, so it must happen outside the
      // runtime lifecycle/admission queue (see `serial` above).
      const plan = await this.serial(async (): Promise<
        { state: CancelState; harness: Harness } | { harness: Harness; taskId: TaskId; sub: Submission }
      > => {
        const h = this.ready();
        const sub = await h.submission(id as SubmissionId, ctx);
        if (!sub) throw new HttpError(404, "submission not found");
        const record = await sub.status(ctx);
        if (record.status === "done" || record.status === "unanswered") {
          return { state: "settled" as CancelState, harness: h };
        }
        if (this.pendingDerivationEnabled()) {
          const pending = await derivePendingInputs(h, id, Number(record.conversationId), ctx);
          if (pending.length > 0) await recordPendingTombstones(h, id, pending, ctx);
        }
        const result = await h.abortSubmission(id as SubmissionId, ctx, record.conversationId);
        if (result === "not_found") throw new HttpError(404, "submission not found");
        if (result !== "already_placed") {
          if (result === "aborted") invalidatePendingInputs(h, id);
          return { state: result, harness: h };
        }
        // A placed submission belongs to a live run; abort that run's task so its inputs
        // settle `unanswered` + `reason:"aborted"` (queued withdrawal cannot touch a placed
        // input).
        const live = await h.snapshot(LiveDoc, record.conversationId, ctx);
        const run = live?.run;
        if (run && Array.isArray(run.inputs) && run.inputs.some((input) => Number(input) === id)) {
          return { harness: h, taskId: run.taskId, sub };
        }
        const latest = await sub.status(ctx);
        if (latest.status === "done" || latest.status === "unanswered") {
          return { state: "settled" as CancelState, harness: h };
        }
        // No live run owns this input (it may have just settled). Never fall back to
        // `conversation.abort()`: that would withdraw unrelated queued submissions.
        return { state: "already_placed" as CancelState, harness: h };
      });
      if ("state" in plan) {
        if (plan.state === "settled") invalidatePendingInputs(plan.harness, id);
        return plan.state;
      }
      try {
        await plan.harness.abortTask(plan.taskId, ctx);
        await plan.harness.waitForTask(plan.taskId, ctx);
      } catch (error) {
        const latest = await plan.sub.status(ctx).catch(() => undefined);
        if (latest && (latest.status === "done" || latest.status === "unanswered")) {
          invalidatePendingInputs(plan.harness, id);
          return latest.status === "unanswered" && latest.reason === "aborted" ? "already_placed" : "settled";
        }
        throw error;
      }
      const latest = await plan.sub.status(ctx);
      invalidatePendingInputs(plan.harness, id);
      // A run that completed normally before the abort mark landed is settled, not aborted.
      if (latest.status === "unanswered" && latest.reason === "aborted") return "already_placed";
      if (latest.status === "done" || latest.status === "unanswered") return "settled";
      return "already_placed";
    })();
    this.cancels.set(id, task);
    const cleanup = () => { if (this.cancels.get(id) === task) this.cancels.delete(id); };
    void task.then(cleanup, cleanup);
    return task;
  }

  /**
   * Resolve whether a target id names a Vela pending of this submission that is already resolved
   * (by another `/input` receipt or by cancellation of a pending task). Returns undefined when the
   * target is not a Vela pending of this submission, which maps to 404.
   */
  private async resolvedPendingKind(
    h: Harness,
    submissionId: number,
    target: string,
    receipts: Readonly<Record<string, { pendingId: string | null; pendingKind?: PendingInputKind }>>,
    context: Context,
  ): Promise<PendingInputKind | undefined> {
    const receipt = Object.values(receipts).find((entry) => entry.pendingId === target);
    if (receipt?.pendingKind !== undefined) return receipt.pendingKind;
    // Only a pending that really parked and was resolved for this submission (cancel tombstone)
    // counts as already-resolved; ordinary/oversized tool tasks and other submissions' pendings are 404.
    return pendingTombstoneKind(h, submissionId, target, context);
  }

  /**
   * Inject a `kind:"message"` without a target into the submission's conversation using pi-durable
   * `whenBusy` queue semantics (v2 §6): `steer` guides the busy run, `followUp` queues after it,
   * `reject` refuses a busy conversation with 409; when idle all three start a new run per
   * `Conversation.submit` (default mode: `followUp`). Admission and its durable receipt land in one
   * commit, so a crash cannot inject twice or lose the idempotency record.
   */
  private async injectMessage(
    h: Harness,
    submissionId: number,
    conversationId: number,
    request: InputRequest,
    digest: string,
    context: Context,
  ): Promise<{ inputId: string; createdSubmissionId?: number }> {
    const payload = request.payload as MessageInputPayload;
    if (typeof payload?.text !== "string" || payload.text === "") {
      throw new HttpError(400, "payload.text must be a non-empty string");
    }
    const mode = payload.mode ?? DEFAULT_MESSAGE_MODE;
    if (mode !== "steer" && mode !== "followUp" && mode !== "reject") {
      throw new HttpError(400, "payload.mode must be one of steer, followUp, reject");
    }
    const conversation = await h.conversation(conversationId as ConversationId, context);
    if (!conversation) throw new HttpError(404, "submission not found");
    const inputId = messageInputId(submissionId, request.idempotencyKey);
    const selection = this.selection ?? selectedModel();
    const selectionRef = toModelRef({ provider: selection.provider, modelId: selection.modelId });
    let createdSubmissionId: number | undefined;
    try {
      await h.commit(async (tx) => {
        const live = await tx.doc(LiveDoc, conversationId as ConversationId);
        // Snapshot before admit(): tx.doc is a live handle updated by the new run.
        const idleBefore = live.run === undefined;
        if (live.run && mode === "reject") throw new ConversationBusy(conversationId as ConversationId);
        const steer = live.run !== undefined && mode === "steer";
        const inboxBefore = await tx.doc(InboxDoc, conversationId as ConversationId);
        const agentBefore = await tx.doc(AgentDoc, conversationId as ConversationId);
        const inherited = steer
          ? await runConfig(live.run?.inputs ?? [], (id) => tx.doc(SubmissionConfigDoc, String(id), {}))
          : await tx.doc(SubmissionConfigDoc, String(submissionId), {});
        const { revisionId, digest: configDigest } = inherited ?? {};
        const ref = revisionId && configDigest ? { revisionId, digest: configDigest } : undefined;
        const bytesBase64 = inherited?.bytesBase64 ?? (
          !steer && ref ? await this.configBytes(ref.digest) : undefined
        );
        // A steer stays in the active run. A separate child is a fresh admission.
        const applicationVersion = steer ? inherited?.applicationVersion : CONFIG_APPLICATION_VERSION;
        const toolPolicy = inherited?.toolPolicy ?? (
          !steer && bytesBase64 !== undefined
            ? snapshotToolPolicy(decodeConfig(Buffer.from(bytesBase64, "base64")), this.options.approvalTools ?? [])
            : undefined
        );
        // §7.6: a submission created by `/input` inherits the addressed submission's model.
        const targetModelDoc = await tx.doc(SubmissionModelDoc, String(submissionId), {});
        const defaultDoc = await tx.doc(
          ConversationModelDefaultDoc, String(conversationId), { model: selectionRef },
        );
        const inheritedModel = targetModelDoc.model ?? defaultDoc.model ?? selectionRef;
        const admitted = await conversation.admit(tx, {
          type: "input",
          content: payload.text,
          whenBusy: mode,
        });
        // A busy steer merges into the active run, so it has no separate trackable submission;
        // busy followUp and every idle new run get their own submission visible to the caller.
        createdSubmissionId = steer ? undefined : admitted;
        await tx.doc(SubmissionConfigDoc, String(admitted), {
          ...ref,
          steer,
          ...(bytesBase64 === undefined ? {} : { bytesBase64 }),
          ...(bytesBase64 === undefined || applicationVersion === undefined ? {} : { applicationVersion }),
          ...(toolPolicy === undefined ? {} : { toolPolicy }),
          ...(inherited?.toolCallPolicy === undefined ? {} : { toolCallPolicy: inherited.toolCallPolicy }),
        });
        await tx.doc(SubmissionModelDoc, String(admitted), { model: inheritedModel });
        if (!steer && idleBefore) {
          let nextModel = inheritedModel;
          const queued = firstQueuedUserItem(inboxBefore.items);
          if (queued !== undefined) {
            const queuedDoc = await tx.doc(SubmissionModelDoc, String(queued.id), {});
            if (queuedDoc.model) nextModel = queuedDoc.model;
          }
          if (agentBefore.model?.provider !== nextModel.provider
            || agentBefore.model?.modelId !== nextModel.id) {
            await configureConversationModel(tx, conversationId as ConversationId, nextModel);
          }
        }
        const doc = await tx.doc(PendingInputReceiptDoc, String(submissionId), null);
        // Computed own property so keys like "__proto__" stay ordinary receipt entries.
        doc.receipts = {
          ...doc.receipts,
          [request.idempotencyKey]: {
            pendingId: null,
            kind: "message",
            idempotencyKey: request.idempotencyKey,
            digest,
            inputId,
            outcome: "accepted" as const,
            at: Date.now(),
            message: { mode, submissionId: admitted },
            ...(createdSubmissionId === undefined ? {} : { createdSubmissionId }),
          },
        };
        return admitted;
      }, context);
    } catch (error) {
      if (error instanceof ConversationBusy) {
        throw new HttpError(409, "conversation is busy");
      }
      throw error;
    }
    invalidatePendingInputs(h, submissionId);
    return {
      inputId,
      ...(createdSubmissionId === undefined ? {} : { createdSubmissionId }),
    };
  }

  /** v2 §4.2 durable `/input`: deliver a decision signal or inject a message, storing receipts atomically. */
  input(id: number, request: InputRequest): Promise<{ inputId: string; createdSubmissionId?: number }> {
    return this.serial(async () => {
      request = normalizeInputRequest(request);
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "submission not found");
      const record = await sub.status(ctx);
      if (request.kind === "result") {
        const checked = validateResultInputArtifacts(request.payload);
        if (checked.error !== undefined) throw new HttpError(400, checked.error);
      }
      const digest = pendingInputDigest(request.target, request.kind, request.payload);
      const receiptDoc = await h.snapshot(PendingInputReceiptDoc, String(id), ctx);
      const receipts = receiptDoc?.receipts ?? {};
      const existing = Object.prototype.hasOwnProperty.call(receipts, request.idempotencyKey)
        ? receipts[request.idempotencyKey]
        : undefined;
      if (existing) {
        if (existing.digest === digest) {
          return {
            inputId: existing.inputId,
            ...(typeof existing.createdSubmissionId === "number"
              ? { createdSubmissionId: existing.createdSubmissionId }
              : {}),
          };
        }
        throw new HttpError(409, "idempotency key conflict");
      }
      if (request.kind === "message" && (record.status === "done" || record.status === "unanswered")) {
        throw new HttpError(409, "message input cannot target a terminal submission");
      }
      const rawTarget = (request as { target?: unknown }).target;
      const target = typeof rawTarget === "string" && rawTarget !== "" ? rawTarget : undefined;
      if (request.kind === "message" && target === undefined) {
        return await this.injectMessage(h, id, Number(record.conversationId), request, digest, ctx);
      }
      if (target === undefined) throw new HttpError(400, "target is required");
      const budgetSnap = await inspectPiRunBudget(h, id, ctx);
      const budgetState = budgetSnapshotState(budgetSnap);
      const budgetPending = budgetState?.pending as { id?: string } | undefined;
      const budgetReceipts = budgetSnap?.receipts ?? {};
      const budgetReceiptMatch = Object.prototype.hasOwnProperty.call(budgetReceipts, request.idempotencyKey)
        || Object.values(budgetReceipts).some((entry) => entry?.target === target);
      if (budgetSnap !== undefined && (budgetPending?.id === target || budgetReceiptMatch)) {
        const gate = PiRunBudget.forSubmission(h, id, ctx);
        const result = await gate.resolveInput(request);
        if (result.status !== 202) {
          if (result.status === 404) throw new HttpError(404, "pending input not found");
          if (result.status === 409) throw new HttpError(409, "input already resolved");
          throw new HttpError(400, "invalid budget input");
        }
        invalidatePendingInputs(h, id);
        return { inputId: result.inputId };
      }
      const derived = await derivePendingInputs(h, id, Number(record.conversationId), ctx);
      const match = derived.find((entry) => entry.pending.id === target);
      if (!match) {
        // Target lookup happened first; only a valid Vela pending of this submission that was
        // already resolved can answer 409, everything else (ordinary task, other submission's
        // pending, unknown id) is 404. A kind mismatch stays 400 (e.g. message at a resolved
        // non-clarification pending), which keeps "message only resolves clarification" honest.
        const resolvedKind = await this.resolvedPendingKind(h, id, target, receipts, ctx);
        if (resolvedKind === undefined) throw new HttpError(404, "pending input not found");
        if (!acceptsInputKind(resolvedKind, request.kind)) {
          throw new HttpError(
            400,
            `input kind ${request.kind} does not match pending kind ${resolvedKind}`,
          );
        }
        throw new HttpError(409, "input already resolved");
      }
      if (!acceptsInputKind(match.pendingKind, request.kind)) {
        throw new HttpError(
          400,
          `input kind ${request.kind} does not match pending kind ${match.pendingKind}`,
        );
      }
      if (match.pendingKind === "tool_recovery" && request.kind === "approve"
        && Object.hasOwn(request.payload, "arguments")) {
        throw new HttpError(400, "tool recovery approval uses the saved arguments");
      }
      if (match.argumentsLocked && request.kind === "approve" && Object.keys(request.payload).length !== 0) {
        throw new HttpError(400, "arguments cannot be changed for a tool.call policy approval");
      }
      if (match.pendingKind === "approval" && request.kind === "error" && request.payload.code !== "expired") {
        throw new HttpError(400, "input kind error does not match pending kind approval");
      }
      if (match.pendingKind === "subagent_call") {
        const budgetSnap = await inspectPiRunBudget(h, id, ctx);
        if (budgetSnap !== undefined) {
          const gate = PiRunBudget.forSubmission(h, id, ctx);
          const payload = request.payload as { budgetSettlement?: { chargedTokens?: number; chargedCostNanoUsd?: number } };
          try {
            await gate.settleChild(match.pending.id, payload.budgetSettlement);
          } catch {
            throw new HttpError(400, "invalid budget settlement");
          }
        }
      }
      if (Object.values(receipts).some((receipt) => receipt.pendingId === match.pending.id)) {
        throw new HttpError(409, "input already resolved");
      }
      const signalValue: PendingSignalValue = {
        kind: request.kind,
        idempotencyKey: request.idempotencyKey,
        payload: request.payload as unknown as ProtocolJson,
      };
      const inputId = `in_${match.pending.id}`;
      const outcome = await h.commit(async (tx) => {
        const result = await tx.signal(match.taskId as never, PendingInputSignal, match.signalKey, signalValue);
        if (result !== "delivered") return { refused: result as string };
        const doc = await tx.doc(PendingInputReceiptDoc, String(id), null);
        // Use a computed own property + whole reassignment so keys like "__proto__" become ordinary
        // own receipt entries instead of mutating the object prototype (or being rejected).
        const nextReceipts = {
          ...doc.receipts,
          [request.idempotencyKey]: {
            pendingId: match.pending.id,
            kind: request.kind,
            pendingKind: match.pendingKind,
            idempotencyKey: request.idempotencyKey,
            digest,
            inputId,
            outcome: "accepted" as const,
            at: Date.now(),
          },
        };
        doc.receipts = nextReceipts;
        return { inputId };
      }, ctx);
      if ("refused" in outcome) {
        if (outcome.refused === "not_found" && await pendingTombstoneKind(h, id, target, ctx) === undefined) {
          throw new HttpError(404, "pending input not found");
        }
        if (outcome.refused === "invalid") throw new HttpError(400, "invalid input");
        throw new HttpError(409, "input already resolved");
      }
      invalidatePendingInputs(h, id);
      return { inputId: outcome.inputId };
    });
  }

  openProgress(id: number): Promise<ProgressFeed> {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "Unknown submission");
      const record = await sub.status(ctx);
      const terminal = record.status === "done" || record.status === "unanswered";
      if (terminal) invalidatePendingInputs(h, id);
      const budgetPendingFn = this.options.runBudgetTestMode === true
        ? async () => {
            const pending = budgetPendingInput(await inspectPiRunBudget(h, id, ctx));
            return pending === undefined ? [] : [pending];
          }
        : undefined;
      const terminalReasonFn = this.options.runBudgetTestMode === true
        ? async () => budgetTerminalReason(await inspectPiRunBudget(h, id, ctx))
        : undefined;
      return new ProgressFeed(
        h, sub, record.conversationId, id, terminal, !terminal && this.pendingDerivationEnabled(),
        budgetPendingFn, terminalReasonFn,
      );
    });
  }

  /**
   * Retained tool history for one submission.
   *
   * Primary path: the conversation's `vela.tool-call-index`, filtered by `submissionIds`. Rows are
   * paged by `startedAt` and their detail documents loaded. Fallback: when no index row names this
   * submission (a conversation whose tools ran before the audit existed), derive records from the
   * transcript range `[submission.entry, submission.answer]`'s `pi.tool-result` entries; that path
   * has no nested calls and no retained details.
   */
  listToolCalls(id: number, limit: number, cursor: string | undefined): Promise<ToolCallPage> {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "submission not found");
      const record = await sub.status(ctx);
      const conversationId = record.conversationId;
      const index = await h.snapshot(ToolCallIndexDoc, conversationId, ctx);
      const matched = Array.isArray(index?.calls)
        ? index.calls.filter((entry) => entry.submissionIds.includes(id))
        : [];
      if (matched.length > 0) return this.pageFromIndex(h, conversationId, matched, limit, cursor);
      return this.pageFromTranscript(h, conversationId, record, limit, cursor);
    });
  }

  private async pageFromIndex(
    h: Harness,
    conversationId: ConversationId,
    entries: readonly ToolCallIndexEntry[],
    limit: number,
    cursor: string | undefined,
  ): Promise<ToolCallPage> {
    const { page, nextCursor } = paginateByStartedAt(entries, limit, cursor);
    const tools: ToolCallRecord[] = [];
    const seen = new Set<string>();
    for (const entry of page) {
      const doc = await h.snapshot(ToolCallDoc, conversationId, entry.taskId, ctx);
      const record = doc?.record as unknown as ToolCallRecord | undefined;
      if (!record || typeof record.callId !== "string" || seen.has(record.callId)) continue;
      seen.add(record.callId);
      tools.push(record);
    }
    return { tools, nextCursor };
  }

  private async pageFromTranscript(
    h: Harness,
    conversationId: ConversationId,
    record: { type: string; entry?: EntryId; answer?: EntryId },
    limit: number,
    cursor: string | undefined,
  ): Promise<ToolCallPage> {
    if (record.type !== "input" || record.entry === undefined) return { tools: [], nextCursor: null };
    const conversation = await h.conversation(conversationId, ctx);
    if (!conversation) return { tools: [], nextCursor: null };
    const page = await conversation.entries(
      {
        minEntryId: record.entry,
        ...(record.answer === undefined ? {} : { maxEntryId: record.answer }),
        order: "ascending",
      },
      1000,
      undefined,
      ctx,
    );
    const argsById = new Map<string, ProtocolObject>();
    for (const entry of page.items) {
      if (entry.kind !== "pi.assistant") continue;
      for (const message of entry.model ?? []) {
        const content = (message as { content?: unknown }).content;
        if (!Array.isArray(content)) continue;
        for (const item of content) {
          const call = item as { type?: unknown; id?: unknown; arguments?: unknown };
          if (call.type !== "toolCall" || typeof call.id !== "string") continue;
          argsById.set(call.id, isPlainJsonObject(call.arguments) ? call.arguments : {});
        }
      }
    }
    const records: ToolCallRecord[] = [];
    for (const entry of page.items) {
      if (entry.kind !== "pi.tool-result") continue;
      const message = (entry.model ?? [])[0] as
        | { toolCallId?: unknown; toolName?: unknown; content?: unknown; details?: unknown; usage?: unknown; isError?: unknown; durationMs?: unknown; timestamp?: unknown }
        | undefined;
      if (!message || typeof message.toolCallId !== "string") continue;
      records.push(fallbackRecord(message as Record<string, unknown>, argsById.get(message.toolCallId), entry.data));
    }
    const items = records.map((rec) => ({ startedAt: rec.startedAt, taskId: rec.callId, record: rec }));
    const { page: selected, nextCursor } = paginateByStartedAt(items, limit, cursor);
    return { tools: selected.map((item) => item.record), nextCursor };
  }

  prepareSleep() {
    return this.serial(async () => {
      const h = this.ready();
      h.resume();
      const deadline = Date.now() + 5000;
      // Opening/waking re-runs gates once; wait for that recovery to settle before deciding, while
      // treating any real running/pending work as busy immediately.
      for (;;) {
        const inspection = await h.inspect(ctx);
        let activeWork = false;
        let budgetWaiting = false;
        for (const task of inspection.tasks) {
          const status = task.record.state.status;
          if (status !== "running" && status !== "pending") continue;
          const state = task.record.state as { checkpoint?: unknown };
          const checkpoint = isPlainJsonObject(state.checkpoint) ? state.checkpoint : undefined;
          const recheckingGate = task.record.kind === "pi.tool"
            && checkpoint?.phase === "call"
            && isVelaPendingRecord(task.record);
          if (!recheckingGate) {
            if (this.options.runBudgetTestMode === true) {
              const live = await h.snapshot(LiveDoc, task.record.conversationId, ctx);
              const owner = ownerFromLive(live);
              const pending = owner === null ? undefined
                : budgetPendingInput(await inspectPiRunBudget(h, owner, ctx));
              if (pending !== undefined) {
                budgetWaiting = true;
                continue;
              }
            }
            activeWork = true;
            break;
          }
        }
        if (activeWork) {
          throw new HttpError(409, "Work remains; no external wake scheduler is configured");
        }
        if (budgetWaiting) {
          this.state = "sleeping";
          return this.health();
        }
        const wake = h.wake();
        if (!wake.active) {
          if (wake.at !== undefined) {
            const sleeping = inspection.tasks.filter((task) => task.record.state.status === "sleeping");
            const allVelaPending = sleeping.length > 0
              && sleeping.every((task) => isVelaPendingRecord(task.record));
            if (!allVelaPending) {
              throw new HttpError(409, "Work remains; no external wake scheduler is configured");
            }
          }
          break;
        }
        if (Date.now() >= deadline) {
          throw new HttpError(409, "Work remains; no external wake scheduler is configured");
        }
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      this.state = "quiescing";
      await this.dispose();
      this.state = "sleeping";
      return this.health();
    });
  }

  close() {
    return this.serial(async () => {
      this.state = "quiescing";
      try { await this.dispose(); }
      finally { this.state = "closed"; }
    });
  }

  private async dispose() {
    this.stopArtifactRetention?.();
    this.stopArtifactRetention = undefined;
    const h = this.harness;
    const p = this.pool;
    const environments = this.environments;
    this.harness = undefined;
    this.pool = undefined;
    try { await h?.close(ctx); }
    finally {
      this.toolExecutions = undefined;
      try { await p?.close(); }
      // Best-effort: kill child processes the per-conversation environments still run. A failure
      // here must never block or fail closing the runtime.
      finally { await environments?.cleanup(ctx); }
    }
  }
}
