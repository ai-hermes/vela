import { BACKGROUND_CONTEXT as ctx, type Context } from "@earendil-works/chord/context";
import {
  AssistantEntry, Harness, LiveDoc, defineDocFamily,
  type Conversation, type ConversationId, type Cursor, type DocumentWatch, type EntryRecord, type EnvTarget,
  type EntryId, type LiveState, type Registry, type Submission, type SubmissionId, type TaskId, type ToolSlot,
} from "@earendil-works/pi-durable";
import type { ExecutionEnv } from "@earendil-works/pi-durable/env";
import { NodeExecutionEnv } from "@earendil-works/pi-durable/env/node";
import { createModels, type MutableModels } from "@earendil-works/pi-ai/models";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { createPostgresStoragePool, type PostgresStoragePool } from "pi-durable-pg";
import type { PoolConfig } from "pg";
import { workspaceRoot } from "./config.js";
import { sanitizedShellEnv } from "./safe-env.js";
import { assertModelCredentials, DETERMINISTIC_PROVIDER, installConfiguredProviders, selectedModel, type ModelSelection } from "./llm.js";
import { deterministicDependencies, type EventSink, type Hold } from "./deterministic.js";
import { createProductionRegistry } from "./tools.js";
import {
  DEFAULT_AGGREGATE_ID,
  isValidAggregateId,
  validateConfigRef,
  type CancelRequest,
  type CancelState,
  type ConfigRef,
  type InputRequest,
  type PendingInput,
  type PendingInputKind,
  type ProtocolJson,
  type ProtocolObject,
  type RunUsage,
  type ToolCallDiagnostic,
  type ToolCallPage,
  type ToolCallRecord,
} from "./protocol.js";
import {
  acceptsInputKind,
  callIdFromTaskInput,
  createPendingExtension,
  derivePendingInputs,
  invalidatePendingInputs,
  isVelaPendingRecord,
  PendingInputReceiptDoc,
  PendingInputSignal,
  pendingInputDigest,
  taskToolCallName,
  type PendingSignalValue,
} from "./pending.js";
import { canonicalizeExtensionToolSchemas } from "./tool-schema.js";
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
  status: ToolSlot["status"];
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
): ProgressSnapshot {
  const running = Array.isArray(live?.run?.inputs)
    && live.run.inputs.some((input) => Number(input) === submissionId);
  if (!running) {
    return {
      seq, submissionId, state: "waiting", thinking: "", text: "", tools: [],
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

  const executing = slots.some((slot) => slot.status === "running")
    || (Array.isArray(live?.nestedTools) && live.nestedTools.some((slot) => slot.status === "running"));
  const state: ProgressSnapshot["state"] = pendingInputs.length > 0 && !executing ? "interrupted" : "running";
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

  constructor(
    private readonly h: Harness,
    private readonly sub: Submission,
    private readonly conversationId: ConversationId,
    private readonly submissionId: number,
    private terminal: boolean,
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
          try {
            const derived = await derivePendingInputs(this.h, this.submissionId, Number(this.conversationId), ctx);
            pending = derived.map((entry) => entry.pending);
          } catch {
            pending = [];
          }
          if (this.isStopped() || !this.listeners) break;
          this.emitNow(queued, pending);
        }
      } finally {
        this.flushing = false;
      }
    })();
  }

  private emitNow(live: Readonly<LiveState>, pendingInputs: PendingInput[]): void {
    if (this.state === "stopped" || !this.listeners) return;
    const snapshot = progressSnapshot(
      live,
      this.submissionId,
      this.sequence + 1,
      this.elapsed,
      Date.now(),
      pendingInputs,
    );
    if (snapshot.state === "waiting" && this.sawRunning) {
      // The run this connection was following has ended. Do not flash "waiting"
      // after the answer: keep the last running snapshot until the status poll
      // closes the stream (the terminal request frame is authoritative).
      return;
    }
    this.sequence += 1;
    if (snapshot.state === "running") this.sawRunning = true;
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
        const live = await this.readLive();
        if (this.isStopped()) return;
        if (live) this.emit(live, true);
        else if (this.lastLiveSignature === undefined) this.emit({} as Readonly<LiveState>, true);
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
    arguments: args ?? {},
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
 * Session-scoped config reference for one submission (v2 §7.3 echo). Keyed by the numeric
 * submission id as a string; the session document scope partitions by harness id.
 */
const SubmissionConfigDoc = defineDocFamily<{ revisionId: string; digest: string }, null>({
  kind: "vela.submission-config",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ revisionId: "", digest: "" }),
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

export class AgentRuntime {
  private pool?: PostgresStoragePool;
  private harness?: Harness;
  private state: "closed" | "opening" | "ready" | "quiescing" | "sleeping" | "failed" = "closed";
  private tail: Promise<unknown> = Promise.resolve();
  private epoch?: number;
  private selection?: ModelSelection;
  private environments?: ExecutionEnvironmentFactory;
  private dependencies?: Promise<{ models: MutableModels; registry: Registry }>;
  private readonly cancels = new Map<number, Promise<CancelState>>();

  constructor(private options: {
    connection: PoolConfig;
    schema: string;
    harnessId: string;
    leaseDurationMs?: number;
    hold?: Hold;
    event?: EventSink;
    approvalTools?: readonly string[];
    durablePending?: boolean;
  }) {}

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
    const pending = (async () => {
      if (selection.provider === DETERMINISTIC_PROVIDER) {
        const dependencies = deterministicDependencies(this.options.hold, this.options.event ?? (() => {}));
        if (approvalTools.length > 0 || durablePending) {
          dependencies.registry.install(canonicalizeExtensionToolSchemas(
            createPendingExtension({ approvalTools, durablePending }),
          ));
        }
        return dependencies;
      }
      const models = createModels();
      installConfiguredProviders(models);
      return { models, registry: await createProductionRegistry({ approvalTools, durablePending }) };
    })();
    pending.catch(() => { if (this.dependencies === pending) this.dependencies = undefined; });
    this.dependencies = pending;
    return pending;
  }

  health() {
    return { state: this.state, harnessId: this.options.harnessId, epoch: this.epoch };
  }

  open() {
    return this.serial(async () => {
      if (this.state === "ready") return this.health();
      if (this.harness || this.pool) await this.dispose();
      this.state = "opening";
      try {
        this.pool = await createPostgresStoragePool(this.options.connection, {
          schema: this.options.schema,
          autoMigrate: false,
          leaseDurationMs: this.options.leaseDurationMs ?? 30000,
          ownerId: `runtime-${process.pid}`,
          lockTimeoutMs: 0,
        });
        const storage = await this.pool.open(this.options.harnessId);
        this.epoch = storage.fencingToken;
        const selection = selectedModel();
        this.selection = selection;
        const environments = this.environments ??= createExecutionEnvironments();
        let harness: Harness;
        try {
          harness = await Harness.open(storage, {
            ...(await this.dependencyBundle(selection)),
            env: (target) => environments.get(target),
          }, ctx);
        } catch (error) {
          await storage.close(ctx);
          throw error;
        }
        this.harness = harness;
        const h = harness;
        const root = await h.root(ctx, {
          agent: { model: { provider: selection.provider, modelId: selection.modelId } },
        });
        // root() only applies options when creating the root. An explicit
        // operator selection also migrates an existing durable conversation.
        await this.ensureConversationModel(root, selection);
        this.state = "ready";
        void h.closed.then(() => {
          if (this.harness === h && this.state === "ready") this.state = "failed";
        });
        h.resume();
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

  submit(
    requestId: string,
    prompt: string,
    aggregateId: string = DEFAULT_AGGREGATE_ID,
    config?: ConfigRef,
  ) {
    return this.serial(async () => {
      if (!isValidAggregateId(aggregateId)) throw new HttpError(400, "invalid aggregateId");
      if (config !== undefined) {
        const checked = validateConfigRef(config);
        if (checked.error !== undefined) throw new HttpError(400, checked.error);
      }
      const h = this.ready();
      const conversation = aggregateId === DEFAULT_AGGREGATE_ID
        ? await h.root(ctx)
        : await this.aggregateConversation(h, aggregateId);
      const draft = {
        type: "input", content: prompt, requestId, whenBusy: "followUp",
      } as const;
      let submissionId: number;
      if (config === undefined) {
        const sub = await conversation.submit(draft, ctx);
        submissionId = sub.id;
      } else {
        // Admit the submission and persist the §7.3 config reference in the
        // same commit so a crash cannot leave an admitted submission without
        // its audit/echo config (or vice versa).
        submissionId = await h.commit(async (tx) => {
          const id = await conversation.admit(tx, draft);
          const doc = await tx.doc(SubmissionConfigDoc, String(id), null);
          // A duplicate requestId returns the existing submission; keep its
          // first-admission config reference (echo mode does not compare).
          if (!doc.revisionId && !doc.digest) {
            doc.revisionId = config.revisionId;
            doc.digest = config.digest;
          }
          return id;
        }, ctx);
      }
      // submit resolves after durable admission; no wait for the model here.
      return { submissionId, requestId };
    });
  }

  /**
   * Resolve the durable conversation for a non-default aggregateId, creating it (and its mapping) atomically in one
   * commit on first use. Admission is serialized per runtime and one process owns the harness lease, so concurrent
   * requests for the same aggregate cannot mint two conversations.
   */
  private async aggregateConversation(h: Harness, aggregateId: string): Promise<Conversation> {
    const selection = this.selection ?? selectedModel();
    const mapped = await h.snapshot(AggregateConversationDoc, aggregateId, ctx);
    if (mapped !== undefined) {
      const existing = await h.conversation(mapped.conversationId as ConversationId, ctx);
      if (existing) return this.ensureConversationModel(existing, selection);
    }
    const created = await h.createConversation({
      ownership: { kind: "ownerless" },
      agent: { model: { provider: selection.provider, modelId: selection.modelId } },
      init: async (tx, conversationId) => {
        const draft = await tx.doc(AggregateConversationDoc, aggregateId, 0);
        draft.conversationId = conversationId;
      },
    }, ctx);
    return this.ensureConversationModel(created, selection);
  }

  /** Same model policy as the root conversation: select on creation, migrate when explicitly configured. */
  private async ensureConversationModel(
    conversation: Conversation,
    selection: ModelSelection,
  ): Promise<Conversation> {
    let effective = (await conversation.agent(ctx)).model;
    if (selection.explicitlyConfigured) {
      if (effective?.provider !== selection.provider || effective.modelId !== selection.modelId) {
        await conversation.configure({
          model: { provider: selection.provider, modelId: selection.modelId },
        }, ctx);
        effective = { provider: selection.provider, modelId: selection.modelId };
      }
    }
    if (effective) assertModelCredentials(effective);
    return conversation;
  }

  query(id: number) {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "Unknown submission");
      const record = await sub.status(ctx);
      const storedConfig = await h.snapshot(SubmissionConfigDoc, String(id), ctx);
      const config = storedConfig && storedConfig.revisionId && storedConfig.digest
        ? { revisionId: storedConfig.revisionId, digest: storedConfig.digest }
        : undefined;
      const out: Record<string, unknown> = {
        ...record,
        ...(config === undefined ? {} : { config }),
      };
      if (record.status === "done" || record.status === "unanswered") {
        // Terminal submissions never expose pending again; release the derived-pending cache entry.
        invalidatePendingInputs(h, id);
      } else {
        const pending = await derivePendingInputs(h, id, Number(record.conversationId), ctx);
        if (pending.length > 0) out.pendingInputs = pending.map((entry) => entry.pending);
      }
      if (record.status === "done" && record.type === "input") {
        const answer = await h.commit((tx) => tx.entry(AssistantEntry, record.answer), ctx);
        out.answerEntry = answer;
      }
      if (record.status === "done" && record.type === "input"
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
      return out;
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
   * Whether a finished tool task belongs to this submission. Terminal task records carry no
   * checkpoint/memos, so use the retained ToolCallIndex (submissionIds) first, then the
   * submission's transcript range as a fallback. Conservative: unknown ownership → false (404).
   */
  private async terminalTaskOwnedBySubmission(
    h: Harness,
    submissionId: number,
    record: { conversationId: ConversationId; entry?: unknown; answer?: unknown },
    taskId: number,
    callId: string | null,
    context: Context,
  ): Promise<boolean> {
    const index = await h.snapshot(ToolCallIndexDoc, record.conversationId, context);
    if (Array.isArray(index?.calls)) {
      const matches = index.calls.filter((entry) =>
        entry.taskId === String(taskId) || (callId !== null && entry.callId === callId));
      if (matches.length > 0) return matches.some((entry) => entry.submissionIds.includes(submissionId));
    }
    if (callId === null || typeof record.entry !== "number") return false;
    const conversation = await h.conversation(record.conversationId, context);
    if (!conversation) return false;
    const hasAnswer = typeof record.answer === "number";
    let cursor: Cursor | undefined;
    let pages = 0;
    while (pages < 10) {
      pages += 1;
      const page = await conversation.entries({
        minEntryId: record.entry as never,
        ...(hasAnswer ? { maxEntryId: record.answer as never } : {}),
        order: "ascending",
      }, 1000, cursor, context);
      for (const entry of page.items) {
        if (!hasAnswer && entry.id !== record.entry && entry.kind === "pi.user") {
          return false;
        }
        if (!AssistantEntry.is(entry)) continue;
        for (const message of entry.model ?? []) {
          const content = (message as { content?: unknown }).content;
          if (!Array.isArray(content)) continue;
          for (const item of content) {
            const call = item as { type?: unknown; id?: unknown };
            if (call.type === "toolCall" && call.id === callId) return true;
          }
        }
      }
      cursor = page.next;
      if (cursor === undefined) break;
    }
    return false;
  }

  /**
   * Resolve whether a target id names a Vela pending of this submission that is already resolved
   * (by another `/input` receipt or by cancellation of a pending task). Returns undefined when the
   * target is not a Vela pending of this submission, which maps to 404.
   */
  private async resolvedPendingKind(
    h: Harness,
    submissionId: number,
    record: { conversationId: ConversationId; entry?: unknown; answer?: unknown },
    target: string,
    receipts: Readonly<Record<string, { pendingId: string; pendingKind?: PendingInputKind }>>,
    context: Context,
  ): Promise<PendingInputKind | undefined> {
    const receipt = Object.values(receipts).find((entry) => entry.pendingId === target);
    if (receipt?.pendingKind !== undefined) return receipt.pendingKind;
    if (this.options.durablePending !== true) return undefined;
    const taskIdMatch = /^pi_(\d+)$/.exec(target);
    if (!taskIdMatch) return undefined;
    const task = await h.getTask(Number(taskIdMatch[1]) as never, context);
    if (!task || task.kind !== "pi.tool" || task.conversationId !== record.conversationId) return undefined;
    const status = task.state.status;
    if (status !== "terminal" && status !== "completing") return undefined;
    const callId = callIdFromTaskInput(task.input);
    if (!(await this.terminalTaskOwnedBySubmission(h, submissionId, record, task.id, callId, context))) {
      return undefined;
    }
    const name = await taskToolCallName(h, task, context);
    if (name === "call_agent") return "subagent_call";
    if (name === "wait_for_event") return "event";
    if (name !== undefined && (this.options.approvalTools ?? []).includes(name)) return "tool_approval";
    return undefined;
  }

  /** v2 §4.2 durable `/input`: deliver a decision signal and store its receipt atomically. */
  input(id: number, request: InputRequest): Promise<{ inputId: string }> {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "submission not found");
      const record = await sub.status(ctx);
      const digest = pendingInputDigest(request.target, request.kind, request.payload);
      const receiptDoc = await h.snapshot(PendingInputReceiptDoc, String(id), ctx);
      const receipts = receiptDoc?.receipts ?? {};
      const existing = Object.prototype.hasOwnProperty.call(receipts, request.idempotencyKey)
        ? receipts[request.idempotencyKey]
        : undefined;
      if (existing) {
        if (existing.digest === digest) return { inputId: existing.inputId };
        throw new HttpError(409, "idempotency key conflict");
      }
      const rawTarget = (request as { target?: unknown }).target;
      const target = typeof rawTarget === "string" && rawTarget !== "" ? rawTarget : undefined;
      if (request.kind === "message" && target === undefined) {
        throw new HttpError(400, "message input is not supported");
      }
      if (target === undefined) throw new HttpError(400, "target is required");
      const derived = await derivePendingInputs(h, id, Number(record.conversationId), ctx);
      const match = derived.find((entry) => entry.pending.id === target);
      if (!match) {
        // Target lookup happened first; only a valid Vela pending of this submission that was
        // already resolved can answer 409, everything else (ordinary task, other submission's
        // pending, unknown id) is 404.
        const resolvedKind = await this.resolvedPendingKind(h, id, record, target, receipts, ctx);
        if (resolvedKind === undefined) throw new HttpError(404, "pending input not found");
        if (request.kind === "message" || request.kind === "custom") {
          throw new HttpError(400, `${request.kind} input is not supported`);
        }
        if (!acceptsInputKind(resolvedKind, request.kind)) {
          throw new HttpError(
            400,
            `input kind ${request.kind} does not match pending kind ${resolvedKind}`,
          );
        }
        throw new HttpError(409, "input already resolved");
      }
      if (request.kind === "message" || request.kind === "custom") {
        throw new HttpError(400, `${request.kind} input is not supported`);
      }
      if (!acceptsInputKind(match.pendingKind, request.kind)) {
        throw new HttpError(
          400,
          `input kind ${request.kind} does not match pending kind ${match.pendingKind}`,
        );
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
        doc.receipts[request.idempotencyKey] = {
          pendingId: match.pending.id,
          kind: request.kind,
          pendingKind: match.pendingKind,
          idempotencyKey: request.idempotencyKey,
          digest,
          inputId,
          outcome: "accepted",
          at: Date.now(),
        };
        return { inputId };
      }, ctx);
      if ("refused" in outcome) {
        if (outcome.refused === "not_found") throw new HttpError(404, "pending input not found");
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
      return new ProgressFeed(h, sub, record.conversationId, id, terminal);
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
        for (const task of inspection.tasks) {
          const status = task.record.state.status;
          if (status !== "running" && status !== "pending") continue;
          const state = task.record.state as { checkpoint?: unknown };
          const checkpoint = isPlainJsonObject(state.checkpoint) ? state.checkpoint : undefined;
          const recheckingGate = task.record.kind === "pi.tool"
            && checkpoint?.phase === "call"
            && isVelaPendingRecord(task.record);
          if (!recheckingGate) {
            activeWork = true;
            break;
          }
        }
        if (activeWork) {
          throw new HttpError(409, "Work remains; no external wake scheduler is configured");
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
    const h = this.harness;
    const p = this.pool;
    const environments = this.environments;
    this.harness = undefined;
    this.pool = undefined;
    try { await h?.close(ctx); }
    finally {
      try { await p?.close(); }
      // Best-effort: kill child processes the per-conversation environments still run. A failure
      // here must never block or fail closing the runtime.
      finally { await environments?.cleanup(ctx); }
    }
  }
}
