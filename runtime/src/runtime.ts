import { BACKGROUND_CONTEXT as ctx, type Context } from "@earendil-works/chord/context";
import {
  AssistantEntry, Harness, LiveDoc, defineDocFamily,
  type Conversation, type ConversationId, type DocumentWatch, type EnvTarget,
  type LiveState, type Registry, type Submission, type SubmissionId, type ToolSlot,
} from "@earendil-works/pi-durable";
import type { ExecutionEnv } from "@earendil-works/pi-durable/env";
import { NodeExecutionEnv } from "@earendil-works/pi-durable/env/node";
import { createModels, type MutableModels } from "@earendil-works/pi-ai/models";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { createPostgresStoragePool, type PostgresStoragePool } from "pi-durable-pg";
import type { PoolConfig } from "pg";
import { workspaceRoot } from "./config.js";
import { assertModelCredentials, DETERMINISTIC_PROVIDER, installConfiguredProviders, selectedModel, type ModelSelection } from "./llm.js";
import { deterministicDependencies, type EventSink, type Hold } from "./deterministic.js";
import { createProductionRegistry } from "./tools.js";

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
          shellEnv: process.env,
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

export interface ProgressTool {
  callId: string;
  name: string;
  status: ToolSlot["status"];
  output?: string;
  droppedBytes?: number;
  droppedLines?: number;
  elapsedMs?: number;
}

export interface ProgressSnapshot {
  seq: number;
  submissionId: number;
  state: "running" | "waiting";
  thinking: string;
  text: string;
  tools: ProgressTool[];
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
  const message = live?.generation?.message as unknown as
    { content?: ReadonlyArray<Record<string, unknown>> } | undefined;
  if (Array.isArray(message?.content)) {
    for (const item of message.content) {
      if (!item || typeof item !== "object") continue;
      if (item.type === "thinking" && typeof item.thinking === "string") thinking += item.thinking;
      else if (item.type === "text" && typeof item.text === "string") text += item.text;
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
    tools.push(entry);
  }

  return {
    seq, submissionId, state: "running", thinking, text, tools,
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
    const snapshot = progressSnapshot(live, this.submissionId, this.sequence + 1, this.elapsed, Date.now());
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
    if (this.isStopped()) return;
    this.state = "stopped";
    const watch = this.watch;
    this.watch = undefined;
    try { await watch?.stop(); } catch { /* ignore */ }
    this.listeners?.onEnd();
  }
}

export const DEFAULT_AGGREGATE_ID = "default";
const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

export function isValidAggregateId(value: unknown): value is string {
  return typeof value === "string" && AGGREGATE_ID_PATTERN.test(value);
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

export class AgentRuntime {
  private pool?: PostgresStoragePool;
  private harness?: Harness;
  private state: "closed" | "opening" | "ready" | "quiescing" | "sleeping" | "failed" = "closed";
  private tail: Promise<unknown> = Promise.resolve();
  private epoch?: number;
  private selection?: ModelSelection;
  private environments?: ExecutionEnvironmentFactory;
  private dependencies?: Promise<{ models: MutableModels; registry: Registry }>;

  constructor(private options: {
    connection: PoolConfig;
    schema: string;
    harnessId: string;
    leaseDurationMs?: number;
    hold?: Hold;
    event?: EventSink;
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
    const pending = (async () => {
      if (selection.provider === DETERMINISTIC_PROVIDER) {
        return deterministicDependencies(this.options.hold, this.options.event ?? (() => {}));
      }
      const models = createModels();
      installConfiguredProviders(models);
      return { models, registry: await createProductionRegistry() };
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

  submit(requestId: string, prompt: string, aggregateId: string = DEFAULT_AGGREGATE_ID) {
    return this.serial(async () => {
      if (!isValidAggregateId(aggregateId)) throw new HttpError(400, "invalid aggregateId");
      const h = this.ready();
      const conversation = aggregateId === DEFAULT_AGGREGATE_ID
        ? await h.root(ctx)
        : await this.aggregateConversation(h, aggregateId);
      const sub = await conversation.submit({
        type: "input", content: prompt, requestId, whenBusy: "followUp",
      }, ctx);
      // submit resolves after durable admission; no wait for the model here.
      return { submissionId: sub.id, requestId };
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
      if (record.status === "done" && record.type === "input") {
        const answer = await h.commit((tx) => tx.entry(AssistantEntry, record.answer), ctx);
        return { ...record, answerEntry: answer };
      }
      return record;
    });
  }

  openProgress(id: number): Promise<ProgressFeed> {
    return this.serial(async () => {
      const h = this.ready();
      const sub = await h.submission(id as SubmissionId, ctx);
      if (!sub) throw new HttpError(404, "Unknown submission");
      const record = await sub.status(ctx);
      const terminal = record.status === "done" || record.status === "unanswered";
      return new ProgressFeed(h, sub, record.conversationId, id, terminal);
    });
  }

  prepareSleep() {
    return this.serial(async () => {
      const h = this.ready();
      const wake = h.wake();
      // No external alarm service in stage 1: refuse sleeping with any outstanding work.
      if (wake.active || wake.at !== undefined) {
        throw new HttpError(409, "Work remains; no external wake scheduler is configured");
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
