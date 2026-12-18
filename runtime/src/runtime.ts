import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import {
  AssistantEntry, Harness, defineDocFamily,
  type Conversation, type ConversationId, type SubmissionId,
} from "@earendil-works/pi-durable";
import { createPostgresStoragePool, type PostgresStoragePool } from "pi-durable-pg";
import type { PoolConfig } from "pg";
import { assertModelCredentials, selectedModel, type ModelSelection } from "./llm.js";
import { deterministicDependencies, type EventSink, type Hold } from "./deterministic.js";

export class HttpError extends Error {
  constructor(public status: number, message: string) { super(message); }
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
        try {
          this.harness = await Harness.open(storage, {
            ...deterministicDependencies(this.options.hold, this.options.event ?? (() => {})),
          }, ctx);
        } catch (error) {
          await storage.close(ctx);
          throw error;
        }
        const h = this.harness;
        const selection = selectedModel();
        this.selection = selection;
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
    this.harness = undefined;
    this.pool = undefined;
    try { await h?.close(ctx); }
    finally { await p?.close(); }
  }
}
