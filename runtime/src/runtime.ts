import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { AssistantEntry, Harness, type SubmissionId } from "@earendil-works/pi-durable";
import { createPostgresStoragePool, type PostgresStoragePool } from "pi-durable-pg";
import type { PoolConfig } from "pg";
import { assertModelCredentials, selectedModel } from "./agentgateway.js";
import { deterministicDependencies, type EventSink, type Hold } from "./deterministic.js";

export class HttpError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

export class AgentRuntime {
  private pool?: PostgresStoragePool;
  private harness?: Harness;
  private state: "closed" | "opening" | "ready" | "quiescing" | "sleeping" | "failed" = "closed";
  private tail: Promise<unknown> = Promise.resolve();
  private epoch?: number;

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
        const root = await h.root(ctx, {
          agent: { model: { provider: selection.provider, modelId: selection.modelId } },
        });
        // root() only applies options when creating the root. An explicit
        // operator selection also migrates an existing durable conversation.
        let effective = (await root.agent(ctx)).model;
        if (selection.explicitlyConfigured) {
          const current = effective;
          if (current?.provider !== selection.provider || current.modelId !== selection.modelId) {
            await root.configure({
              model: { provider: selection.provider, modelId: selection.modelId },
            }, ctx);
            effective = { provider: selection.provider, modelId: selection.modelId };
          }
        }
        if (effective) assertModelCredentials(effective);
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

  submit(requestId: string, prompt: string) {
    return this.serial(async () => {
      const root = await this.ready().root(ctx);
      const sub = await root.submit({
        type: "input", content: prompt, requestId, whenBusy: "followUp",
      }, ctx);
      // submit resolves after durable admission; no wait for the model here.
      return { submissionId: sub.id, requestId };
    });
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
