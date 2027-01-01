import { randomUUID } from "node:crypto";
import type { Context as ChordContext } from "@earendil-works/chord/context";
import type {
  Api, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, Context, Model, UserMessage,
} from "@earendil-works/pi-ai";
import { defineDocFamily, type Harness } from "@earendil-works/pi-durable";
import { pendingInputDigest } from "./pending.js";
import type { InputRequest } from "./protocol.js";
import { RunBudget, type ModelBudgetRequest, type ModelOutcome, type RunBudgetConfig } from "./run-budget.js";
import { lookupPrice, type PricingRef, type PricingTable } from "./run-budget-pricing.js";

const BudgetDoc = defineDocFamily<{ snapshot: string }, null>({
  kind: "vela.pi-run-budget", version: 1, scope: "session", family: true,
  initial: () => ({ snapshot: "" }), checkpointWhen: () => true,
});

type Terminal = { status: "unanswered"; reason: "budget_exhausted" | "pricing_unavailable"; firstExhaustion: boolean };
export async function inspectPiRunBudget(
  harness: Pick<Harness, "snapshot">, submissionId: number, context: ChordContext,
): Promise<PiRunBudgetSnapshot | undefined> {
  const doc = await harness.snapshot(BudgetDoc, String(submissionId), context);
  return doc?.snapshot ? JSON.parse(doc.snapshot) as PiRunBudgetSnapshot : undefined;
}
type Finished = { status: "completed"; message: AssistantMessage }
  | { status: "interrupted"; message?: AssistantMessage } | Terminal;
type Waiting = { callId: string; createdAt: number };
type Accepted = { status: 202; inputId: string; resumeCallId: string };

export type PiRunBudgetSnapshot = {
  budget: string;
  // The engine keeps the pinned prices too. This copy distinguishes a missing quote from exhaustion.
  prices: PricingTable;
  active?: { id: string; clipped: boolean };
  turns: Record<string, Finished>;
  waiting?: Waiting;
  terminal?: Terminal;
  resumeMessage?: UserMessage;
  receipts: Record<string, { target: string; digest: string; response: Accepted }>;
};

export interface PiRunBudgetStore {
  /** Serialize updates for one submission under its executor fence. Commit before returning. */
  transact<T>(update: (state: PiRunBudgetSnapshot | undefined) =>
    { snapshot: PiRunBudgetSnapshot; result: T } | Promise<{ snapshot: PiRunBudgetSnapshot; result: T }>): Promise<T>;
}

type PreparedTurn = Pick<ModelBudgetRequest, "messages" | "toolSchemas"> & {
  bounds: NonNullable<ModelBudgetRequest["bounds"]>;
  /** Send the verified payload once with the supplied cap for all billed output, including reasoning. */
  invoke(options: { maxTokens: number; maxRetries: 0 }): AssistantMessageEventStream | AssistantMessage | Promise<AssistantMessage>;
};

type Turn = {
  /** Stable attempt identity. A retry after an interrupted attempt must have a fresh identity. */
  callId: string;
  model: Model<Api>;
  context: Context;
  /** Prepare the final text request, including framing, schemas and any provider-added input.
   * Return undefined if the route cannot bound that input or enforce the billed output cap. */
  prepare(context: Context): PreparedTurn | undefined;
  onEvent?(event: Exclude<AssistantMessageEvent, { type: "done" | "error" }>): void;
};

function retained<T>(records: Record<string, T>, key: string): T | undefined {
  return Object.hasOwn(records, key) ? records[key] : undefined;
}

function replay(result: Finished): Finished {
  return result.status === "unanswered" ? { ...result, firstExhaustion: false } : result;
}

function outcome(message: AssistantMessage | undefined): ModelOutcome {
  if (!message) return { kind: "unknown" };
  const { input, output, cacheRead, cacheWrite, reasoning, totalTokens } = message.usage;
  const inputTokens = input + cacheRead + cacheWrite;
  // Pi starts with all-zero usage even if no provider usage event arrives.
  if (![input, output, cacheRead, cacheWrite, reasoning ?? 0, totalTokens].every((n) => Number.isSafeInteger(n) && n >= 0)
    || totalTokens === 0 || inputTokens + output !== totalTokens || (reasoning ?? 0) > output) {
    return { kind: "unknown" };
  }
  return { kind: "usage", finishReason: message.stopReason, usage: {
    inputTokens, outputTokens: output, cachedInputTokens: cacheRead, reasoningTokens: reasoning,
  } };
}

export class PiRunBudget {
  constructor(private readonly store: PiRunBudgetStore) {}

  static forSubmission(harness: Pick<Harness, "commit">, submissionId: number, context: ChordContext) {
    return new PiRunBudget({ transact: (update) => harness.commit(async (tx) => {
      const doc = await tx.doc(BudgetDoc, String(submissionId), null);
      const { snapshot, result } = await update(doc.snapshot ? JSON.parse(doc.snapshot) : undefined);
      doc.snapshot = JSON.stringify(snapshot);
      return result;
    }, context) });
  }

  /** Load the validated table for this exact pricing reference only on first admission. */
  admit(config: RunBudgetConfig & { pricing: PricingRef }, loadPrices: (ref: PricingRef) => PricingTable | undefined | Promise<PricingTable | undefined>) {
    return this.store.transact(async (state) => {
      if (state) return { snapshot: state, result: { replayed: true, pricing: RunBudget.restore(state.budget).pricingRef } };
      const prices = await loadPrices(config.pricing);
      if (!prices) throw new Error("budget pricing snapshot unavailable");
      const run = RunBudget.create(config, { ref: config.pricing, table: prices });
      return {
        snapshot: { budget: run.serialize(), prices, turns: {}, receipts: {} },
        result: { replayed: false, pricing: run.pricingRef },
      };
    });
  }

  inspect() {
    return this.transact((state, run) => ({
      limits: run.limits, generation: run.generation, charged: run.ownCharge, boundViolation: run.boundViolation,
      pending: run.pending && this.pendingView(run.pending, state.waiting!),
      terminalReason: state.terminal?.reason,
      activeCallId: state.active?.id,
    }));
  }

  activeCallId() {
    return this.transact((state) => state.active?.id);
  }

  takeResumeMessage() {
    return this.transact((state) => {
      const message = state.resumeMessage;
      delete state.resumeMessage;
      return message;
    });
  }

  pendingWire() {
    return this.transact((state, run) => {
      const pending = run.pending;
      if (!pending) return undefined;
      return {
        id: pending.id,
        arguments: { current: pending.current, ceiling: pending.ceiling, minimum: pending.minimum },
        createdAt: state.waiting?.createdAt ?? Date.now(),
      };
    });
  }

  beginModel(
    callId: string,
    model: Pick<Model<Api>, "provider" | "id" | "maxTokens">,
    messages: readonly string[],
    toolSchemas: readonly string[],
    bounds: ModelBudgetRequest["bounds"],
  ) {
    return this.transact((state, run) => {
      const existing = retained(state.turns, callId);
      if (existing) return replay(existing);
      if (state.terminal) return replay(state.terminal);
      if (state.active) return { status: "in_flight" } as const;
      const pending = run.pending;
      if (pending) return { status: "budget_pending", pending: this.pendingWireView(pending, state.waiting!), firstExhaustion: false } as const;
      if (run.limits.maxTokens === undefined && !lookupPrice(state.prices, model.provider, model.id)) {
        state.terminal = { status: "unanswered", reason: "pricing_unavailable", firstExhaustion: false };
        return state.terminal;
      }
      const result = run.reserveModel({
        callId, pendingId: `budget-${run.generation}`, provider: model.provider, model: model.id,
        messages, toolSchemas, bounds,
      });
      switch (result.status) {
        case "allowed":
          state.active = { id: callId, clipped: result.maxOutputTokens < (bounds?.maxOutputTokens ?? result.maxOutputTokens) };
          if (result.missingPriceWarning) console.warn(JSON.stringify({ event: "run_budget_pricing_unavailable", provider: model.provider, model: model.id }));
          return result;
        case "budget_pending":
          state.waiting = { callId, createdAt: Date.now() };
          if (result.firstExhaustion) console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
          return { ...result, pending: this.pendingWireView(result.pending, state.waiting) };
        case "budget_exhausted":
          state.terminal = { status: "unanswered", reason: "budget_exhausted", firstExhaustion: result.firstExhaustion };
          if (result.firstExhaustion) console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
          return state.terminal;
        default:
          return result;
      }
    });
  }

  completeTurn(callId: string, message: AssistantMessage) {
    return this.finish(callId, message);
  }

  private pendingWireView(pending: NonNullable<RunBudget["pending"]>, _waiting: Waiting) {
    return { id: pending.id, current: pending.current, ceiling: pending.ceiling, minimum: pending.minimum };
  }

  private transact<T>(update: (state: PiRunBudgetSnapshot, run: RunBudget) => T) {
    return this.store.transact((state) => {
      if (!state) throw new Error("Pi run budget has not been admitted");
      const run = RunBudget.restore(state.budget);
      const result = update(state, run);
      state.budget = run.serialize();
      return { snapshot: state, result };
    });
  }

  async runTurn(turn: Turn) {
    const { callId, model } = turn;
    const gate = await this.transact((state, run) => {
      const existing = retained(state.turns, callId);
      if (existing) return replay(existing);
      if (state.terminal) return replay(state.terminal);
      if (state.active) return { status: "in_flight" } as const;
      const pending = run.pending;
      if (pending) return { status: "budget_pending", pending: this.pendingView(pending, state.waiting!), firstExhaustion: false } as const;

      if (run.limits.maxTokens === undefined && !lookupPrice(state.prices, model.provider, model.id)) {
        return state.terminal = { status: "unanswered", reason: "pricing_unavailable", firstExhaustion: false };
      }
      const context = this.contextFor(turn.context, state.resumeMessage);
      const image = context.messages.some(({ content }) => Array.isArray(content) && content.some((part) => part.type === "image"));
      const prepared = image ? undefined : turn.prepare(context);
      const bounds = prepared && { ...prepared.bounds, maxOutputTokens: Math.min(model.maxTokens, prepared.bounds.maxOutputTokens) };
      const result = run.reserveModel({
        callId, pendingId: `budget-${run.generation}`, provider: model.provider, model: model.id,
        messages: prepared?.messages ?? [], toolSchemas: prepared?.toolSchemas ?? [],
        bounds,
      });
      switch (result.status) {
        case "allowed":
          state.active = { id: callId, clipped: result.maxOutputTokens < bounds!.maxOutputTokens };
          return { ...result, prepared: prepared! };
        case "budget_pending":
          state.waiting = { callId, createdAt: Date.now() };
          if (result.firstExhaustion) console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
          return { ...result, pending: this.pendingView(result.pending, state.waiting) };
        case "budget_exhausted":
          state.terminal = { status: "unanswered", reason: "budget_exhausted", firstExhaustion: result.firstExhaustion };
          if (result.firstExhaustion) console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
          return state.terminal;
        default:
          return result;
      }
    });
    if (gate.status !== "allowed") return gate;

    if (gate.missingPriceWarning) console.warn(JSON.stringify({ event: "run_budget_pricing_unavailable", provider: model.provider, model: model.id }));
    let message: AssistantMessage | undefined;
    let partial: AssistantMessage | undefined;
    try {
      const response = await gate.prepared.invoke({ maxTokens: gate.maxOutputTokens, maxRetries: 0 });
      if ("role" in response) message = response;
      else {
        for await (const event of response) {
          if (event.type === "done" || event.type === "error") {
            message = event.type === "done" ? event.message : event.error;
            break;
          }
          partial = event.partial;
          turn.onEvent?.(event);
        }
      }
    } catch {
      // A transport exception cannot establish that the provider never executed the request.
    }
    if (!message && partial) message = { ...partial, stopReason: "aborted" };
    const result = await this.finish(callId, message);
    if (!result) throw new Error("Active Pi model reservation is missing");
    return result;
  }

  /** Call only after fencing the previous executor. Recovery never resends an in-flight attempt. */
  recoverTurn(callId: string) {
    return this.finish(callId);
  }

  reserveChild(pendingId: string) {
    return this.transact((state, run) => run.reserveChild(pendingId));
  }

  settleChild(pendingId: string, settlement?: { chargedTokens?: number; chargedCostNanoUsd?: number }) {
    return this.transact((_state, run) => {
      run.settleChild(pendingId, settlement);
      return true;
    });
  }

  resolveInput(input: InputRequest) {
    return this.transact((state, run): Accepted | { status: 400 | 404 | 409 } => {
      const digest = pendingInputDigest(input.target, input.kind, input.payload);
      const receipt = retained(state.receipts, input.idempotencyKey);
      if (receipt) return receipt.digest === digest ? receipt.response : { status: 409 };
      if (Object.values(state.receipts).some(({ target }) => target === input.target)) return { status: 409 };
      if (!run.pending || run.pending.id !== input.target) return { status: 404 };
      let result: ReturnType<RunBudget["resolvePending"]>;
      switch (input.kind) {
        case "approve":
          result = run.resolvePending(input.target, { kind: "approve", arguments: input.payload.arguments ?? {} });
          break;
        case "reject":
          result = run.resolvePending(input.target, { kind: "reject" });
          break;
        case "error":
          result = run.resolvePending(input.target, { kind: "error", code: input.payload.code });
          break;
        default:
          return { status: 400 };
      }
      if (!result) return { status: 400 };
      const response: Accepted = { status: 202, inputId: randomUUID(), resumeCallId: state.waiting!.callId };
      Object.defineProperty(state.receipts, input.idempotencyKey, { value: { target: input.target, digest, response }, enumerable: true });
      if (result.message) state.resumeMessage = { role: "user", content: result.message, timestamp: Date.now() };
      if (input.kind === "approve") delete state.waiting;
      return response;
    });
  }

  private finish(callId: string, message?: AssistantMessage) {
    return this.transact((state, run): Finished | undefined => {
      const previous = retained(state.turns, callId);
      if (previous) return replay(previous);
      if (state.active?.id !== callId) return undefined;
      const settled = run.settleModel(callId, outcome(message));
      let result: Finished;
      if (settled.status === "budget_exhausted" || (state.active.clipped && message?.stopReason === "length")) {
        const firstExhaustion = settled.status === "budget_exhausted" ? settled.firstExhaustion : !state.waiting;
        result = state.terminal = { status: "unanswered", reason: "budget_exhausted", firstExhaustion };
        if (firstExhaustion) console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
      } else if (message && ["stop", "length", "toolUse"].includes(message.stopReason)) {
        result = { status: "completed", message };
      } else {
        result = { status: "interrupted", message };
      }
      Object.defineProperty(state.turns, callId, { value: result, enumerable: true });
      delete state.active;
      return result;
    });
  }

  private contextFor(context: Context, message: UserMessage | undefined): Context {
    if (!message || context.messages.some((entry) => entry.role === "user" && entry.timestamp === message.timestamp && entry.content === message.content)) {
      return context;
    }
    return { ...context, messages: [...context.messages, message] };
  }

  private pendingView(pending: NonNullable<RunBudget["pending"]>, waiting: Waiting) {
    const { id, current, ceiling } = pending;
    const minimum = { ...pending.minimum };
    const dimensions: ("tokens" | "costNanoUsd")[] = [];
    if ((minimum.maxTokens ?? 0) > (current.maxTokens ?? 0)) dimensions.push("tokens");
    if ((minimum.maxCostNanoUsd ?? 0) > (current.maxCostNanoUsd ?? 0)) dimensions.push("costNanoUsd");
    if (minimum.maxCostNanoUsd === 0) delete minimum.maxCostNanoUsd;
    return { id, kind: "budget", callId: null, name: "budget", createdAt: waiting.createdAt, expiresAt: null,
      arguments: { dimensions, limit: current, ceiling, minimum } } as const;
  }
}
