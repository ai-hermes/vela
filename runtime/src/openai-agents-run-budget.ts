import type { ModelRequest } from "@openai/agents";
import type { PricingRef, PricingTable } from "./run-budget-pricing.js";
import {
  RunBudget,
  type BudgetDecision,
  type ModelBudgetRequest,
  type ModelOutcome,
  type RunBudgetConfig,
} from "./run-budget.js";

type Terminal = { status: "failed"; reason: "pricing_unavailable" }
  | { status: "unanswered"; reason: "budget_exhausted" };
type Resolution = { pendingId: string; message?: string };
type Snapshot = {
  budget: string;
  pricedRoutes: string[];
  inFlight: string[];
  terminal?: Terminal;
  exhaustionGeneration?: number;
};
type SaveSnapshot = (snapshot: string, resolution?: Resolution) => Promise<void>;
type Reservation = ReturnType<RunBudget["reserveModel"]>;
type Prepared = (Extract<Reservation, { status: "allowed" }> & { request: ModelRequest })
  | Exclude<Reservation, { status: "allowed" }>
  | Terminal;

function routeKey(provider: string, model: string): string {
  return JSON.stringify([provider, model]);
}

/**
 * One gate per run. The caller owns the durable run record and its writer lease.
 * Save atomically, including the resume checkpoint and receipt on resolution.
 * A rejected save must leave the previous durable snapshot intact.
 */
export class OpenAIAgentsRunBudget {
  private tail = Promise.resolve();

  private constructor(private snapshot: string, private readonly save: SaveSnapshot) {}

  /** Pin the pricing table already validated by submission admission. */
  static async admit(
    config: RunBudgetConfig,
    pricing: { ref: PricingRef; table: PricingTable },
    save: SaveSnapshot,
  ): Promise<OpenAIAgentsRunBudget> {
    const budget = RunBudget.create(config, pricing);
    const pricedRoutes = Object.entries(pricing.table.providers).flatMap(([provider, models]) =>
      Object.keys(models).map((model) => routeKey(provider, model)));
    const snapshot = JSON.stringify({ budget: budget.serialize(), pricedRoutes, inFlight: [] } satisfies Snapshot);
    await save(snapshot);
    return new OpenAIAgentsRunBudget(snapshot, save);
  }

  static async restore(
    snapshot: string,
    save: SaveSnapshot,
    recordedOutcomes?: ReadonlyMap<string, ModelOutcome>,
  ): Promise<OpenAIAgentsRunBudget> {
    const gate = new OpenAIAgentsRunBudget(snapshot, save);
    await gate.update((state, budget) => {
      for (const callId of state.inFlight) {
        const result = budget.settleModel(callId, recordedOutcomes?.get(callId) ?? { kind: "unknown" });
        if (result.status === "budget_exhausted") gate.markExhausted(state);
      }
      state.inFlight = [];
    });
    return gate;
  }

  get view() {
    const state: Snapshot = JSON.parse(this.snapshot);
    const budget = RunBudget.restore(state.budget);
    return {
      limits: budget.limits,
      charged: budget.charged,
      pricing: budget.pricingRef,
      generation: budget.generation,
      pending: budget.pending,
      terminal: state.terminal,
    };
  }

  /**
   * Before either SDK model method, supply the finalized request's verified text
   * bounds and a stable ID for this dispatch attempt. Supply no bounds if the
   * route cannot bound its input or enforce maxTokens for all billed output.
   * Only delegate an allowed request, after its reservation has been saved.
   * Emit the missing-price warning when the allowed result signals it.
   */
  prepare(request: ModelRequest, turn: ModelBudgetRequest): Promise<Prepared> {
    return this.update((state, budget): Prepared => {
      if (state.terminal) return state.terminal;
      const { maxTokens, maxCostNanoUsd } = budget.limits;
      if (!budget.pending && maxTokens === undefined && maxCostNanoUsd !== undefined
        && !state.pricedRoutes.includes(routeKey(turn.provider, turn.model))) {
        state.terminal = { status: "failed", reason: "pricing_unavailable" };
        return state.terminal;
      }
      const bounds = turn.bounds && {
        ...turn.bounds,
        maxOutputTokens: Math.min(turn.bounds.maxOutputTokens, request.modelSettings.maxTokens ?? Infinity),
      };
      const result = budget.reserveModel({ ...turn, bounds });
      if (result.status === "budget_exhausted") {
        this.markExhausted(state);
        this.markExhaustion(state, budget);
      } else if (result.status === "budget_pending") {
        this.markExhaustion(state, budget);
      }
      if (result.status !== "allowed") return result;
      state.inFlight.push(turn.callId);
      return {
        ...result,
        request: { ...request, modelSettings: { ...request.modelSettings, maxTokens: result.maxOutputTokens } },
      };
    });
  }

  /** Pass the verified per-request usage, or unknown when a dispatched request has no reliable usage. */
  settle(callId: string, outcome: ModelOutcome) {
    return this.update((state, budget) => {
      const result = budget.settleModel(callId, outcome);
      if (result.status !== "ignored") state.inFlight = state.inFlight.filter((id) => id !== callId);
      if (result.status === "budget_exhausted") {
        this.markExhausted(state);
        this.markExhaustion(state, budget);
      }
      return result;
    });
  }

  reserveChild(pendingId: string): Promise<ReturnType<RunBudget["reserveChild"]>> {
    return this.update((_state, budget) => budget.reserveChild(pendingId));
  }

  settleChild(pendingId: string, settlement?: { chargedTokens?: number; chargedCostNanoUsd?: number }): Promise<boolean> {
    return this.update((_state, budget) => budget.settleChild(pendingId, settlement));
  }

  resolvePending(pendingId: string, decision: BudgetDecision): Promise<false | Resolution> {
    return this.update<false | Resolution>((state, budget) => {
      if (state.terminal) return false;
      const result = budget.resolvePending(pendingId, decision);
      return result && { pendingId, ...result };
    }, (result) => result || undefined);
  }

  private markExhausted(state: Snapshot): void {
    state.terminal ??= { status: "unanswered", reason: "budget_exhausted" };
  }

  private markExhaustion(state: Snapshot, budget: RunBudget): void {
    if (state.exhaustionGeneration === budget.generation) return;
    state.exhaustionGeneration = budget.generation;
    console.warn(JSON.stringify({ event: "vela_run_budget_exhausted_total", value: 1 }));
  }

  private update<T>(
    change: (state: Snapshot, budget: RunBudget) => T,
    resolution?: (result: T) => Resolution | undefined,
  ): Promise<T> {
    const update = this.tail.then(async () => {
      const state: Snapshot = JSON.parse(this.snapshot);
      const budget = RunBudget.restore(state.budget);
      const result = change(state, budget);
      state.budget = budget.serialize();
      const next = JSON.stringify(state);
      if (next !== this.snapshot) {
        await this.save(next, resolution?.(result));
        this.snapshot = next;
      }
      return result;
    });
    this.tail = update.then(() => undefined, () => undefined);
    return update;
  }
}
