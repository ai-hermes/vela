import { lookupPrice, type PricingRef, type PricingTable } from "./run-budget-pricing.js";

export type RunBudgetLimits = { maxTokens?: number; maxCostNanoUsd?: number };
export type RunBudgetConfig = RunBudgetLimits & {
  ceiling?: RunBudgetLimits;
  minOutputTokens?: number;
  onExhausted?: "fail" | "pending";
  maxParallel?: number;
};
/** Validate the test-mode §7.4 admission object and return the engine config. */
export function parseRunBudgetConfig(value: unknown): RunBudgetConfig {
  const isObject = (item: unknown): item is Record<string, unknown> =>
    item !== null && typeof item === "object" && !Array.isArray(item);
  if (!isObject(value)) throw new RangeError("invalid runBudget");
  const allowed = new Set([
    "maxTokens", "maxCostNanoUsd", "ceiling", "minOutputTokens", "onExhausted", "maxParallel", "pricing",
  ]);
  for (const key of Object.keys(value)) if (!allowed.has(key)) throw new RangeError("invalid runBudget");
  const positive = (input: unknown): number => {
    if (typeof input !== "number" || !Number.isSafeInteger(input) || input <= 0) {
      throw new RangeError("invalid runBudget");
    }
    return input;
  };
  const limits: RunBudgetLimits = {};
  if (value.maxTokens !== undefined) limits.maxTokens = positive(value.maxTokens);
  if (value.maxCostNanoUsd !== undefined) limits.maxCostNanoUsd = positive(value.maxCostNanoUsd);
  if (limits.maxTokens === undefined && limits.maxCostNanoUsd === undefined) {
    throw new RangeError("invalid runBudget");
  }
  const rawCeiling = value.ceiling === undefined ? limits : value.ceiling;
  if (!isObject(rawCeiling)) throw new RangeError("invalid runBudget");
  const ceiling: RunBudgetLimits = {};
  for (const key of Object.keys(rawCeiling)) {
    if (key !== "maxTokens" && key !== "maxCostNanoUsd") throw new RangeError("invalid runBudget");
  }
  for (const key of ["maxTokens", "maxCostNanoUsd"] as const) {
    if (limits[key] === undefined && rawCeiling[key] !== undefined) throw new RangeError("invalid runBudget");
    if (limits[key] !== undefined) ceiling[key] = positive(rawCeiling[key] ?? limits[key]);
  }
  const minOutputTokens = value.minOutputTokens === undefined ? 1 : positive(value.minOutputTokens);
  const onExhausted = value.onExhausted === undefined ? "fail" : value.onExhausted;
  if (onExhausted !== "fail" && onExhausted !== "pending") throw new RangeError("invalid runBudget");
  const maxParallel = value.maxParallel === undefined ? 0 : value.maxParallel;
  if (typeof maxParallel !== "number" || !Number.isSafeInteger(maxParallel) || maxParallel < 0) {
    throw new RangeError("invalid runBudget");
  }
  return { ...limits, ceiling, minOutputTokens, onExhausted, maxParallel };
}

export type BudgetSettlement = { chargedTokens?: number; chargedCostNanoUsd?: number };
export type ModelBudgetRequest = {
  callId: string;
  pendingId: string;
  provider: string;
  model: string;
  messages: readonly string[];
  toolSchemas: readonly string[];
  // Supply bounds only for verified text routes whose cap covers all billed output.
  bounds?: { messageFramingTokens: number; toolSchemaOverheadTokens: number; maxOutputTokens: number };
};
export type ModelBudgetUsage = {
  // Totals include their respective cache and reasoning subsets.
  inputTokens: number;
  outputTokens: number;
  cachedInputTokens?: number;
  reasoningTokens?: number;
};
export type ModelOutcome = { kind: "usage"; usage: ModelBudgetUsage; finishReason?: string }
  | { kind: "unknown" | "not_executed" };
export type BudgetDecision = { kind: "approve"; arguments: RunBudgetLimits }
  | { kind: "reject" }
  | { kind: "error"; code: string };

type Pricing = { ref: PricingRef; table: PricingTable };
type Price = ReturnType<typeof lookupPrice>;
type Amount = { tokens: bigint; cost: bigint };
type ModelHold = Pick<ModelBudgetRequest, "provider" | "model"> & {
  input: string; output: number; clipped: boolean;
};
type BudgetPending = { id: string; current: RunBudgetLimits; ceiling: RunBudgetLimits; minimum: RunBudgetLimits };
type Exhausted = { status: "budget_exhausted"; firstExhaustion: boolean };
type ModelGate = Exhausted
  | { status: "budget_pending"; pending: BudgetPending; firstExhaustion: boolean }
  | { status: "allowed"; maxOutputTokens: number; missingPriceWarning: boolean }
  | { status: "wait_for_settlement" | "duplicate_call" };
type State = {
  pricing: Pricing;
  limits: RunBudgetLimits;
  ceiling: RunBudgetLimits;
  minOutputTokens: number;
  onExhausted: "fail" | "pending";
  maxParallel: number;
  generation: number;
  exhaustionRecorded: boolean;
  exhausted: boolean;
  boundViolation?: { callId: string; usage: ModelBudgetUsage };
  costCoverageIncomplete: boolean;
  charged: { own: StoredAmount; children: StoredAmount };
  models: Record<string, ModelHold | null>;
  children: Record<string, RunBudgetLimits | null>;
  pending?: BudgetPending;
  pendingIds: string[];
};
type StoredAmount = { tokens: string; cost: string };

const dimensions = ["maxTokens", "maxCostNanoUsd"] as const;
const million = 1_000_000n;

function integer(value: number, minimum = 0): bigint {
  if (!Number.isSafeInteger(value) || value < minimum) throw new RangeError("Invalid budget integer");
  return BigInt(value);
}

function maxInputRate(price: NonNullable<Price>): bigint {
  return BigInt(Math.max(price.inputNanoUsdPerMillion, price.cachedInputNanoUsdPerMillion));
}

function charge(input: bigint, output: bigint, price: Price, cached?: bigint): Amount {
  if (!price) return { tokens: input + output, cost: 0n };
  const inputCost = cached === undefined ? input * maxInputRate(price)
    : (input - cached) * BigInt(price.inputNanoUsdPerMillion) + cached * BigInt(price.cachedInputNanoUsdPerMillion);
  const numerator = inputCost + output * BigInt(price.outputNanoUsdPerMillion);
  return { tokens: input + output, cost: (numerator + million - 1n) / million };
}

function amountsFit(limits: RunBudgetLimits, amount: Amount, priced: boolean): boolean {
  return (limits.maxTokens === undefined || amount.tokens <= BigInt(limits.maxTokens))
    && (!priced || limits.maxCostNanoUsd === undefined || amount.cost <= BigInt(limits.maxCostNanoUsd));
}

/** Synchronous run-local transitions. Persist the resulting snapshot before dispatching a model or child. */
export class RunBudget {
  private constructor(private readonly state: State) {}

  static create(config: RunBudgetConfig, pricing: Pricing): RunBudget {
    const { maxTokens, maxCostNanoUsd, minOutputTokens = 1, onExhausted = "fail", maxParallel = 0 } = config;
    const limits = { maxTokens, maxCostNanoUsd };
    const ceiling = { ...(config.ceiling ?? limits) };
    if (maxTokens === undefined && maxCostNanoUsd === undefined) throw new RangeError("A budget limit is required");
    for (const key of dimensions) {
      const limit = limits[key];
      const upper = ceiling[key];
      if (limit === undefined && upper === undefined) continue;
      if (limit === undefined || upper === undefined || integer(limit, 1) > integer(upper, 1)) {
        throw new RangeError("Invalid budget ceiling");
      }
    }
    integer(minOutputTokens, 1);
    integer(maxParallel);
    return new RunBudget({
      pricing: structuredClone(pricing), limits, ceiling, minOutputTokens, onExhausted, maxParallel,
      generation: 0, exhaustionRecorded: false, exhausted: false, costCoverageIncomplete: false,
      charged: { own: { tokens: "0", cost: "0" }, children: { tokens: "0", cost: "0" } },
      models: Object.create(null), children: Object.create(null), pendingIds: [],
    });
  }

  serialize(): string {
    return JSON.stringify(this.state);
  }

  /** Restore a trusted snapshot produced by serialize, including the pinned pricing table. */
  static restore(snapshot: string): RunBudget {
    const state: State = JSON.parse(snapshot);
    state.models = Object.assign(Object.create(null), state.models);
    state.children = Object.assign(Object.create(null), state.children);
    return new RunBudget(state);
  }

  get generation(): number { return this.state.generation; }
  get limits(): RunBudgetLimits { return { ...this.state.limits }; }
  get pricingRef(): PricingRef { return { ...this.state.pricing.ref }; }
  get pending(): BudgetPending | undefined { return structuredClone(this.state.pending); }
  get boundViolation() { return structuredClone(this.state.boundViolation); }
  get ownCharge() {
    return {
      tokens: BigInt(this.state.charged.own.tokens),
      knownCostNanoUsd: BigInt(this.state.charged.own.cost),
      costCoverageIncomplete: this.state.costCoverageIncomplete,
    };
  }

  get charged() {
    const own = this.ownCharge;
    return {
      tokens: own.tokens + BigInt(this.state.charged.children.tokens),
      knownCostNanoUsd: own.knownCostNanoUsd + BigInt(this.state.charged.children.cost),
      costCoverageIncomplete: own.costCoverageIncomplete,
    };
  }

  reserveModel(request: ModelBudgetRequest): ModelGate {
    if (this.state.exhausted) return this.exhaust();
    if (Object.hasOwn(this.state.models, request.callId)) return { status: "duplicate_call" };
    if (this.state.pending) return this.waiting(this.state.pending, false);
    const price = this.price(request);
    const { bounds } = request;
    const { limits, minOutputTokens } = this.state;
    if (!bounds || (!price && limits.maxTokens === undefined)) return this.exhaust();
    const providerCap = integer(bounds.maxOutputTokens);
    const minOutput = BigInt(minOutputTokens);
    if (providerCap < minOutput) return this.exhaust();

    const framing = integer(bounds.messageFramingTokens);
    let input = integer(bounds.toolSchemaOverheadTokens) + framing * BigInt(request.messages.length);
    for (const text of request.messages) input += BigInt(Buffer.byteLength(text));
    for (const schema of request.toolSchemas) input += BigInt(Buffer.byteLength(schema));

    const { committed, activeModels, activeChildren } = this.committed();
    const minimum = charge(input, minOutput, price);
    const needed = { tokens: committed.tokens + minimum.tokens, cost: committed.cost + minimum.cost };
    if (!amountsFit(limits, needed, !!price)) {
      if (activeModels + activeChildren === 0) return this.openPending(request.pendingId, needed, !!price);
      const charged = this.charged;
      const afterRelease = { tokens: charged.tokens + minimum.tokens, cost: charged.knownCostNanoUsd + minimum.cost };
      if (amountsFit(limits, afterRelease, !!price) || this.canOpenPending(afterRelease, !!price)) {
        return { status: "wait_for_settlement" };
      }
      return this.exhaust();
    }

    let output = providerCap;
    if (limits.maxTokens !== undefined) {
      const affordable = BigInt(limits.maxTokens) - committed.tokens - input;
      if (affordable < output) output = affordable;
    }
    if (price && limits.maxCostNanoUsd !== undefined && price.outputNanoUsdPerMillion > 0) {
      // ceil(n / million) <= balance exactly when n <= balance * million.
      const remaining = (BigInt(limits.maxCostNanoUsd) - committed.cost) * million;
      const affordable = (remaining - input * maxInputRate(price)) / BigInt(price.outputNanoUsdPerMillion);
      if (affordable < output) output = affordable;
    }
    const maxOutputTokens = Number(output);
    this.state.models[request.callId] = {
      provider: request.provider, model: request.model, input: input.toString(), output: maxOutputTokens, clipped: output < providerCap,
    };
    const missingPriceWarning = !price && !this.state.costCoverageIncomplete;
    if (!price) this.state.costCoverageIncomplete = true;
    return { status: "allowed", maxOutputTokens, missingPriceWarning };
  }

  settleModel(callId: string, outcome: ModelOutcome) {
    const hold = this.state.models[callId];
    if (!hold) return { status: "ignored" } as const;
    const price = this.price(hold);
    let amount = { tokens: 0n, cost: 0n };
    let exceededBounds = false;
    if (outcome.kind === "unknown") amount = charge(BigInt(hold.input), BigInt(hold.output), price);
    if (outcome.kind === "usage") {
      const { inputTokens, outputTokens, cachedInputTokens = 0, reasoningTokens = 0 } = outcome.usage;
      const input = integer(inputTokens);
      const output = integer(outputTokens);
      const cached = integer(cachedInputTokens);
      if (cached > input || integer(reasoningTokens) > output) throw new RangeError("Invalid usage token subset");
      amount = charge(input, output, price, cached);
      exceededBounds = input > BigInt(hold.input) || output > BigInt(hold.output);
      if (exceededBounds) this.state.boundViolation = { callId, usage: { ...outcome.usage } };
    }
    this.addCharge(this.state.charged.own, amount);
    this.state.models[callId] = null;
    if (exceededBounds || (hold.clipped && outcome.kind === "usage" && outcome.finishReason === "length")) {
      return { ...this.exhaust(), exceededBounds };
    }
    return { status: "settled" } as const;
  }

  reserveChild(pendingId: string) {
    const existing = this.state.children[pendingId];
    if (existing) return { status: "reserved", reservation: { ...existing } } as const;
    if (existing === null) return { status: "duplicate" } as const;
    const { committed, activeChildren } = this.committed();
    if (this.state.exhausted || this.state.pending || activeChildren >= this.state.maxParallel) {
      return { status: "budget_exceeded" } as const;
    }
    const divisor = BigInt(this.state.maxParallel - activeChildren) + 1n;
    const { maxTokens, maxCostNanoUsd } = this.state.limits;
    const tokens = maxTokens === undefined ? undefined : (BigInt(maxTokens) - committed.tokens) / divisor;
    const cost = maxCostNanoUsd === undefined ? undefined : (BigInt(maxCostNanoUsd) - committed.cost) / divisor;
    if ((tokens !== undefined && tokens <= 0n) || (cost !== undefined && cost <= 0n)) {
      return { status: "budget_exceeded" } as const;
    }
    const hold: RunBudgetLimits = {};
    if (tokens !== undefined) hold.maxTokens = Number(tokens);
    if (cost !== undefined) hold.maxCostNanoUsd = Number(cost);
    this.state.children[pendingId] = hold;
    return { status: "reserved", reservation: { ...hold } } as const;
  }

  settleChild(pendingId: string, settlement?: BudgetSettlement): boolean {
    const hold = this.state.children[pendingId];
    if (!hold) return false;
    const tokens = settlement?.chargedTokens !== undefined ? integer(settlement.chargedTokens)
      : hold.maxTokens !== undefined ? integer(hold.maxTokens) : 0n;
    const cost = settlement?.chargedCostNanoUsd !== undefined ? integer(settlement.chargedCostNanoUsd)
      : hold.maxCostNanoUsd !== undefined ? integer(hold.maxCostNanoUsd) : 0n;
    this.addCharge(this.state.charged.children, { tokens, cost });
    this.state.children[pendingId] = null;
    return true;
  }

  resolvePending(pendingId: string, decision: BudgetDecision): false | { message?: string } {
    const pending = this.state.pending;
    if (!pending || pending.id !== pendingId) return false;
    if (decision.kind === "approve") {
      const { limits } = this.state;
      const args = decision.arguments;
      if (!args || Object.keys(args).some((key) => key !== "maxTokens" && key !== "maxCostNanoUsd")) return false;
      const next = { ...limits };
      let increased = false;
      for (const key of dimensions) {
        const current = limits[key];
        const approved = Object.hasOwn(args, key) ? args[key] : current;
        if (Object.hasOwn(args, key) && (current === undefined || approved === undefined)) return false;
        if (approved === undefined || current === undefined) continue;
        if (!Number.isSafeInteger(approved) || approved < current || approved > this.state.ceiling[key]!
          || approved < (pending.minimum[key] ?? 0)) return false;
        next[key] = approved;
        increased ||= approved > current;
      }
      if (!increased) return false;
      this.state.limits = next;
      this.state.generation++;
      this.state.exhaustionRecorded = false;
      delete this.state.pending;
      return {};
    }
    delete this.state.pending;
    const message = decision.kind === "reject" ? "Budget approval was rejected."
      : decision.code === "expired" ? "Budget approval expired." : "Budget approval failed.";
    return { message };
  }

  private price(route: Pick<ModelBudgetRequest, "provider" | "model">): Price {
    return lookupPrice(this.state.pricing.table, route.provider, route.model);
  }

  private committed() {
    const charged = this.charged;
    const committed = { tokens: charged.tokens, cost: charged.knownCostNanoUsd };
    let activeModels = 0;
    let activeChildren = 0;
    for (const hold of Object.values(this.state.models)) {
      if (!hold) continue;
      activeModels++;
      const amount = charge(BigInt(hold.input), BigInt(hold.output), this.price(hold));
      committed.tokens += amount.tokens;
      committed.cost += amount.cost;
    }
    for (const hold of Object.values(this.state.children)) {
      if (!hold) continue;
      activeChildren++;
      committed.tokens += BigInt(hold.maxTokens ?? 0);
      committed.cost += BigInt(hold.maxCostNanoUsd ?? 0);
    }
    return { committed, activeModels, activeChildren };
  }

  private addCharge(total: StoredAmount, amount: Amount): void {
    total.tokens = (BigInt(total.tokens) + amount.tokens).toString();
    total.cost = (BigInt(total.cost) + amount.cost).toString();
  }

  private canOpenPending(needed: Amount, priced: boolean): boolean {
    const { ceiling, exhaustionRecorded, onExhausted } = this.state;
    return onExhausted === "pending" && !exhaustionRecorded && amountsFit(ceiling, needed, priced);
  }

  private openPending(id: string, needed: Amount, priced: boolean): ModelGate {
    const { ceiling, limits } = this.state;
    if (!this.canOpenPending(needed, priced) || this.state.pendingIds.includes(id)) return this.exhaust();
    const minimum: RunBudgetLimits = {};
    if (limits.maxTokens !== undefined) minimum.maxTokens = Number(needed.tokens);
    if (limits.maxCostNanoUsd !== undefined && priced) minimum.maxCostNanoUsd = Number(needed.cost);
    const pending = { id, current: { ...limits }, ceiling: { ...ceiling }, minimum };
    this.state.pending = pending;
    this.state.pendingIds.push(id);
    this.state.exhaustionRecorded = true;
    return this.waiting(pending, true);
  }

  private waiting(pending: BudgetPending, firstExhaustion: boolean): ModelGate {
    return { status: "budget_pending", pending: structuredClone(pending), firstExhaustion };
  }

  private exhaust(): Exhausted {
    const firstExhaustion = !this.state.exhaustionRecorded;
    this.state.exhaustionRecorded = true;
    this.state.exhausted = true;
    delete this.state.pending;
    return { status: "budget_exhausted", firstExhaustion };
  }
}
