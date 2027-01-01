import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import {
  defineExtension, GenerationTask, hook, LiveDoc, ToolTask, type Harness, type HookApi,
} from "@earendil-works/pi-durable";
import type { Api, Model, Models } from "@earendil-works/pi-ai";
import { inspectPiRunBudget, PiRunBudget } from "../../pi-run-budget.js";
import { CALL_AGENT_TOOL_NAME } from "../../protocol.js";
import { ownerFromLive } from "../../pending.js";
import type { PricingTable } from "../../run-budget-pricing.js";
import type { RunBudgetConfig } from "../../run-budget.js";
import { SubmissionPricingDoc } from "./submission-pricing.js";

export type BudgetCallContext = { conversationId: number; context: Context };
export const budgetCallContext = new AsyncLocalStorage<BudgetCallContext>();
let lastBudgetCall: BudgetCallContext | undefined;

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).filter((key) => record[key] !== undefined).sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

class BudgetExhaustedError extends Error {
  constructor(public readonly reason: string) {
    super(`budget_exhausted:${reason}`);
    this.name = "BudgetExhaustedError";
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function budgetFor(
  harness: Harness, api: Pick<HookApi, "snapshot">, conversationId: number, context: Context,
) {
  const live = await api.snapshot(LiveDoc, conversationId as never, context);
  const owner = ownerFromLive(live);
  if (owner === null) return undefined;
  const doc = await api.snapshot(SubmissionPricingDoc, String(owner), context);
  if (!doc?.runBudget) return undefined;
  return { owner, doc, harness };
}

async function budgetForHarness(
  harness: Harness, conversationId: number, context: Context,
) {
  const live = await harness.snapshot(LiveDoc, conversationId as never, context);
  const owner = ownerFromLive(live);
  if (owner === null) return undefined;
  const doc = await harness.snapshot(SubmissionPricingDoc, String(owner), context);
  if (!doc?.runBudget) return undefined;
  return { owner, doc, harness };
}

async function gateFor(
  harness: Harness, owner: number, doc: {
    version: string; digest: string; bytesBase64: string; runBudget?: RunBudgetConfig;
  }, context: Context,
) {
  const gate = PiRunBudget.forSubmission(harness, owner, context);
  const table = JSON.parse(Buffer.from(doc.bytesBase64, "base64").toString("utf8")) as PricingTable;
  const pricing = { version: doc.version, digest: doc.digest };
  await gate.admit({ ...(doc.runBudget as RunBudgetConfig), pricing }, async (ref) =>
    ref.version === pricing.version && ref.digest === pricing.digest ? table : undefined);
  return gate;
}

export function createPiRunBudgetExtension(
  harness: () => Harness | undefined,
  _options: { unenforceable: boolean },
) {
  return defineExtension({
    name: "vela.run-budget",
    hooks: [
      hook(ToolTask, {
        async beforeTool(call, api, context) {
          if (call.name !== CALL_AGENT_TOOL_NAME) return undefined;
          try {
            const h = harness();
            if (!h) return undefined;
            const found = await budgetFor(h, api, api.conversationId as unknown as number, context);
            if (!found) return undefined;
            const gate = await gateFor(found.harness, found.owner, found.doc, context);
            const pendingId = `pi_${api.taskId}`;
            const existing = await api.memo("vela.budget-reservation", context);
            if (existing !== undefined) return undefined;
            const result = await gate.reserveChild(pendingId);
            if (result.status === "budget_exceeded") return { block: "budget_exceeded" };
            if (result.status === "reserved") {
              await api.memo("vela.budget-reservation", result.reservation as never, context);
            }
          } catch (error) {
            console.error("BUDGET_TOOL_ERROR", error);
          }
          return undefined;
        },
      }),
      hook(GenerationTask, {
        async beforeRequest(_request, api, context) {
          const value = {
            conversationId: api.conversationId as unknown as number,
            context,
          };
          lastBudgetCall = value;
          budgetCallContext.enterWith(value);
          return undefined;
        },
        async afterResponse(message, api, context) {
          try {
            const h = harness();
            if (!h) return;
            const found = await budgetFor(h, api, api.conversationId as unknown as number, context);
            if (!found) return;
            const gate = await gateFor(found.harness, found.owner, found.doc, context);
            const active = await gate.activeCallId();
            if (active !== undefined) await gate.completeTurn(active, message);
          } catch (error) {
            console.error("BUDGET_AFTER_ERROR", error);
          }
        },
      }),
    ],
  });
}

/** Wrap a Models registry so every streamSimple request is gated by the pinned run budget. */
export function wrapModelsWithRunBudget(
  models: Models,
  harness: () => Harness | undefined,
  options: { unenforceable: boolean },
): Models {
  const streamSimple = (
    model: Model<Api>,
    context: never,
    requestOptions?: Parameters<Models["streamSimple"]>[2],
  ) => {
    const originalOnPayload = requestOptions?.onPayload;
    if (!originalOnPayload) {
      return models.streamSimple(model, context, requestOptions);
    }
    const wrappedOptions = {
      ...requestOptions,
      onPayload: async (params: unknown, sentModel: Model<Api>) => {
        const call = lastBudgetCall ?? budgetCallContext.getStore();
        const h = harness();
        if (!call || !h) return originalOnPayload(params, sentModel);
        const found = await budgetForHarness(h, call.conversationId, call.context);
        if (!found) return originalOnPayload(params, sentModel);
        const gate = await gateFor(found.harness, found.owner, found.doc, call.context);
        const before = await inspectPiRunBudget(found.harness, found.owner, call.context);
        if (before?.active?.id !== undefined) await gate.recoverTurn(before.active.id);
        const original = await originalOnPayload(params, sentModel);
        let payload = (original ?? params) as Record<string, unknown>;
        for (;;) {
          const snapshot = await inspectPiRunBudget(found.harness, found.owner, call.context);
          if (snapshot?.terminal) throw new BudgetExhaustedError(snapshot.terminal.reason);
          const state = snapshot?.budget ? JSON.parse(snapshot.budget) as { pending?: unknown } : undefined;
          if (state?.pending !== undefined) {
            await sleep(25);
            continue;
          }
          const resume = await gate.takeResumeMessage();
          if (resume) {
            const messages = Array.isArray(payload.messages) ? payload.messages as unknown[] : [];
            payload = { ...payload, messages: [...messages, { role: "user", content: resume }] };
          }
          const messages = Array.isArray(payload.messages) ? payload.messages as unknown[] : [];
          const tools = Array.isArray(payload.tools) ? payload.tools as unknown[] : [];
          const bounds = options.unenforceable ? undefined : {
            messageFramingTokens: 4,
            toolSchemaOverheadTokens: tools.length > 0 ? 2 : 0,
            maxOutputTokens: sentModel.maxTokens,
          };
          const decision = await gate.beginModel(
            randomUUID(),
            { provider: sentModel.provider, id: sentModel.id, maxTokens: sentModel.maxTokens },
            messages.map(canonicalJson),
            tools.map(canonicalJson),
            bounds,
          );
          if (decision.status === "allowed") {
            const next: Record<string, unknown> = { ...payload };
            if (Object.hasOwn(next, "max_tokens")) next.max_tokens = decision.maxOutputTokens;
            next.max_completion_tokens = decision.maxOutputTokens;
            return next;
          }
          if (decision.status === "budget_pending" || decision.status === "wait_for_settlement") {
            await sleep(25);
            continue;
          }
          if (decision.status === "unanswered") {
            throw new BudgetExhaustedError(decision.reason);
          }
          throw new BudgetExhaustedError("budget_exhausted");
        }
      },
    };
    return models.streamSimple(model, context, wrappedOptions as never);
  };
  return new Proxy(models, {
    get(target, property, receiver) {
      if (property === "streamSimple") return streamSimple;
      const value = Reflect.get(target, property, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  }) as Models;
}
