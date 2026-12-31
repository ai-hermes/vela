import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type Model,
  type ProviderStreams,
} from "@earendil-works/pi-ai";
import { createModels, createProvider, type MutableModels } from "@earendil-works/pi-ai/models";
import { createRegistry, defineExtension, defineTool, type Registry } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { withPiToolContext, type PiToolScope } from "./adapters/pi-durable/tool-context.js";
import { currentToolContext, type ToolContext } from "./tool-context.js";
import { installConfiguredProviders } from "./llm.js";
import { createArtifactPublishExtension } from "./artifact-publish.js";
import { createToolAuditExtension } from "./tool-audit.js";
import { canonicalizeExtensionToolSchemas } from "./tool-schema.js";

export type Hold = "model" | "tool" | undefined;
export type EventSink = (event: string, toolContext?: ToolContext) => void;
const model: Model<"openai-responses"> = {
  id: "deterministic",
  name: "Deterministic Vela model",
  api: "openai-responses",
  provider: "vela",
  baseUrl: "http://unused.invalid",
  reasoning: false,
  input: ["text"],
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 128000,
  maxTokens: 4096,
};

function untilAborted(signal?: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (!signal) return reject(new Error("Test hold needs a cancellation signal"));
    if (signal.aborted) return reject(signal.reason);
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

/**
 * Models for the deterministic provider: the local `vela/deterministic` model plus every
 * operator-configured provider, so a conversation persisted against a real model still resolves.
 * `hold`/`event` are the fault-injection and progress hooks used by tests and demos.
 */
export function createDeterministicModels(hold: Hold, event: EventSink): MutableModels {
  const run: ProviderStreams["stream"] = (_model, aiCtx, options) => {
    const stream = createAssistantMessageEventStream();
    const message = (content: AssistantMessage["content"], reason: AssistantMessage["stopReason"]): AssistantMessage => ({
      role: "assistant",
      content,
      api: model.api,
      provider: model.provider,
      model: model.id,
      usage: {
        input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
      },
      stopReason: reason,
      timestamp: Date.now(),
    });
    void (async () => {
      try {
        event("model-started");
        if (hold === "model") await untilAborted(options?.signal);
        const last = aiCtx.messages.at(-1);
        const user = aiCtx.messages.findLast((item) => item.role === "user");
        const text = typeof user?.content === "string" ? user.content :
          user?.content.filter((item) => item.type === "text").map((item) => item.text).join("") ?? "";
        // Prompts starting with `multi` ask for two `echo` calls, so integration tests can exercise
        // retained-history pagination with more than one record per submission. Every other prompt
        // answers in one round. Rounds are counted since the current user message so earlier
        // submissions in the same conversation do not end the loop early.
        const userIndex = aiCtx.messages.findLastIndex((item) => item.role === "user");
        const rounds = aiCtx.messages.slice(userIndex + 1).filter((item) => item.role === "toolResult").length;
        if (last?.role === "toolResult" && !(text.startsWith("multi") && rounds < 2)) {
          const content = last.content.filter((item) => item.type === "text");
          stream.push({ type: "done", reason: "stop", message: message(content, "stop") });
        } else {
          stream.push({
            type: "done",
            reason: "toolUse",
            message: message([{
              type: "toolCall", id: `echo-${aiCtx.messages.length}`, name: "echo",
              arguments: { text },
            }], "toolUse"),
          });
        }
      } catch (error) {
        const reason = options?.signal?.aborted ? "aborted" : "error";
        stream.push({
          type: "error", reason,
          error: { ...message([], reason), errorMessage: String(error) },
        });
      }
    })();
    return stream;
  };
  const models = createModels();
  models.setProvider(createProvider<"openai-responses">({
    id: "vela",
    name: "Local deterministic provider",
    auth: { apiKey: { name: "unused", resolve: async () => ({
      auth: { type: "api_key", apiKey: "not-a-real-credential" },
    }) } },
    models: [model],
    api: { stream: run, streamSimple: run },
  }));
  installConfiguredProviders(models);
  return models;
}

/**
 * The deterministic registry. It contains `echo`, a pure replay-safe helper that returns
 * `length=<code points>`, plus the shared `publish_artifact` tool so the declared
 * `features.artifacts` capability stays measured even for the deterministic model. `echo` exists
 * for tests and local demos and must never appear in the production registry.
 */
export function createDeterministicRegistry(hold: Hold, event: EventSink, toolScope?: PiToolScope): Registry {
  const registry = createRegistry();
  registry.install(withPiToolContext(canonicalizeExtensionToolSchemas(defineExtension({
    name: "vela",
    tools: [{ ...defineTool({
      name: "echo",
      description: "Echo the length of the input text; pure and replay-safe, test/demo only",
      parameters: obj({ text: str() }),
      replay: "safe",
      execute: async ({ text }, _api, ctx) => {
        event("tool-started", currentToolContext());
        if (hold === "tool") await untilAborted(ctx.abortSignal);
        return { output: [{ type: "text", text: `length=${Array.from(text).length}` }] };
      },
    }), recoveryPolicy: "idempotent" as const }],
  })), toolScope));
  // Keep the deterministic demo honest about `features.artifacts`: the publish tool exists even
  // though the deterministic model never calls it.
  registry.install(withPiToolContext(canonicalizeExtensionToolSchemas(createArtifactPublishExtension()), toolScope));
  // The audit extension adds wraps, not tools: the registry still exposes `echo` and
  // `publish_artifact` only.
  registry.install(createToolAuditExtension());
  return registry;
}

/**
 * The deterministic dependency bundle: the local model and the `echo` registry. Used only when
 * `selectedModel()` resolves to the deterministic provider; real models get the production
 * registry from `tools.ts`.
 */
export function deterministicDependencies(hold: Hold, event: EventSink, toolScope: PiToolScope) {
  return { models: createDeterministicModels(hold, event), registry: createDeterministicRegistry(hold, event, toolScope) };
}
