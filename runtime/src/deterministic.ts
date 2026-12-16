import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type Model,
  type ProviderStreams,
} from "@earendil-works/pi-ai";
import { createModels, createProvider } from "@earendil-works/pi-ai/models";
import { createRegistry, defineExtension, defineTool } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import { installConfiguredProviders } from "./llm.js";

export type Hold = "model" | "tool" | undefined;
export type EventSink = (event: string) => void;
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

export function deterministicDependencies(hold: Hold, event: EventSink) {
  const registry = createRegistry();
  registry.install(defineExtension({
    name: "vela",
    tools: [defineTool({
      name: "text_length",
      description: "Count Unicode code points; pure and replay-safe, no external side effects",
      parameters: obj({ text: str() }),
      replay: "safe",
      execute: async ({ text }, _api, ctx) => {
        event("tool-started");
        if (hold === "tool") await untilAborted(ctx.abortSignal);
        return { output: [{ type: "text", text: `length=${Array.from(text).length}` }] };
      },
    })],
  }));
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
        if (last?.role === "toolResult") {
          const content = last.content.filter((item) => item.type === "text");
          stream.push({ type: "done", reason: "stop", message: message(content, "stop") });
        } else {
          const user = aiCtx.messages.findLast((item) => item.role === "user");
          const text = typeof user?.content === "string" ? user.content :
            user?.content.filter((item) => item.type === "text").map((item) => item.text).join("") ?? "";
          stream.push({
            type: "done",
            reason: "toolUse",
            message: message([{
              type: "toolCall", id: `length-${aiCtx.messages.length}`, name: "text_length",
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
  return { models, registry };
}
