import {
  createProvider,
  envApiKeyAuth,
  type Model,
  type MutableModels,
} from "@earendil-works/pi-ai";
import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";

export const AGENTGATEWAY_PROVIDER = "agentgateway";
export const AGENTGATEWAY_BASE_URL =
  "https://agentgateway-aii.datarangers-onpremise.volces.com/v1";
export const DEFAULT_AGENTGATEWAY_MODEL = "gpt-6-astra";

const cost = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 } as const;
const fullThinking = {
  off: "minimal", minimal: "minimal", low: "low", medium: "medium",
  high: "high", xhigh: "xhigh", max: "max",
} as const;
const noOffThinking = {
  off: null, minimal: "minimal", low: "low", medium: "medium",
  high: "high", xhigh: "xhigh", max: "max",
} as const;
const sparseThinking = {
  off: null, minimal: null, low: "low", medium: null,
  high: "high", xhigh: null, max: "max",
} as const;
const reasoningCompat = {
  supportsReasoningEffort: true,
  thinkingFormat: "openai",
} as const;

type CatalogModel = Omit<Model<"openai-completions">,
  "api" | "provider" | "baseUrl" | "cost">;

const catalog = [
  {
    id: "deepseek-v4-flash", name: "DeepSeek V4 Flash",
    contextWindow: 1048576, maxTokens: 393216, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text"],
  },
  {
    id: "deepseek-v4-pro", name: "DeepSeek V4 Pro",
    contextWindow: 1048576, maxTokens: 393216, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text"],
  },
  {
    id: "deepseek-v4.1-flash", name: "DeepSeek V4.1 Flash",
    contextWindow: 1048576, maxTokens: 393216, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "doubao-seed-2.0-mini", name: "Doubao Seed 2.0 Mini",
    contextWindow: 262144, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "doubao-seed-2.1-lite", name: "Doubao Seed 2.1 Lite",
    contextWindow: 1048576, maxTokens: 262144, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "doubao-seed-2.1-pro", name: "Doubao Seed 2.1 Pro",
    contextWindow: 1048576, maxTokens: 262144, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "doubao-seed-evolving", name: "Doubao Seed Evolving",
    contextWindow: 1048576, maxTokens: 262144, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "glm-5.2", name: "GLM 5.2",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text"],
  },
  {
    id: "glm-5.3-flash", name: "GLM 5.3 Flash",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "glm-5.3", name: "GLM 5.3",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: noOffThinking, compat: reasoningCompat, input: ["text"],
  },
  {
    id: "glm-5.4", name: "GLM 5.4",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: sparseThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "kimi-k3.1-pro", name: "Kimi K3.1 Pro",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "kimi-k3", name: "Kimi K3",
    contextWindow: 1048576, maxTokens: 131072, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "minimax-m4", name: "MiniMax M4",
    contextWindow: 1000000, maxTokens: 262144, reasoning: true,
    thinkingLevelMap: {
      off: null, minimal: null, low: null, medium: null,
      high: null, xhigh: null, max: null,
    },
    compat: {
      supportsReasoningEffort: false,
      maxTokensField: "max_tokens",
      thinkingFormat: "openai",
    },
    input: ["text", "image"],
  },
  {
    id: "claude-fable-5.1", name: "Claude Fable 5.1",
    contextWindow: 1000000, maxTokens: 128000, reasoning: true,
    thinkingLevelMap: noOffThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "claude-opus-5.5", name: "Claude Opus 5.5",
    contextWindow: 1000000, maxTokens: 128000, reasoning: true,
    thinkingLevelMap: noOffThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "claude-sonnet-5.5", name: "Claude Sonnet 5.5",
    contextWindow: 1000000, maxTokens: 128000, reasoning: true,
    thinkingLevelMap: noOffThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "gpt-6-astra", name: "GPT-6 Astra",
    contextWindow: 922000, maxTokens: 128000, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
  {
    id: "gpt-6.1-sol", name: "GPT-6.1 Sol",
    contextWindow: 922000, maxTokens: 128000, reasoning: true,
    thinkingLevelMap: fullThinking, compat: reasoningCompat, input: ["text", "image"],
  },
] as const satisfies readonly CatalogModel[];

export const agentGatewayModels: readonly Model<"openai-completions">[] =
  catalog.map((model) => ({
    ...model,
    api: "openai-completions",
    provider: AGENTGATEWAY_PROVIDER,
    baseUrl: AGENTGATEWAY_BASE_URL,
    cost,
  }));

export function installAgentGateway(models: MutableModels): void {
  models.setProvider(createProvider<"openai-completions">({
    id: AGENTGATEWAY_PROVIDER,
    name: "Agent Gateway",
    baseUrl: AGENTGATEWAY_BASE_URL,
    auth: {
      apiKey: envApiKeyAuth("Agent Gateway API key", ["AGENTGATEWAY_API_KEY"]),
    },
    models: agentGatewayModels,
    api: openAICompletionsApi(),
  }));
}

export function selectedModel(): {
  provider: string;
  modelId: string;
  explicitlyConfigured: boolean;
} {
  const configuredProvider = process.env.VELA_MODEL_PROVIDER?.trim();
  const configuredModel = process.env.VELA_MODEL_ID?.trim();
  const provider = configuredProvider || "vela";
  const modelId = configuredModel ||
    (provider === AGENTGATEWAY_PROVIDER ? DEFAULT_AGENTGATEWAY_MODEL : "deterministic");

  if (provider === "vela" && modelId === "deterministic") {
    return {
      provider,
      modelId,
      explicitlyConfigured: configuredProvider !== undefined || configuredModel !== undefined,
    };
  }
  if (provider !== AGENTGATEWAY_PROVIDER ||
      !agentGatewayModels.some((model) => model.id === modelId)) {
    throw new Error(`Unsupported LAB model selection: ${provider}/${modelId}`);
  }
  assertModelCredentials({ provider, modelId });
  return { provider, modelId, explicitlyConfigured: true };
}

export function assertModelCredentials(model: {
  provider: string;
  modelId: string;
}): void {
  if (model.provider === AGENTGATEWAY_PROVIDER &&
      !process.env.AGENTGATEWAY_API_KEY?.trim()) {
    throw new Error("AGENTGATEWAY_API_KEY is required when Agent Gateway is selected");
  }
}
