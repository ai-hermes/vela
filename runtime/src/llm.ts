import {
  createProvider,
  envApiKeyAuth,
  type Model,
  type ModelInputModality,
  type MutableModels,
} from "@earendil-works/pi-ai";
import { openAICompletionsApi } from "@earendil-works/pi-ai/api/openai-completions.lazy";
import { openAIResponsesApi } from "@earendil-works/pi-ai/api/openai-responses.lazy";
import {
  AGENTGATEWAY_PROVIDER,
  DEFAULT_AGENTGATEWAY_MODEL,
  agentGatewayModels,
  installAgentGateway,
} from "./agentgateway.js";
import type { ModelRef } from "./protocol.js";

/** Local deterministic model: no credentials, no egress, used by tests and demos. */
export const DETERMINISTIC_PROVIDER = "vela";
export const DETERMINISTIC_MODEL = "deterministic";

/** One operator-configured OpenAI-compatible endpoint. */
export const GENERIC_DEFAULT_PROVIDER = "openai-compatible";
export const GENERIC_DEFAULT_API = "openai-completions";
const GENERIC_APIS = ["openai-completions", "openai-responses"] as const;
type GenericApi = (typeof GENERIC_APIS)[number];

// Conservative defaults for an endpoint whose real limits are unknown. Both are
// overridable, because pi-durable uses contextWindow for compaction decisions
// and an overestimate turns into provider-side request errors.
const DEFAULT_CONTEXT_WINDOW = 128000;
const DEFAULT_MAX_TOKENS = 8192;

const RESERVED_PROVIDERS = [DETERMINISTIC_PROVIDER, AGENTGATEWAY_PROVIDER];
const PROVIDER_ID = /^[a-z0-9][a-z0-9._-]{0,63}$/;

export type ModelSelection = {
  provider: string;
  modelId: string;
  explicitlyConfigured: boolean;
};

export type GenericProvider = {
  provider: string;
  modelId: string;
  baseUrl: string;
  api: GenericApi;
  contextWindow: number;
  maxTokens: number;
};

function trimmed(name: string): string | undefined {
  const value = process.env[name]?.trim();
  return value ? value : undefined;
}

function positiveInteger(name: string, fallback: number): number {
  const raw = trimmed(name);
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return value;
}

/**
 * The configured OpenAI-compatible provider, or undefined when
 * `VELA_LLM_BASE_URL` is unset. Throws on an incomplete or contradictory
 * configuration so a misconfigured Actor fails at startup instead of at the
 * first model call.
 */
export function genericProvider(): GenericProvider | undefined {
  const baseUrl = trimmed("VELA_LLM_BASE_URL");
  if (baseUrl === undefined) return undefined;
  if (trimmed("VELA_MODEL_PROVIDER") !== undefined || trimmed("VELA_MODEL_ID") !== undefined) {
    throw new Error(
      "VELA_LLM_BASE_URL cannot be combined with VELA_MODEL_PROVIDER or VELA_MODEL_ID; choose one model source",
    );
  }

  let url: URL;
  try {
    url = new URL(baseUrl);
  } catch {
    throw new Error("VELA_LLM_BASE_URL must be an absolute http(s) URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error("VELA_LLM_BASE_URL must be an absolute http(s) URL");
  }

  const provider = trimmed("VELA_LLM_PROVIDER") ?? GENERIC_DEFAULT_PROVIDER;
  if (!PROVIDER_ID.test(provider) || RESERVED_PROVIDERS.includes(provider)) {
    throw new Error(
      `VELA_LLM_PROVIDER must match ${PROVIDER_ID.source} and must not be ${RESERVED_PROVIDERS.join(" or ")}`,
    );
  }

  const modelId = trimmed("VELA_LLM_MODEL");
  if (modelId === undefined) {
    throw new Error("VELA_LLM_MODEL is required when VELA_LLM_BASE_URL is set");
  }

  const api = trimmed("VELA_LLM_API") ?? GENERIC_DEFAULT_API;
  if (!GENERIC_APIS.includes(api as GenericApi)) {
    throw new Error(`VELA_LLM_API must be one of ${GENERIC_APIS.join(", ")}`);
  }

  return {
    provider,
    modelId,
    baseUrl,
    api: api as GenericApi,
    contextWindow: positiveInteger("VELA_LLM_CONTEXT_WINDOW", DEFAULT_CONTEXT_WINDOW),
    maxTokens: positiveInteger("VELA_LLM_MAX_TOKENS", DEFAULT_MAX_TOKENS),
  };
}

/**
 * Which model a new or explicitly configured conversation uses.
 *
 * Precedence: an OpenAI-compatible endpoint (`VELA_LLM_*`) wins when its base
 * URL is set; otherwise `VELA_MODEL_PROVIDER` / `VELA_MODEL_ID` keep their
 * existing AgentGateway and deterministic behaviour.
 */
export function selectedModel(): ModelSelection {
  const generic = genericProvider();
  if (generic) {
    assertModelCredentials({ provider: generic.provider, modelId: generic.modelId });
    return { provider: generic.provider, modelId: generic.modelId, explicitlyConfigured: true };
  }

  const rawProvider = process.env.VELA_MODEL_PROVIDER;
  const rawModel = process.env.VELA_MODEL_ID;
  const configuredProvider = rawProvider?.trim();
  const configuredModel = rawModel?.trim();
  const provider = configuredProvider || DETERMINISTIC_PROVIDER;
  const modelId = configuredModel ||
    (provider === AGENTGATEWAY_PROVIDER ? DEFAULT_AGENTGATEWAY_MODEL : DETERMINISTIC_MODEL);

  if (provider === DETERMINISTIC_PROVIDER && modelId === DETERMINISTIC_MODEL) {
    return {
      provider,
      modelId,
      explicitlyConfigured: rawProvider !== undefined || rawModel !== undefined,
    };
  }
  if (provider !== AGENTGATEWAY_PROVIDER || !agentGatewayModels.some((model) => model.id === modelId)) {
    throw new Error(`Unsupported LAB model selection: ${provider}/${modelId}`);
  }
  assertModelCredentials({ provider, modelId });
  return { provider, modelId, explicitlyConfigured: true };
}

/**
 * Whether this process can serve a model selection, including one persisted by
 * an earlier run. An unconfigured provider fails loudly: silently answering
 * with a different model than the conversation was created with would be worse.
 */
export function assertModelCredentials(model: { provider: string; modelId: string }): void {
  if (model.provider === DETERMINISTIC_PROVIDER) return;
  if (model.provider === AGENTGATEWAY_PROVIDER) {
    if (!trimmed("AGENTGATEWAY_API_KEY")) {
      throw new Error("AGENTGATEWAY_API_KEY is required when Agent Gateway is selected");
    }
    return;
  }

  const generic = genericProvider();
  if (!generic || generic.provider !== model.provider) {
    throw new Error(
      `Model provider ${model.provider} is not configured; set VELA_LLM_BASE_URL and VELA_LLM_PROVIDER`,
    );
  }
  if (!trimmed("VELA_LLM_API_KEY")) {
    throw new Error("VELA_LLM_API_KEY is required when an OpenAI-compatible provider is selected");
  }
}

/** Wire `ModelRef` (`{provider,id}`) from a pi-ai/pi-durable model reference. */
export function toModelRef(model: { provider: string; modelId: string }): ModelRef {
  return { provider: model.provider, id: model.modelId };
}

/** pi-ai/pi-durable model reference (`{provider,modelId}`) from a wire `ModelRef`. */
export function toPiModelRef(model: ModelRef): { provider: string; modelId: string } {
  return { provider: model.provider, modelId: model.id };
}

/**
 * Models this runtime can actually serve with the current credentials. Used to validate a
 * per-submission `model` on admission (§7.6): an unavailable model is a loud `400` and never
 * silently falls back to the deployment default.
 */
export function availableModels(): ModelRef[] {
  const generic = genericProvider();
  if (generic !== undefined) {
    const models: ModelRef[] = [];
    if (trimmed("VELA_LLM_API_KEY")) {
      models.push({ provider: generic.provider, id: generic.modelId });
      // Test-only second model on the same endpoint, so per-submission switching can be
      // exercised end to end against one local mock (see `installConfiguredProviders`).
      const extra = trimmed("VELA_TEST_LLM_EXTRA_MODEL_ID");
      if (extra) models.push({ provider: generic.provider, id: extra });
    }
    // The production catalog always registers AgentGateway; it is usable when its key exists.
    if (trimmed("AGENTGATEWAY_API_KEY")) {
      models.push(...agentGatewayModels.map((model) => ({ provider: model.provider, id: model.id })));
    }
    return models;
  }
  const selection = selectedModel();
  if (selection.provider === DETERMINISTIC_PROVIDER) {
    const models: ModelRef[] = [{ provider: DETERMINISTIC_PROVIDER, id: DETERMINISTIC_MODEL }];
    // The deterministic registry also installs the configured providers, so a keyed AgentGateway
    // is available there too (and honest `modelSelection` detection needs to know).
    if (trimmed("AGENTGATEWAY_API_KEY")) {
      models.push(...agentGatewayModels.map((model) => ({ provider: model.provider, id: model.id })));
    }
    return models;
  }
  if (selection.provider === AGENTGATEWAY_PROVIDER) {
    return agentGatewayModels.map((model) => ({ provider: model.provider, id: model.id }));
  }
  return [];
}

/** Whether this runtime can serve the exact wire model reference right now. */
export function isAvailableModel(model: ModelRef): boolean {
  return availableModels().some((available) =>
    available.provider === model.provider && available.id === model.id);
}

/**
 * Registers every provider this process may serve. AgentGateway stays
 * registered unconditionally, as before; the OpenAI-compatible provider is
 * registered only when it is configured.
 */
export function installConfiguredProviders(models: MutableModels): void {
  installAgentGateway(models);

  const generic = genericProvider();
  if (!generic) return;

  const model = {
    id: generic.modelId,
    name: generic.modelId,
    provider: generic.provider,
    baseUrl: generic.baseUrl,
    input: ["text"] as ModelInputModality[],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    reasoning: false,
    contextWindow: generic.contextWindow,
    maxTokens: generic.maxTokens,
  };
  const auth = { apiKey: envApiKeyAuth(`${generic.provider} API key`, ["VELA_LLM_API_KEY"]) };
  // Test-only: a second model on the same endpoint lets per-submission model switching run
  // against one local mock. Never set in production deployments.
  const extraModelId = trimmed("VELA_TEST_LLM_EXTRA_MODEL_ID");

  if (generic.api === "openai-responses") {
    const responses: Model<"openai-responses"> = { ...model, api: "openai-responses" };
    models.setProvider(createProvider<"openai-responses">({
      id: generic.provider,
      name: generic.provider,
      baseUrl: generic.baseUrl,
      auth,
      models: [
        responses,
        ...(extraModelId === undefined ? [] : [{ ...model, id: extraModelId } as Model<"openai-responses">]),
      ],
      api: openAIResponsesApi(),
    }));
    return;
  }

  const completions: Model<"openai-completions"> = { ...model, api: "openai-completions" };
  models.setProvider(createProvider<"openai-completions">({
    id: generic.provider,
    name: generic.provider,
    baseUrl: generic.baseUrl,
    auth,
    models: [
      completions,
      ...(extraModelId === undefined ? [] : [{ ...model, id: extraModelId } as Model<"openai-completions">]),
    ],
    api: openAICompletionsApi(),
  }));
}
