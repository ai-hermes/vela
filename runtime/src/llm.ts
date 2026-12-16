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

  if (generic.api === "openai-responses") {
    const responses: Model<"openai-responses"> = { ...model, api: "openai-responses" };
    models.setProvider(createProvider<"openai-responses">({
      id: generic.provider,
      name: generic.provider,
      baseUrl: generic.baseUrl,
      auth,
      models: [responses],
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
    models: [completions],
    api: openAICompletionsApi(),
  }));
}
