import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  AGENTGATEWAY_BASE_URL,
  agentGatewayModels,
  installAgentGateway,
} from "../src/agentgateway.js";
import {
  assertModelCredentials,
  genericProvider,
  installConfiguredProviders,
  selectedModel,
} from "../src/llm.js";

const MODEL_ENV = [
  "AGENTGATEWAY_API_KEY",
  "VELA_MODEL_PROVIDER",
  "VELA_MODEL_ID",
  "VELA_LLM_BASE_URL",
  "VELA_LLM_PROVIDER",
  "VELA_LLM_MODEL",
  "VELA_LLM_API_KEY",
  "VELA_LLM_API",
  "VELA_LLM_CONTEXT_WINDOW",
  "VELA_LLM_MAX_TOKENS",
] as const;

const original: Record<string, string | undefined> = Object.fromEntries(
  MODEL_ENV.map((name) => [name, process.env[name]]),
);

afterEach(() => {
  for (const name of MODEL_ENV) set(name, original[name]);
});

function set(name: string, value: string | undefined) {
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
}

/** Every model test starts from "nothing configured", whatever the shell exports. */
function clearModelEnv() {
  for (const name of MODEL_ENV) delete process.env[name];
}

function openAICompatible(overrides: Record<string, string> = {}) {
  set("VELA_LLM_BASE_URL", "https://llm.example.com/v1");
  set("VELA_LLM_MODEL", "qwen-max");
  set("VELA_LLM_API_KEY", "test-only-llm-key");
  for (const [name, value] of Object.entries(overrides)) set(name, value);
}

test("Agent Gateway catalog is complete, unique and uses the configured endpoint", () => {
  assert.equal(agentGatewayModels.length, 19);
  assert.equal(new Set(agentGatewayModels.map((model) => model.id)).size, 19);
  assert.ok(agentGatewayModels.some((model) => model.id === "gpt-6-astra"));
  for (const model of agentGatewayModels) {
    assert.equal(model.provider, "agentgateway");
    assert.equal(model.api, "openai-completions");
    assert.equal(model.baseUrl, AGENTGATEWAY_BASE_URL);
  }
});

test("Agent Gateway auth resolves only from AGENTGATEWAY_API_KEY", async () => {
  const models = createModels();
  installAgentGateway(models);
  delete process.env.AGENTGATEWAY_API_KEY;
  assert.equal(await models.getAuth("agentgateway"), undefined);
  process.env.AGENTGATEWAY_API_KEY = "test-only-agentgateway-key";
  const auth = await models.getAuth("agentgateway");
  assert.equal(auth?.source, "AGENTGATEWAY_API_KEY");
  assert.equal(auth?.auth.apiKey, "test-only-agentgateway-key");
});

test("model selection preserves deterministic default and validates explicit gateway selection", () => {
  clearModelEnv();
  assert.deepEqual(selectedModel(), {
    provider: "vela", modelId: "deterministic", explicitlyConfigured: false,
  });

  process.env.VELA_MODEL_PROVIDER = "agentgateway";
  assert.throws(selectedModel, /AGENTGATEWAY_API_KEY/);
  process.env.AGENTGATEWAY_API_KEY = "test-only-agentgateway-key";
  assert.deepEqual(selectedModel(), {
    provider: "agentgateway", modelId: "gpt-6-astra", explicitlyConfigured: true,
  });
  process.env.VELA_MODEL_ID = "not-a-model";
  assert.throws(selectedModel, /Unsupported LAB model selection/);
});

test("a persisted Agent Gateway selection still requires the key after restart", () => {
  clearModelEnv();
  assert.throws(
    () => assertModelCredentials({ provider: "agentgateway", modelId: "gpt-6-astra" }),
    /AGENTGATEWAY_API_KEY/,
  );
  assert.doesNotThrow(
    () => assertModelCredentials({ provider: "vela", modelId: "deterministic" }),
  );
});

test("OpenAI-compatible selection needs a base URL, a model and a key", () => {
  clearModelEnv();
  assert.equal(genericProvider(), undefined);

  set("VELA_LLM_BASE_URL", "https://llm.example.com/v1");
  assert.throws(selectedModel, /VELA_LLM_MODEL is required/);

  set("VELA_LLM_MODEL", "qwen-max");
  assert.throws(selectedModel, /VELA_LLM_API_KEY/);

  set("VELA_LLM_API_KEY", "test-only-llm-key");
  assert.deepEqual(selectedModel(), {
    provider: "openai-compatible", modelId: "qwen-max", explicitlyConfigured: true,
  });
  assert.deepEqual(genericProvider(), {
    provider: "openai-compatible",
    modelId: "qwen-max",
    baseUrl: "https://llm.example.com/v1",
    api: "openai-completions",
    contextWindow: 128000,
    maxTokens: 8192,
  });

  set("VELA_LLM_PROVIDER", "internal-gw");
  assert.deepEqual(selectedModel(), {
    provider: "internal-gw", modelId: "qwen-max", explicitlyConfigured: true,
  });
});

test("OpenAI-compatible selection rejects contradictions and invalid values", () => {
  clearModelEnv();
  openAICompatible();

  set("VELA_MODEL_PROVIDER", "agentgateway");
  assert.throws(genericProvider, /cannot be combined/);
  set("VELA_MODEL_PROVIDER", undefined);

  set("VELA_MODEL_ID", "gpt-6-astra");
  assert.throws(genericProvider, /cannot be combined/);
  set("VELA_MODEL_ID", undefined);

  for (const bad of ["llm.example.com/v1", "ftp://llm.example.com", "not a url"]) {
    set("VELA_LLM_BASE_URL", bad);
    assert.throws(genericProvider, /absolute http\(s\) URL/, bad);
  }
  set("VELA_LLM_BASE_URL", "https://llm.example.com/v1");

  for (const bad of ["agentgateway", "vela", "Bad Id", "-leading"]) {
    set("VELA_LLM_PROVIDER", bad);
    assert.throws(genericProvider, /VELA_LLM_PROVIDER/, bad);
  }
  set("VELA_LLM_PROVIDER", undefined);

  set("VELA_LLM_API", "anthropic-messages");
  assert.throws(genericProvider, /VELA_LLM_API/);
  set("VELA_LLM_API", undefined);

  for (const [name, bad] of [
    ["VELA_LLM_CONTEXT_WINDOW", "0"],
    ["VELA_LLM_CONTEXT_WINDOW", "1.5"],
    ["VELA_LLM_MAX_TOKENS", "many"],
  ] as const) {
    set(name, bad);
    assert.throws(genericProvider, /positive integer/, `${name}=${bad}`);
    set(name, undefined);
  }

  openAICompatible({
    VELA_LLM_API: "openai-responses",
    VELA_LLM_CONTEXT_WINDOW: "32000",
    VELA_LLM_MAX_TOKENS: "4096",
  });
  assert.deepEqual(genericProvider(), {
    provider: "openai-compatible",
    modelId: "qwen-max",
    baseUrl: "https://llm.example.com/v1",
    api: "openai-responses",
    contextWindow: 32000,
    maxTokens: 4096,
  });
});

test("OpenAI-compatible auth resolves only from VELA_LLM_API_KEY", async () => {
  clearModelEnv();
  openAICompatible();
  delete process.env.VELA_LLM_API_KEY;

  const models = createModels();
  installConfiguredProviders(models);
  assert.equal(await models.getAuth("openai-compatible"), undefined);

  process.env.VELA_LLM_API_KEY = "test-only-llm-key";
  const auth = await models.getAuth("openai-compatible");
  assert.equal(auth?.source, "VELA_LLM_API_KEY");
  assert.equal(auth?.auth.apiKey, "test-only-llm-key");
});

test("the configured provider registers one model on the configured endpoint and api", () => {
  clearModelEnv();
  openAICompatible({ VELA_LLM_API: "openai-responses" });

  const models = createModels();
  installConfiguredProviders(models);

  const provider = models.getProvider("openai-compatible");
  assert.equal(provider?.baseUrl, "https://llm.example.com/v1");
  assert.ok(models.getProvider("agentgateway"), "Agent Gateway stays registered");

  const model = models.getModel("openai-compatible", "qwen-max");
  assert.equal(model?.api, "openai-responses");
  assert.equal(model?.baseUrl, "https://llm.example.com/v1");
  assert.equal(model?.contextWindow, 128000);
  assert.equal(model?.maxTokens, 8192);
  assert.equal(model?.reasoning, false);
  assert.deepEqual(model?.input, ["text"]);
});

test("a persisted OpenAI-compatible selection still requires configuration after restart", () => {
  clearModelEnv();
  const persisted = { provider: "openai-compatible", modelId: "qwen-max" };
  assert.throws(() => assertModelCredentials(persisted), /is not configured/);

  openAICompatible();
  delete process.env.VELA_LLM_API_KEY;
  assert.throws(() => assertModelCredentials(persisted), /VELA_LLM_API_KEY/);

  set("VELA_LLM_API_KEY", "test-only-llm-key");
  assert.doesNotThrow(() => assertModelCredentials(persisted));

  // A provider this process never registered must not be served silently.
  assert.throws(
    () => assertModelCredentials({ provider: "someone-elses-gateway", modelId: "qwen-max" }),
    /is not configured/,
  );
});
