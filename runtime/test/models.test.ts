import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  AGENTGATEWAY_BASE_URL,
  agentGatewayModels,
  assertModelCredentials,
  installAgentGateway,
  selectedModel,
} from "../src/agentgateway.js";

const original = {
  key: process.env.AGENTGATEWAY_API_KEY,
  provider: process.env.VELA_MODEL_PROVIDER,
  model: process.env.VELA_MODEL_ID,
};

afterEach(() => {
  set("AGENTGATEWAY_API_KEY", original.key);
  set("VELA_MODEL_PROVIDER", original.provider);
  set("VELA_MODEL_ID", original.model);
});

function set(name: string, value: string | undefined) {
  if (value === undefined) delete process.env[name];
  else process.env[name] = value;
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
  delete process.env.VELA_MODEL_PROVIDER;
  delete process.env.VELA_MODEL_ID;
  delete process.env.AGENTGATEWAY_API_KEY;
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
  delete process.env.AGENTGATEWAY_API_KEY;
  assert.throws(
    () => assertModelCredentials({ provider: "agentgateway", modelId: "gpt-6-astra" }),
    /AGENTGATEWAY_API_KEY/,
  );
  assert.doesNotThrow(
    () => assertModelCredentials({ provider: "vela", modelId: "deterministic" }),
  );
});
