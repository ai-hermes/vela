import assert from "node:assert/strict";
import { homedir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  ConfigError,
  DEFAULT_INSTRUCTIONS,
  parseApi,
  resolveConfig,
  resolveDurablePending,
} from "../src/adapters/openai-agents/config.js";

test("resolveConfig maps explicit options and defaults to Responses", () => {
  const config = resolveConfig({
    baseURL: "http://127.0.0.1:9000/v1",
    apiKey: "k",
    model: "m",
    workspaceRoot: "/tmp/vela-oa",
    stateRoot: "/tmp/vela-oa-state",
  }, {});
  assert.equal(config.baseURL, "http://127.0.0.1:9000/v1");
  assert.equal(config.apiKey, "k");
  assert.equal(config.model, "m");
  assert.equal(config.api, "responses");
  assert.equal(config.workspaceRoot, "/tmp/vela-oa");
  assert.equal(config.stateRoot, "/tmp/vela-oa-state");
  assert.equal(config.adapterRoot, "/tmp/vela-oa-state/openai-agents");
  assert.equal(config.harnessId, "openai-agents");
  assert.equal(config.instructions, DEFAULT_INSTRUCTIONS);
});

test("resolveConfig defaults the state root outside the workspace", () => {
  const config = resolveConfig({ baseURL: "http://x/v1", apiKey: "k", model: "m" }, {});
  assert.equal(config.stateRoot, join(homedir(), ".vela-state"));
  assert.equal(config.adapterRoot, join(homedir(), ".vela-state", "openai-agents"));
  assert.ok(config.adapterRoot !== config.workspaceRoot, "metadata must not live in the workspace root");
});

test("resolveConfig resolves the provider and available models per §7.6", () => {
  const env: NodeJS.ProcessEnv = {
    VELA_LLM_BASE_URL: "http://x/v1",
    VELA_LLM_API_KEY: "k",
    VELA_LLM_MODEL: "default-model",
    VELA_LLM_PROVIDER: "openai-compatible",
    VELA_LLM_AVAILABLE_MODELS: " model-a, model-b, model-a ",
  };
  const config = resolveConfig({}, env);
  assert.equal(config.provider, "openai-compatible");
  // The deployment default is always available; duplicates are dropped.
  assert.deepEqual(config.availableModels, ["default-model", "model-a", "model-b"]);

  // Provider defaults to openai-compatible and the test-only extra id is honoured.
  const extra = resolveConfig(
    { baseURL: "http://x/v1", apiKey: "k", model: "m" },
    { VELA_TEST_LLM_EXTRA_MODEL_ID: "mock-extra" },
  );
  assert.equal(extra.provider, "openai-compatible");
  assert.deepEqual(extra.availableModels, ["m", "mock-extra"]);

  // An explicit options list wins over the env.
  const overridden = resolveConfig(
    { baseURL: "http://x/v1", apiKey: "k", model: "m", provider: "internal-gw", availableModels: ["a", "b"] },
    { VELA_LLM_AVAILABLE_MODELS: "env-a" },
  );
  assert.equal(overridden.provider, "internal-gw");
  assert.deepEqual(overridden.availableModels, ["m", "a", "b"]);
});

test("resolveConfig reads Vela env and explicit options win", () => {
  const env: NodeJS.ProcessEnv = {
    VELA_LLM_BASE_URL: "https://lab.example/v1",
    VELA_LLM_API_KEY: "env-key",
    VELA_LLM_MODEL: "env-model",
    VELA_LLM_API: "chat_completions",
    VELA_WORKSPACE_ROOT: "/tmp/env-root",
    VELA_STATE_DIR: "/tmp/env-state",
    VELA_HARNESS_ID: "custom-harness",
  };
  const fromEnv = resolveConfig({}, env);
  assert.equal(fromEnv.baseURL, "https://lab.example/v1");
  assert.equal(fromEnv.api, "chat_completions");
  assert.equal(fromEnv.workspaceRoot, "/tmp/env-root");
  assert.equal(fromEnv.stateRoot, "/tmp/env-state");
  assert.equal(fromEnv.adapterRoot, "/tmp/env-state/openai-agents");
  assert.equal(fromEnv.harnessId, "custom-harness");

  const overridden = resolveConfig({ model: "explicit-model", api: "responses" }, env);
  assert.equal(overridden.model, "explicit-model");
  assert.equal(overridden.api, "responses");
});

test("resolveConfig rejects missing or invalid configuration with a clear message", () => {
  assert.throws(() => resolveConfig({ apiKey: "k", model: "m" }, {}), /VELA_LLM_BASE_URL is required/);
  assert.throws(
    () => resolveConfig({ baseURL: "not-a-url", apiKey: "k", model: "m" }, {}),
    /absolute http\(s\) URL/,
  );
  assert.throws(
    () => resolveConfig({ baseURL: "ftp://x/v1", apiKey: "k", model: "m" }, {}),
    /absolute http\(s\) URL/,
  );
  assert.throws(
    () => resolveConfig({ baseURL: "http://x/v1", model: "m" }, {}),
    /VELA_LLM_API_KEY is required/,
  );
  assert.throws(
    () => resolveConfig({ baseURL: "http://x/v1", apiKey: "k" }, {}),
    /VELA_LLM_MODEL is required/,
  );
  assert.throws(
    () => resolveConfig({ baseURL: "http://x/v1", apiKey: "k", model: "m" }, { VELA_LLM_API: "grpc" }),
    /VELA_LLM_API must be/,
  );
});

test("parseApi accepts the documented aliases", () => {
  assert.equal(parseApi(undefined), "responses");
  assert.equal(parseApi("responses"), "responses");
  assert.equal(parseApi("openai-responses"), "responses");
  assert.equal(parseApi("chat_completions"), "chat_completions");
  assert.equal(parseApi("chat-completions"), "chat_completions");
  assert.equal(parseApi("openai-completions"), "chat_completions");
  assert.throws(() => parseApi("bogus"), ConfigError);
});

test("resolveDurablePending defaults off, accepts explicit enable and rejects unknown values", () => {
  assert.equal(resolveDurablePending(undefined, {}), false);
  assert.equal(resolveDurablePending(undefined, { VELA_DURABLE_PENDING: "" }), false);
  assert.equal(resolveDurablePending(undefined, { VELA_DURABLE_PENDING: "   " }), false);
  assert.equal(resolveDurablePending(true, { VELA_DURABLE_PENDING: "0" }), true);
  assert.equal(resolveDurablePending(false, { VELA_DURABLE_PENDING: "1" }), false);
  for (const value of ["0", "false", "off", "no"]) {
    assert.equal(resolveDurablePending(undefined, { VELA_DURABLE_PENDING: value }), false, value);
  }
  for (const value of ["1", "true", "on", "yes"]) {
    assert.equal(resolveDurablePending(undefined, { VELA_DURABLE_PENDING: value }), true, value);
  }
  for (const value of ["flase", "disable", "2"]) {
    assert.throws(
      () => resolveDurablePending(undefined, { VELA_DURABLE_PENDING: value }),
      (error: unknown) => error instanceof ConfigError && /VELA_DURABLE_PENDING/.test(error.message),
      value,
    );
  }
  assert.equal(
    resolveConfig({ baseURL: "http://x/v1", apiKey: "k", model: "m" }, {}).durablePending,
    false,
  );
  assert.equal(
    resolveConfig(
      { baseURL: "http://x/v1", apiKey: "k", model: "m" },
      { VELA_DURABLE_PENDING: "on" },
    ).durablePending,
    true,
  );
  assert.throws(
    () => resolveConfig(
      { baseURL: "http://x/v1", apiKey: "k", model: "m" },
      { VELA_DURABLE_PENDING: "flase" },
    ),
    /VELA_DURABLE_PENDING/,
  );
});
