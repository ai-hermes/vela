import assert from "node:assert/strict";
import { test } from "node:test";
import {
  AdapterUnsupportedError,
  createAdapterFromEnv,
  resolveHarnessAdapterKind,
  type HarnessAdapter,
} from "../src/harness/adapter.js";
import { CAPABILITIES_FEATURES } from "../src/protocol.js";

/** A throwaway environment: the ambient VELA_* variables never leak into these unit tests. */
function env(overrides: Record<string, string | undefined> = {}): NodeJS.ProcessEnv {
  return { ...overrides } as NodeJS.ProcessEnv;
}

test("resolveHarnessAdapterKind: default, trimming, and rejection of unknown values", () => {
  assert.equal(resolveHarnessAdapterKind(env()), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "   " })), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: " pi-durable " })), "pi-durable");
  assert.equal(resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "openai-agents" })), "openai-agents");
  assert.throws(
    () => resolveHarnessAdapterKind(env({ VELA_HARNESS_ADAPTER: "other" })),
    /pi-durable.*openai-agents/,
  );
});

test("createAdapterFromEnv: default is pi-durable with the frozen v1 capabilities", async () => {
  const created = await createAdapterFromEnv({ harnessId: "unit-pi", env: env(), workspaceRoot: "/tmp/vela-unit" });
  assert.equal(created.harnessId, "unit-pi");
  assert.equal(created.health().harnessId, "unit-pi");
  assert.equal(created.health().state, "closed");
  assert.deepEqual(created.capabilities(), {
    protocolVersion: "1",
    harness: "pi-durable",
    features: { ...CAPABILITIES_FEATURES },
  });
});

test("createAdapterFromEnv: an empty harness id fails loudly", async () => {
  await assert.rejects(
    createAdapterFromEnv({ env: env({ VELA_HARNESS_ADAPTER: "pi-durable" }) }),
    /harness id is required/i,
  );
});

test("createAdapterFromEnv: illegal VELA_HARNESS_ADAPTER fails at startup", async () => {
  await assert.rejects(
    createAdapterFromEnv({ harnessId: "unit-bad", env: env({ VELA_HARNESS_ADAPTER: "nope" }) }),
    /VELA_HARNESS_ADAPTER/,
  );
});

test("createAdapterFromEnv: openai-agents missing module fails with a clear startup error", async () => {
  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-openai-missing",
      env: env({
        VELA_HARNESS_ADAPTER: "openai-agents",
        VELA_OPENAI_ADAPTER_MODULE: "./missing-openai-adapter-does-not-exist.js",
      }),
    }),
    /openai-agents[\s\S]*cannot load adapter module/,
  );
});

test("createAdapterFromEnv: openai-agents module without the factory fails clearly", async () => {
  await assert.rejects(
    createAdapterFromEnv({
      harnessId: "unit-openai-no-factory",
      env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
      importModule: async () => ({ somethingElse: true }),
    }),
    /does not export\s+createOpenAIHarnessAdapter/,
  );
});

test("createAdapterFromEnv: openai-agents factory receives the agreed options", async () => {
  let received: Record<string, unknown> | undefined;
  const fake: HarnessAdapter = {
    harnessId: "unit-openai",
    capabilities: () => ({ protocolVersion: "1", harness: "openai-agents", features: { ...CAPABILITIES_FEATURES } }),
    open: async () => ({ state: "ready", harnessId: "unit-openai" }),
    close: async () => {},
    health: () => ({ state: "ready", harnessId: "unit-openai" }),
    ready: async () => {},
    submit: async (input) => ({ submissionId: 1, status: "placed", requestId: input.requestId }),
    status: async () => undefined,
    progress: async () => {},
    toolCalls: async () => ({ tools: [], nextCursor: null }),
    prepareSleep: async () => { throw new AdapterUnsupportedError("no sleep"); },
    wake: async () => {},
  };
  const created = await createAdapterFromEnv({
    harnessId: "unit-openai",
    workspaceRoot: "/tmp/vela-openai-unit",
    env: env({ VELA_HARNESS_ADAPTER: "openai-agents" }),
    importModule: async () => ({
      createOpenAIHarnessAdapter: (options: Record<string, unknown>) => {
        received = options;
        return fake;
      },
    }),
  });
  assert.deepEqual(received?.harnessId, "unit-openai");
  assert.deepEqual(received?.workspaceRoot, "/tmp/vela-openai-unit");
  assert.equal(typeof received?.env, "object");
  assert.equal(received?.connection, undefined);
  assert.equal(created, fake);
  assert.deepEqual(created.capabilities().harness, "openai-agents");
});

test("createAdapterFromEnv: default harnessId falls back to VELA_HARNESS_ID", async () => {
  const created = await createAdapterFromEnv({
    env: env({ VELA_HARNESS_ID: "unit-from-env" }),
    workspaceRoot: "/tmp/vela-unit",
  });
  assert.equal(created.harnessId, "unit-from-env");
});
