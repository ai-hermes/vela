import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type Model,
  type ProviderStreams,
} from "@earendil-works/pi-ai";
import { createModels, createProvider } from "@earendil-works/pi-ai/models";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { AssistantEntry, Harness, MemoryStorage } from "@earendil-works/pi-durable";
import { createExecutionEnvironments } from "../src/runtime.js";
import { createProductionRegistry } from "../src/tools.js";

const model: Model<"openai-responses"> = {
  id: "stub-1", name: "Stub", api: "openai-responses", provider: "stub",
  baseUrl: "http://unused.invalid", reasoning: false, input: ["text"],
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 128000, maxTokens: 4096,
};

/** A model that asks for one `bash` command, then answers once the tool result arrives. */
const run: ProviderStreams["stream"] = (_model, aiCtx) => {
  const stream = createAssistantMessageEventStream();
  const message = (content: AssistantMessage["content"], reason: AssistantMessage["stopReason"]): AssistantMessage => ({
    role: "assistant", content, api: model.api, provider: model.provider, model: model.id,
    usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    stopReason: reason, timestamp: Date.now(),
  });
  const last = aiCtx.messages.at(-1);
  if (last?.role === "toolResult") {
    stream.push({ type: "done", reason: "stop", message: message([{ type: "text", text: "done" }], "stop") });
  } else {
    stream.push({
      type: "done", reason: "toolUse",
      message: message([{
        type: "toolCall", id: "b1", name: "bash",
        arguments: { command: "printf hi > marker.txt && pwd > pwd.txt" },
      }], "toolUse"),
    });
  }
  return stream;
};

/**
 * End-to-end proof that the production registry's coding tools are actually reachable and run in
 * the conversation's own workspace. It uses a stub model and `MemoryStorage`, so it needs no PG,
 * no credentials, and no egress; the real-LLM acceptance is a separate, cluster-side check.
 */
test("production bash tool executes in the conversation workspace", { timeout: 30000 }, async () => {
  const models = createModels();
  models.setProvider(createProvider<"openai-responses">({
    id: "stub", name: "Stub",
    auth: { apiKey: { name: "unused", resolve: async () => ({ auth: { type: "api_key", apiKey: "unused" } }) } },
    models: [model], api: { stream: run, streamSimple: run },
  }));

  const root = mkdtempSync(join(tmpdir(), "vela-production-tools-"));
  const environments = createExecutionEnvironments(root);
  const harness = await Harness.open(new MemoryStorage(), {
    models,
    registry: await createProductionRegistry(),
    env: (target) => environments.get(target),
  }, ctx);
  try {
    const conversation = await harness.root(ctx, { agent: { model: { provider: "stub", modelId: "stub-1" } } });
    const submission = await conversation.submit({ type: "input", content: "run bash" }, ctx);
    const settled = await submission.wait(ctx);
    assert.equal(settled.status, "done", JSON.stringify(settled));
    const answer = await harness.commit((tx) => tx.entry(AssistantEntry, (settled as any).answer), ctx);
    assert.deepEqual((answer?.model?.at(-1)?.content as any[]).at(-1), { type: "text", text: "done" });

    const dir = join(root, String(conversation.id));
    assert.equal(readFileSync(join(dir, "marker.txt"), "utf8"), "hi");
    assert.equal(readFileSync(join(dir, "pwd.txt"), "utf8").trim(), realpathSync(dir));
  } finally {
    await harness.close(ctx);
    await environments.cleanup(ctx);
    rmSync(root, { recursive: true, force: true });
  }
});
