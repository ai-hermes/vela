import assert from "node:assert/strict";
import { test } from "node:test";
import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type Model,
  type ProviderStreams,
} from "@earendil-works/pi-ai";
import { createModels, createProvider } from "@earendil-works/pi-ai/models";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { Harness, MemoryStorage, defineExtension, defineTool, createRegistry } from "@earendil-works/pi-durable";
import { obj, str } from "@earendil-works/pi-schema";
import type { ToolCallRecord } from "../src/protocol.js";
import { createToolAuditExtension, ToolCallDoc, ToolCallIndexDoc } from "../src/tool-audit.js";

const model: Model<"openai-responses"> = {
  id: "stub-1", name: "Stub", api: "openai-responses", provider: "stub",
  baseUrl: "http://unused.invalid", reasoning: false, input: ["text"],
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  contextWindow: 128000, maxTokens: 4096,
};

function userText(messages: readonly { role: string; content?: unknown }[]): string {
  const user = messages.findLast((message) => message.role === "user");
  const content = user?.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) return content.flatMap((item: any) => (item?.type === "text" ? [item.text] : [])).join("");
  return "";
}

/**
 * A stub model that asks for one tool named by the prompt, then answers once a tool result
 * arrives. `echo` gets `{ text }`; every other tool gets `{}`.
 */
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
    return stream;
  }
  const prompt = userText(aiCtx.messages as unknown as { role: string; content?: unknown }[]);
  const name = prompt.startsWith("read") ? "read" : prompt.startsWith("bash") ? "bash" : prompt.startsWith("outer") ? "outer" : "echo";
  const callId = `${name}-${aiCtx.messages.length}`;
  stream.push({
    type: "done", reason: "toolUse",
    message: message([{
      type: "toolCall", id: callId, name,
      arguments: name === "echo" ? { text: prompt } : {},
    }], "toolUse"),
  });
  return stream;
};

/** A registry with local tools named after audited built-ins, plus an unaudited `outer` tool. */
function testRegistry() {
  const registry = createRegistry();
  registry.install(defineExtension({
    name: "test-tools",
    tools: [
      defineTool({
        name: "echo", description: "Echo", parameters: obj({ text: str() }), replay: "safe",
        execute: async ({ text }) => ({
          output: [{ type: "text", text: `echo:${text}` }],
          details: { length: Array.from(text).length },
        }),
      }),
      defineTool({
        name: "outer", description: "Calls echo as a nested call", parameters: obj({}), replay: "safe",
        execute: async (_args, api, context) => {
          await api.details({ stage: "outer" }, context);
          const nested = await api.executeTool("echo", { text: "hi" }, context);
          return {
            output: [{ type: "text", text: `nested:${String(nested.structuredOutput)}` }],
            details: { nestedTaskId: nested.taskId as number },
          };
        },
      }),
      defineTool({
        name: "read", description: "Reports details then a huge output", parameters: obj({}), replay: "safe",
        execute: async (_args, api, context) => {
          await api.details({ fullOutputPath: "/tmp/spill", source: "read" }, context);
          return { output: [{ type: "text", text: "x".repeat(200_000) }] };
        },
      }),
      defineTool({
        name: "bash", description: "Always throws", parameters: obj({}), replay: "safe",
        execute: async () => { throw new Error("kaboom\nsecond line"); },
      }),
    ],
  }));
  registry.install(createToolAuditExtension());
  return registry;
}

function records(index: { calls: readonly { taskId: string }[] }): string[] {
  return index.calls.map((call) => call.taskId);
}

test("tool audit: wrapper records model, nested, details and throws; docs are bounded", { timeout: 30000 }, async () => {
  const models = createModels();
  models.setProvider(createProvider<"openai-responses">({
    id: "stub", name: "Stub",
    auth: { apiKey: { name: "unused", resolve: async () => ({ auth: { type: "api_key", apiKey: "unused" } }) } },
    models: [model], api: { stream: run, streamSimple: run },
  }));
  const harness = await Harness.open(new MemoryStorage(), { models, registry: testRegistry() }, ctx);
  try {
    const conversation = await harness.root(ctx, { agent: { model: { provider: "stub", modelId: "stub-1" } } });

    const echoed = await conversation.submit({ type: "input", content: "echo model-hi" }, ctx);
    await echoed.wait(ctx);
    const outer = await conversation.submit({ type: "input", content: "outer" }, ctx);
    await outer.wait(ctx);
    const big = await conversation.submit({ type: "input", content: "read big" }, ctx);
    await big.wait(ctx);
    const boom = await conversation.submit({ type: "input", content: "bash boom" }, ctx);
    await boom.wait(ctx);

    const index = await harness.snapshot(ToolCallIndexDoc, conversation.id, ctx);
    assert.ok(index, "index document exists");
    assert.ok(index.calls.length >= 4, `expected records, got ${index.calls.length}: ${records(index).join(",")}`);
    for (const submission of [echoed, outer, big, boom]) {
      const matching = index.calls.filter((call: any) => call.submissionIds.includes(submission.id));
      assert.ok(matching.length >= 1, `no index rows for submission ${submission.id}`);
    }

    const load = async (taskId: string): Promise<ToolCallRecord> => {
      const doc = await harness.snapshot(ToolCallDoc, conversation.id, taskId, ctx);
      assert.ok(doc, `detail document for ${taskId}`);
      return doc.record as unknown as ToolCallRecord;
    };

    const modelEcho = index.calls.find((call: any) => call.name === "echo" && call.kind === "model");
    assert.ok(modelEcho, "model echo record");
    const echo = await load(modelEcho!.taskId);
    assert.equal(echo.kind, "model");
    assert.equal(echo.parentCallId, null);
    assert.deepEqual(echo.arguments, { text: "echo model-hi" });
    assert.deepEqual(echo.output, [{ type: "text", text: "echo:echo model-hi" }]);
    assert.deepEqual(echo.details, { length: "echo model-hi".length });
    assert.equal(echo.status, "done");
    assert.equal(echo.truncated, false);

    const nestedEcho = index.calls.find((call: any) => call.name === "echo" && call.kind === "nested");
    assert.ok(nestedEcho, "nested echo record");
    const nested = await load(nestedEcho!.taskId);
    assert.equal(nested.kind, "nested");
    assert.ok(nested.parentCallId?.startsWith("outer-"), `parent ${nested.parentCallId}`);
    assert.equal(nested.callId, `${nested.parentCallId}/1`);
    assert.deepEqual(nested.arguments, { text: "hi" });
    assert.deepEqual(nested.output, [{ type: "text", text: "echo:hi" }]);

    const bigRead = index.calls.find((call: any) => call.name === "read");
    assert.ok(bigRead, "read record");
    const read = await load(bigRead!.taskId);
    assert.deepEqual(read.details, { fullOutputPath: "/tmp/spill", source: "read" });
    assert.equal(read.truncated, true);
    assert.ok(typeof read.originalBytes === "number" && read.originalBytes > 64 * 1024);
    assert.ok(Buffer.byteLength(JSON.stringify(read.output), "utf8") <= 24 * 1024 + 64);
    assert.ok(Buffer.byteLength(JSON.stringify(read), "utf8") <= 64 * 1024);

    const boomCall = index.calls.find((call: any) => call.name === "bash");
    assert.ok(boomCall, "bash record");
    const failed = await load(boomCall!.taskId);
    assert.equal(failed.kind, "model");
    assert.equal(failed.status, "error");
    assert.equal(failed.isError, true);
    assert.equal(failed.error, "kaboom second line");
    assert.equal((failed.error ?? "").includes("\n"), false);
  } finally {
    await harness.close(ctx);
  }
});
