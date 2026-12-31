import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Agent, OpenAIProvider, Runner, RunState, tool } from "@openai/agents";
import { z } from "zod";
import { FileSessionStore } from "../src/adapters/openai-agents/store.js";
import { createMockModelServer } from "./openai-agents-mock.js";

function latch() {
  let release!: () => void;
  const wait = new Promise<void>((resolve) => { release = resolve; });
  return { wait, release };
}

async function probeAgent(url: string, invoke: (id: string) => void | Promise<void>, needsApproval = false) {
  const provider = new OpenAIProvider({ baseURL: url, apiKey: "mock", useResponses: false });
  return new Agent({
    name: "probe-agent",
    model: await provider.getModel("mock"),
    tools: [tool({
      name: "probe",
      description: "Return a constant",
      parameters: z.object({}),
      needsApproval,
      async execute(_args, _context, details) {
        assert.ok(details?.toolCall);
        await invoke(details.toolCall.callId);
        return "probe result";
      },
    })],
  });
}

test("a streamed tool_call_item snapshot reissues the model turn on restore", { timeout: 5000 }, async (t) => {
  const id = "call_original";
  const mock = await createMockModelServer(({ index, body }) => {
    const messages = body.messages as { role: string }[];
    return messages.some((message) => message.role === "tool")
      ? { text: "continued" }
      : { toolCalls: [{ id: index === 1 ? id : `call_reissued_${index}`, name: "probe", arguments: {} }] };
  });
  t.after(() => mock.close());
  const root = await mkdtemp(join(tmpdir(), "vela-oa-run-state-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const store = new FileSessionStore(join(root, "workspace"), join(root, "state"), "probe");
  const bodyIds: string[] = [];
  const entered = latch();
  const body = latch();
  const agent = await probeAgent(mock.url, async (id) => {
    bodyIds.push(id);
    entered.release();
    await body.wait;
  });
  const runner = new Runner({ tracingDisabled: true });
  const live = await runner.run(agent, "probe", { stream: true });
  try {
    for await (const event of live) {
      if (event.type !== "run_item_stream_event" || event.item.type !== "tool_call_item") continue;
      assert.equal(event.item.rawItem.type, "function_call");
      assert.equal(event.item.rawItem.callId, id);
      assert.deepEqual(bodyIds, []);
      const beforeDispatch = live.state.toString();
      await entered.wait;
      await store.writeRunState(1, beforeDispatch);
      await store.writeRunState(2, live.state.toString());
      body.release();
    }
  } finally {
    body.release();
  }
  await live.completed;
  for (const checkpointId of [1, 2]) {
    const snapshot = await store.readRunState(checkpointId);
    assert.ok(snapshot);
    const state = await RunState.fromString(agent, snapshot);
    assert.equal(state._generatedItems.some((item) => item.type === "tool_call_item"), false);
    assert.deepEqual(state.getInterruptions(), []);
    const before = mock.calls.length;
    const resumed = await runner.run(agent, state, { stream: true });
    for await (const _ of resumed) { /* drain */ }
    await resumed.completed;
    assert.deepEqual(mock.calls[before]?.body.messages, [{ role: "user", content: "probe" }]);
    assert.equal(bodyIds.at(-1), `call_reissued_${before + 1}`);
    assert.equal(resumed.finalOutput, "continued");
  }
  assert.equal(bodyIds.filter((callId) => callId === id).length, 1);
});

test("a parked approval retains the original result slot", async (t) => {
  const id = "call_approval";
  const mock = await createMockModelServer(({ index }) => index === 1
    ? { toolCalls: [{ id, name: "probe", arguments: {} }] }
    : { text: "continued" });
  t.after(() => mock.close());
  const bodyIds: string[] = [];
  const agent = await probeAgent(mock.url, (id) => { bodyIds.push(id); }, true);
  const runner = new Runner({ tracingDisabled: true });
  const live = await runner.run(agent, "probe", { stream: true });
  for await (const _ of live) { /* drain */ }
  await live.completed;
  assert.deepEqual(bodyIds, []);
  const restored = await RunState.fromString(agent, live.state.toString());
  const [approval] = restored.getInterruptions();
  assert.equal(approval?.rawItem.type, "function_call");
  assert.equal(approval.rawItem.callId, id);
  restored.approve(approval);
  const resumed = await runner.run(agent, restored, { stream: true });
  for await (const _ of resumed) { /* drain */ }
  await resumed.completed;
  assert.deepEqual(bodyIds, [id]);
  assert.equal(resumed.finalOutput, "continued");
  assert.ok((mock.calls[1]?.body.messages as unknown[]).some((message) =>
    JSON.stringify(message) === JSON.stringify({ role: "tool", tool_call_id: id, content: "probe result" })));
});

test("Chat Completions streaming rejects an omitted provider call ID before dispatch", async (t) => {
  const mock = await createMockModelServer(({ index }) => index === 1
    ? { toolCalls: [{ name: "probe", arguments: {} }] }
    : { text: "continued" });
  t.after(() => mock.close());
  const bodyIds: string[] = [];
  const agent = await probeAgent(mock.url, (id) => { bodyIds.push(id); });
  const live = await new Runner({ tracingDisabled: true }).run(agent, "probe", { stream: true });
  await Promise.all([
    assert.rejects(async () => { for await (const _ of live) { /* drain */ } }, /missing a non-empty call ID/),
    assert.rejects(live.completed, /missing a non-empty call ID/),
  ]);
  assert.deepEqual(bodyIds, []);
  assert.equal(mock.calls.length, 1);
});
