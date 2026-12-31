import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { Agent, OpenAIProvider, Runner, RunState, tool } from "@openai/agents";
import { z } from "zod";
import { createMockModelServer } from "./openai-agents-mock.js";

for (const scenario of ["before dispatch", "parked approval", "omitted call ID"] as const) {
  test(`SDK tool call checkpoint: ${scenario}`, { timeout: 5000 }, async (t) => {
    const id = "call_original";
    const replacement = "call_reissued";
    const mock = await createMockModelServer(({ index, body }) => {
      const messages = body.messages as { role: string }[];
      if (messages.some(({ role }) => role === "tool")) return { text: "continued" };
      return { toolCalls: [{
        ...(scenario === "omitted call ID" ? {} : { id: index === 1 ? id : replacement }),
        name: "probe", arguments: {},
      }] };
    });
    t.after(() => mock.close());
    const provider = new OpenAIProvider({ baseURL: mock.url, apiKey: "mock", useResponses: false });
    const bodyIds: string[] = [];
    const agent = new Agent({
      name: "probe-agent", model: await provider.getModel("mock"),
      tools: [tool({
        name: "probe", description: "Return a constant", parameters: z.object({}),
        needsApproval: scenario === "parked approval",
        execute(_args, _context, details) {
          assert.ok(details?.toolCall);
          bodyIds.push(details.toolCall.callId);
          return "probe result";
        },
      })],
    });
    const runner = new Runner({ tracingDisabled: true });
    const live = await runner.run(agent, "probe", { stream: true });
    if (scenario === "omitted call ID") {
      await Promise.all([
        assert.rejects(async () => { for await (const _ of live) { /* drain */ } }, /missing a non-empty call ID/),
        assert.rejects(live.completed, /missing a non-empty call ID/),
      ]);
      assert.deepEqual(bodyIds, []);
      return;
    }

    let snapshot: string | undefined;
    for await (const event of live) {
      if (scenario !== "before dispatch" || event.type !== "run_item_stream_event"
        || event.item.type !== "tool_call_item") continue;
      assert.deepEqual(bodyIds, []);
      snapshot = live.state.toString();
    }
    await live.completed;
    if (scenario === "parked approval") snapshot = live.state.toString();
    assert.ok(snapshot);
    const root = await mkdtemp(join(tmpdir(), "vela-oa-run-state-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const path = join(root, "run-state.json");
    await writeFile(path, snapshot);
    const state = await RunState.fromString(agent, await readFile(path, "utf8"));
    if (scenario === "parked approval") {
      assert.deepEqual(bodyIds, []);
      const [approval] = state.getInterruptions();
      assert.equal(approval?.rawItem.type, "function_call");
      assert.equal(approval.rawItem.callId, id);
      state.approve(approval);
    } else {
      assert.equal(state._generatedItems.some((item) => item.type === "tool_call_item"), false);
      assert.deepEqual(state.getInterruptions(), []);
    }
    const before = mock.calls.length;
    const resumed = await runner.run(agent, state, { stream: true });
    for await (const _ of resumed) { /* drain */ }
    await resumed.completed;
    assert.deepEqual(bodyIds, scenario === "parked approval" ? [id] : [id, replacement]);
    if (scenario === "before dispatch") {
      assert.deepEqual(mock.calls[before]?.body.messages, [{ role: "user", content: "probe" }]);
    } else {
      assert.deepEqual((mock.calls[before]?.body.messages as { role: string }[]).find(({ role }) => role === "tool"),
        { role: "tool", tool_call_id: id, content: "probe result" });
    }
  });
}
