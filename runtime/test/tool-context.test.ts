import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { defineExtension, defineTool, LiveDoc, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { obj } from "@earendil-works/pi-schema";
import { withPiToolContext } from "../src/adapters/pi-durable/tool-context.js";
import { currentToolContext, withToolContext } from "../src/tool-context.js";

const vectors = JSON.parse(readFileSync(new URL("./fixtures/tool-idempotency-keys.json", import.meta.url), "utf8")) as
  [string, [string | null, string | null, string | null, string | null, string | null], string | null][];

test("tool key encoding matches the shared Python vectors", () => {
  for (const [name, [tenant, agent, aggregate, request, call], expected] of vectors) {
    const key = withToolContext({
      tenantId: tenant ?? undefined, agentId: agent ?? undefined, aggregateId: aggregate ?? undefined,
      requestId: request ?? undefined, callId: call ?? undefined,
    }, () => currentToolContext()?.idempotencyKey ?? null);
    assert.equal(key, expected, name);
  }
});

test("tool context survives async execution and clears inherited context for unkeyed calls", async () => {
  const scope = { tenantId: "tenant-1", agentId: "agent-1", aggregateId: "agg-7", requestId: "请求\0🙂", callId: "c\0/1" };
  const key = vectors[0]![2];
  await withToolContext(scope, async () => {
    await Promise.resolve();
    assert.deepEqual(currentToolContext(), { callId: "c\0/1", idempotencyKey: key });
    withToolContext({ ...scope, agentId: undefined }, () => assert.equal(currentToolContext(), undefined));
    assert.equal(currentToolContext()?.idempotencyKey, key);
  });
  assert.equal(currentToolContext(), undefined);
});

test("Pi runs the tool without a key when a metadata lookup throws", async () => {
  for (const failure of ["snapshot", "submission", "identity", "aggregate"]) {
    const failAt = (step: string) => {
      if (failure === step) throw new Error(`unavailable ${step}`);
    };
    let calls = 0;
    const extension = defineExtension({
      name: "test",
      tools: [defineTool({
        name: "probe",
        description: "Probe the tool context",
        parameters: obj({}),
        async execute() {
          calls++;
          assert.equal(currentToolContext(), undefined);
          return { output: [{ type: "text", text: "executed" }] };
        },
      })],
    });
    const tool = withPiToolContext(extension, {
      tenantId: "tenant-1",
      agentId: "agent-1",
      async resolveAggregate() {
        failAt("aggregate");
        return "agg-7";
      },
    }).tools![0]!;
    const api = {
      conversationId: 42,
      callId: "call-1",
      async snapshot(token: unknown) {
        if (token !== LiveDoc) {
          failAt("identity");
          return undefined;
        }
        failAt("snapshot");
        return { run: { inputs: [7] } };
      },
      async commit(fn: (tx: unknown) => Promise<unknown>) {
        return fn({
          async submission() {
            failAt("submission");
            return { requestId: "request-1" };
          },
        });
      },
    } as unknown as ToolExecutionApi;
    assert.deepEqual(await tool.execute({}, api, ctx), { output: [{ type: "text", text: "executed" }] });
    assert.equal(calls, 1, failure);
  }
});
