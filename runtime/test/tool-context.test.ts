import assert from "node:assert/strict";
import { test } from "node:test";
import { currentToolContext, withToolContext } from "../src/tool-context.js";

test("tool keys identify a request/call tuple and survive async execution", async () => {
  const keyOf = (requestId: string, callId: string) =>
    withToolContext(requestId, callId, () => currentToolContext()?.idempotencyKey);
  const key = "4efef9a009fb4b64f3e1d3b350696ebc3cac97e681dac8aa2597601d9e205e74";
  assert.equal(keyOf("请求\0🙂", "c\0/1"), key);
  assert.notEqual(keyOf("请求\0🙂", "c\0/2"), key);
  assert.notEqual(keyOf("请求", "🙂\0c\0/1"), key);
  assert.notEqual(keyOf("a\0b", "c"), keyOf("a", "b\0c"));

  await withToolContext("请求\0🙂", "c\0/1", async () => {
    await Promise.resolve();
    assert.deepEqual(currentToolContext(), { callId: "c\0/1", idempotencyKey: key });
    withToolContext("request", undefined, () => assert.equal(currentToolContext(), undefined));
    assert.equal(currentToolContext()?.idempotencyKey, key);
  });
  assert.equal(currentToolContext(), undefined);
});
