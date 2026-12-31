import assert from "node:assert/strict";
import { test } from "node:test";
import {
  createToolCallGateSnapshot,
  inheritToolCallGateSnapshot,
  matchesToolCallPolicy,
  parseToolCallPolicy,
  resolveToolCallGate,
  startToolCallGate,
  toolCallPendingInputs,
  type RegisteredToolCall,
} from "../src/tool-call-policy.js";

const call: RegisteredToolCall = {
  callId: "provider-123",
  callIdentity: "provider-123#2",
  toolName: "mcp_memory_read",
  canonicalName: "mcp:memory/read",
  arguments: { path: "original" },
};
const noApprovals = new Set<string>();
const requireHuman = new Set([call.toolName]);
const legacyPin = { hookId: "0c144608-d157-4914-b65f-0565c35fbf55", generation: 7 };
const matchAll = parseToolCallPolicy({ matchAll: true });

function roundTrip<T>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

test("accepts both control-plane ToolCallInstruction JSON vectors", () => {
  assert.equal(parseToolCallPolicy(undefined), undefined);
  assert.deepEqual(parseToolCallPolicy(JSON.parse('{"matchAll":true}')), { matchAll: true });
  assert.deepEqual(parseToolCallPolicy(JSON.parse('{"selectors":["mcp:memory/*","write"]}')), {
    selectors: ["mcp:memory/*", "write"],
  });
});

test("rejects routing metadata and unknown fields on fresh admission", () => {
  for (const invalid of [
    null, [], "policy", { matchAll: true, hookId: legacyPin.hookId },
    { selectors: ["write"], generation: 1 }, { ...legacyPin, matchAll: true }, { matchAll: true, unknown: null },
  ]) {
    assert.throws(() => parseToolCallPolicy(invalid), { status: 400 });
  }
});

test("validates the exclusive selector forms and S1 boundaries", () => {
  const selectors = ["write", "mcp:memory/read", "mcp:memory/*", "a".repeat(128)];
  const policy = parseToolCallPolicy({ selectors });
  selectors[0] = "bash";
  assert.deepEqual(policy, { selectors: ["write", "mcp:memory/read", "mcp:memory/*", "a".repeat(128)] });
  assert.ok(parseToolCallPolicy({ selectors: Array.from({ length: 64 }, (_, i) => `tool_${i}`) }));

  for (const invalid of [
    {}, { matchAll: false }, { matchAll: 1 }, { selectors: null }, { selectors: [] }, { selectors: "write" },
    { selectors: ["write"], matchAll: true }, { selectors: ["write"], matchAll: false },
    { selectors: Array.from({ length: 65 }, (_, i) => `tool_${i}`) },
    ...[
      ["write", "write"], [false], Array(1), ["*"], ["write*"], ["_write"], ["write\n"], ["a".repeat(129)],
      ["é".repeat(65)], ["mcp:memory"], ["mcp:memory/"], ["mcp:Memory/*"], ["mcp:*/write"],
      ["mcp:memory/read*"], ["mcp:memory/read/extra"], [`mcp:${"s".repeat(64)}/*`],
    ].map((selectors) => ({ selectors })),
  ]) {
    assert.throws(() => parseToolCallPolicy(invalid), { status: 400 });
  }
});

test("matches registered canonical and provider names with exact MCP server wildcards", () => {
  for (const selector of [call.toolName, call.canonicalName, "mcp:memory/*"]) {
    assert.ok(matchesToolCallPolicy(parseToolCallPolicy({ selectors: [selector] }), call));
  }
  const memory = parseToolCallPolicy({ selectors: ["mcp:memory/*"] });
  assert.equal(matchesToolCallPolicy(memory, { ...call, canonicalName: "mcp:memory-v2/read" }), false);
  assert.equal(matchesToolCallPolicy(memory, { ...call, canonicalName: "another_tool" }), false);
  assert.equal(matchesToolCallPolicy(undefined, call), false);

  const initial = createToolCallGateSnapshot(parseToolCallPolicy({ selectors: ["write"] }));
  assert.deepEqual(startToolCallGate(initial, call, noApprovals, 10), {
    snapshot: initial, decision: { kind: "allow", arguments: call.arguments },
  });
});

test("hook-only approval releases the saved arguments and retains its receipt", () => {
  const inputArgs = { path: "original" };
  const { snapshot } = startToolCallGate(
    createToolCallGateSnapshot(matchAll), { ...call, arguments: inputArgs }, noApprovals, 10,
  );
  inputArgs.path = "changed";
  const [pending] = toolCallPendingInputs(snapshot);
  assert.deepEqual(pending, {
    id: `tc_hook:${call.callIdentity}`, kind: "approval", callId: call.callId, name: call.toolName,
    arguments: call.arguments, createdAt: 10, expiresAt: null,
  });
  assert.throws(() => resolveToolCallGate(snapshot, {
    kind: "approve", target: pending.id, idempotencyKey: "edit", payload: { arguments: {} },
  }, 15), { status: 400 });

  const request = { kind: "approve", target: pending.id, idempotencyKey: "__proto__", payload: {} } as const;
  const approved = resolveToolCallGate(roundTrip(snapshot), request, 20);
  const restored = roundTrip(approved.snapshot);
  assert.deepEqual(toolCallPendingInputs(restored), []);
  assert.deepEqual(startToolCallGate(restored, call, noApprovals, 90).decision, {
    kind: "allow", arguments: call.arguments,
  });
  assert.deepEqual(resolveToolCallGate(restored, request, 100), { snapshot: restored, inputId: approved.inputId });
  assert.throws(() => resolveToolCallGate(restored, { ...request, idempotencyKey: "new" }, 100), {
    status: 409, message: "input already resolved",
  });
  assert.throws(() => resolveToolCallGate(restored, {
    kind: "message", target: pending.id, idempotencyKey: "wrong-kind", payload: { text: "hello" },
  }, 100), { status: 400 });
});

test("a hook allow and its receipt advance atomically to a distinct human wait", () => {
  const first = startToolCallGate(createToolCallGateSnapshot(matchAll), call, requireHuman, 10).snapshot;
  const [hook] = toolCallPendingInputs(first);
  assert.equal(hook.kind, "approval");
  const hookApproval = { kind: "approve", target: hook.id, idempotencyKey: "hook", payload: {} } as const;

  assert.throws(() => resolveToolCallGate(first, {
    ...hookApproval, target: `tc_human:${call.callIdentity}`,
  }, 15), { status: 404 });

  const approved = resolveToolCallGate(roundTrip(first), hookApproval, 20);
  const restored = roundTrip(approved.snapshot);
  const [human] = toolCallPendingInputs(restored);
  assert.equal(human.kind, "tool_approval");
  assert.equal(human.callId, hook.callId);
  assert.notEqual(human.id, hook.id);
  assert.equal(human.createdAt, 20);
  assert.deepEqual(human.arguments, hook.arguments);
  assert.equal(startToolCallGate(restored, call, noApprovals, 30).snapshot, restored);
  assert.deepEqual(resolveToolCallGate(restored, hookApproval, 40), {
    snapshot: restored, inputId: approved.inputId,
  });

  const humanApproval = { ...hookApproval, target: human.id, idempotencyKey: "human" };
  assert.throws(() => resolveToolCallGate(restored, {
    ...humanApproval, payload: { arguments: hook.arguments },
  }, 40), { status: 400 });
  assert.deepEqual(toolCallPendingInputs(restored), [human]);
  assert.equal(Object.hasOwn(restored.receipts, "human"), false);

  const allowed = resolveToolCallGate(restored, humanApproval, 50);
  assert.notEqual(approved.inputId, allowed.inputId);
  assert.deepEqual(toolCallPendingInputs(allowed.snapshot), []);
  assert.deepEqual(startToolCallGate(roundTrip(allowed.snapshot), call, requireHuman, 60).decision, {
    kind: "allow", arguments: call.arguments,
  });
});

test("hook denial and expiration return controlled tool_denied results without a human wait", () => {
  for (const [decision, message] of [
    [{ kind: "reject", payload: { reason: "untrusted webhook response" } }, "Tool call denied by policy."],
    [{ kind: "reject", payload: { reason: "policy_unavailable" } }, "Tool call policy is unavailable."],
    [{ kind: "error", payload: { code: "expired", message: "untrusted response" } }, "Tool call policy approval expired."],
  ] as const) {
    const first = startToolCallGate(createToolCallGateSnapshot(matchAll), call, requireHuman, 10).snapshot;
    const [hook] = toolCallPendingInputs(first);
    const resolved = resolveToolCallGate(first, { ...decision, target: hook.id, idempotencyKey: "deny" }, 20);
    const restored = roundTrip(resolved.snapshot);
    assert.deepEqual(toolCallPendingInputs(restored), []);
    assert.deepEqual(startToolCallGate(restored, call, requireHuman, 30).decision, {
      kind: "deny", result: { error: { code: "tool_denied", message } },
    });
    assert.throws(() => resolveToolCallGate(restored, {
      kind: "approve", target: hook.id, idempotencyKey: "late", payload: {},
    }, 30), { status: 409, message: "input already resolved" });
  }
});

test("manual-only approval can replace arguments and replays semantically identical JSON", () => {
  const first = startToolCallGate(createToolCallGateSnapshot(), call, requireHuman, 10).snapshot;
  const [human] = toolCallPendingInputs(first);
  assert.equal(human.kind, "tool_approval");
  assert.throws(() => resolveToolCallGate(first, {
    kind: "result", target: human.id, idempotencyKey: "edit", payload: { output: null },
  }, 20), { status: 400 });
  const args = { nested: { first: 1, second: 2 }, tags: ["new"] };
  const request = { kind: "approve", target: human.id, idempotencyKey: "edit", payload: { arguments: args } } as const;
  const approved = resolveToolCallGate(first, request, 30);
  const restored = roundTrip(approved.snapshot);
  assert.deepEqual(startToolCallGate(restored, call, requireHuman, 40).decision, { kind: "allow", arguments: args });
  assert.deepEqual(resolveToolCallGate(restored, {
    ...request, payload: { arguments: { tags: ["new"], nested: { second: 2, first: 1 } } },
  }, 40), { snapshot: restored, inputId: approved.inputId });
  assert.throws(() => resolveToolCallGate(restored, {
    ...request, payload: { arguments: { ...args, tags: ["different"] } },
  }, 40), { status: 409, message: "idempotency key conflict" });
});

test("reused provider call IDs still get distinct pending IDs and share a submission receipt namespace", () => {
  const first = startToolCallGate(createToolCallGateSnapshot(matchAll), call, noApprovals, 10).snapshot;
  const second = startToolCallGate(first, { ...call, callIdentity: "__proto__" }, noApprovals, 20).snapshot;
  const [one, two] = toolCallPendingInputs(second);
  assert.equal(one.callId, two.callId);
  assert.notEqual(one.id, two.id);
  const request = { kind: "approve", idempotencyKey: "same", target: one.id, payload: {} } as const;
  const resolved = resolveToolCallGate(second, request, 30).snapshot;
  assert.deepEqual(toolCallPendingInputs(resolved), [two]);
  assert.throws(() => resolveToolCallGate(resolved, { ...request, target: two.id }, 40), {
    status: 409, message: "idempotency key conflict",
  });
});

test("an input-created submission inherits the pin and starts with its own calls and receipts", () => {
  const first = startToolCallGate(createToolCallGateSnapshot(matchAll), call, noApprovals, 10).snapshot;
  const [hook] = toolCallPendingInputs(first);
  const { snapshot: parent } = resolveToolCallGate(first, {
    kind: "approve", target: hook.id, idempotencyKey: "hook", payload: {},
  }, 20);
  const child = inheritToolCallGateSnapshot(roundTrip(parent));
  assert.deepEqual(child, { policy: { matchAll: true }, calls: {}, receipts: {} });
  assert.equal(startToolCallGate(child, call, noApprovals, 30).decision.kind, "pending");
  assert.deepEqual(inheritToolCallGateSnapshot(roundTrip(createToolCallGateSnapshot())), { calls: {}, receipts: {} });
});

test("resumes a legacy full-pin checkpoint and inherits its selector without routing metadata", () => {
  const policy = { selectors: ["mcp:memory/*"] };
  const first = startToolCallGate(createToolCallGateSnapshot(policy), call, requireHuman, 10).snapshot;
  const legacy = roundTrip({ ...first, policy: { ...policy, ...legacyPin } });
  const [hook] = toolCallPendingInputs(legacy);
  const request = { kind: "approve", target: hook.id, idempotencyKey: "hook", payload: {} } as const;
  const approved = resolveToolCallGate(legacy, request, 20);
  const restored = roundTrip(approved.snapshot);
  assert.equal(toolCallPendingInputs(restored)[0].kind, "tool_approval");
  assert.deepEqual(resolveToolCallGate(restored, request, 30), { snapshot: restored, inputId: approved.inputId });
  const child = inheritToolCallGateSnapshot(restored);
  assert.deepEqual(child, { policy, calls: {}, receipts: {} });
  assert.equal(startToolCallGate(child, call, noApprovals, 30).decision.kind, "pending");
});

test("oversized pending arguments fail at the v2 UTF-8 boundary", () => {
  const start = (length: number) => startToolCallGate(
    createToolCallGateSnapshot(matchAll),
    { ...call, arguments: { x: `é${"a".repeat(length)}` } },
    noApprovals, 10,
  );
  assert.equal(start(8192 - 10).decision.kind, "pending");
  const overLimit = start(8192 - 9);
  assert.equal(overLimit.decision.kind === "deny" && overLimit.decision.result.error.code, "arguments_too_large");
  assert.deepEqual(toolCallPendingInputs(overLimit.snapshot), []);
});
