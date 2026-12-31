import assert from "node:assert/strict";
import test from "node:test";
import {
  OpenAIToolCallGate,
  type GateCall,
  type ToolCallPolicyInstruction,
} from "../src/openai-agents-tool-call-gate.js";
import { PENDING_ARGUMENTS_MAX_BYTES, type ProtocolJson } from "../src/protocol.js";

const call: GateCall = {
  agentName: "vela", callId: "call_1", name: "write", arguments: { path: "notes.txt", content: "original" },
};

function restart(gate: OpenAIToolCallGate): OpenAIToolCallGate {
  return OpenAIToolCallGate.restore(JSON.parse(JSON.stringify(gate.snapshot())));
}

test("hook allow opens manual approval in series with a distinct target and the same call ID", () => {
  const invocation = { ...call, manualApprovalRequired: true };
  let gate = new OpenAIToolCallGate({ matchAll: true });
  const parked = gate.register(invocation, 10);
  assert.deepEqual(parked, {
    kind: "pending", callId: call.callId, callIdentity: call.callId,
    pending: {
      id: "policy_call_1", kind: "approval", callId: call.callId, name: call.name,
      arguments: call.arguments, createdAt: 10, expiresAt: null,
    },
  });
  assert.deepEqual(gate.resolveApproval("pi_call_1", { kind: "approve", payload: {} }), { status: 409 });
  assert.equal(gate.start(call.callId), undefined);

  gate = restart(gate);
  assert.deepEqual(gate.register(invocation, 20), parked);
  const allowed = gate.resolvePolicyInput("policy_call_1", { kind: "approve", payload: {} }, 30);
  assert.equal(allowed.status, 202);
  assert.equal(allowed.outcome.kind, "pending");
  assert.deepEqual(allowed.outcome.pending, {
    id: "pi_call_1", kind: "tool_approval", callId: call.callId, name: call.name,
    arguments: call.arguments, createdAt: 30, expiresAt: null,
  });

  gate = restart(gate);
  assert.deepEqual(gate.register(invocation, 40), allowed.outcome);
  assert.deepEqual(gate.resolvePolicy("policy_call_1", "deny", 40), { status: 409 });
  assert.equal(gate.start(call.callId), undefined);
  assert.equal(gate.resolveApproval("pi_call_1", { kind: "approve", payload: {} }).status, 202);
  assert.deepEqual(gate.start(call.callId)?.arguments, call.arguments);
});

test("wire allow without configured manual approval permits execution after restart", () => {
  let gate = new OpenAIToolCallGate({ selectors: ["write"] });
  gate.register(call, 10);
  const result = gate.resolvePolicyInput("policy_call_1", { kind: "approve", payload: {} }, 20);
  assert.equal(result.status, 202);
  assert.equal(result.outcome.kind, "ready");
  gate = restart(gate);
  assert.deepEqual(gate.register(call, 30), result.outcome);
  assert.deepEqual(gate.start(call.callId), { callId: call.callId, name: call.name, arguments: call.arguments });
});

test("unapproved wire encodings for require_approval leave the policy wait intact", () => {
  const gate = new OpenAIToolCallGate({ matchAll: true });
  const parked = gate.register(call, 10);
  const decision = { decision: "require_approval" };
  assert.deepEqual(gate.resolvePolicyInput("policy_call_1", { kind: "approve", payload: decision }, 20), { status: 400 });
  assert.deepEqual(gate.resolvePolicyInput("policy_call_1", { kind: "custom", payload: decision }, 20), { status: 400 });
  const restored = restart(gate);
  assert.deepEqual(restored.register(call, 30), parked);
  assert.equal(restored.start(call.callId), undefined);
  const expired = restored.resolvePolicyInput("policy_call_1", {
    kind: "error", payload: { code: "expired", message: "Policy decision expired" },
  }, 40);
  assert.equal(expired.status, 202);
  assert.equal(expired.outcome.kind, "settled");
  assert.equal(expired.outcome.isError, true);
  assert.equal(restored.start(call.callId), undefined);
});

test("D10 survives restart when an internal decision adds manual approval to an unconfigured call", () => {
  const invalid: ProtocolJson[] = [
    { arguments: {} }, { arguments: { ...call.arguments, path: "changed.txt" } }, { path: "different.txt" },
    { reason: "" }, JSON.parse('{"__proto__":{}}'), null, [], false, "",
  ];
  for (const decision of ["allow", "require_approval"] as const) {
    const invocation = decision === "allow" ? { ...call, manualApprovalRequired: true } : call;
    let gate = new OpenAIToolCallGate({ matchAll: true });
    const hook = gate.register(invocation, 10);
    assert.equal(hook.kind, "pending");
    gate = restart(gate);
    const manual = gate.resolvePolicy("policy_call_1", decision, 20);
    assert.equal(manual.status, 202);
    assert.equal(manual.outcome.kind, "pending");
    assert.equal(manual.outcome.pending.kind, "tool_approval");
    assert.equal(manual.outcome.pending.callId, hook.pending.callId);
    assert.notEqual(manual.outcome.pending.id, hook.pending.id);
    gate = restart(gate);
    assert.deepEqual(gate.resolvePolicyInput(hook.pending.id, { kind: "approve", payload: {} }, 30), { status: 409 });
    for (const payload of invalid) {
      assert.deepEqual(gate.resolveApproval(manual.outcome.pending.id, { kind: "approve", payload }), { status: 400 });
      assert.deepEqual(gate.register(invocation, 30), manual.outcome);
      assert.equal(gate.start(call.callId), undefined);
    }
    assert.equal(gate.resolveApproval(manual.outcome.pending.id, { kind: "approve", payload: {} }).status, 202);
    gate = restart(gate);
    assert.deepEqual(gate.start(call.callId)?.arguments, call.arguments);
    const settled = gate.settle(call.callId, "written");
    gate = restart(gate);
    assert.deepEqual(gate.register(invocation, 40), settled);
    assert.equal(gate.start(call.callId), undefined);
  }
});

test("static denial short-circuits the hook and either denial path stays settled without execution", () => {
  for (const staticDenied of [true, false]) {
    const gate = new OpenAIToolCallGate({ matchAll: true });
    const invocation = { ...call, staticDenied, manualApprovalRequired: true };
    const initial = gate.register(invocation, 10);
    assert.equal(initial.kind, staticDenied ? "settled" : "pending");
    const decision = gate.resolvePolicyInput("policy_call_1", { kind: "reject", payload: { reason: "tck denied" } }, 20);
    assert.equal(decision.status, staticDenied ? 409 : 202);
    const resumed = restart(gate);
    assert.deepEqual(resumed.register(invocation, 30), {
      kind: "settled", callId: call.callId, callIdentity: call.callId, isError: true,
      output: { error: { code: "tool_denied", message: "Tool call denied by policy." } },
    });
    let executions = 0;
    if (gate.start(call.callId)) executions++;
    if (resumed.start(call.callId)) executions++;
    assert.equal(executions, 0);
    assert.deepEqual(resumed.resolveApproval("pi_call_1", { kind: "approve", payload: {} }), { status: 409 });
    assert.deepEqual(resumed.resolvePolicy("policy_call_1", "allow", 40), { status: 409 });
  }
});

test("selectors match registered MCP identities, complete server labels, and exact aliases", () => {
  const mcp: GateCall = {
    ...call, name: "provider_name", canonicalName: "mcp:memory-store/write", aliases: ["legacy_write"],
  };
  for (const selector of ["mcp:memory-store/*", "mcp:memory-store/write", "provider_name", "legacy_write"]) {
    const result = new OpenAIToolCallGate({ selectors: [selector] }).register(mcp, 10);
    assert.equal(result.kind, "pending", selector);
    assert.equal(result.pending.name, mcp.name);
  }
  for (const selector of ["mcp:memory/*", "mcp:memory-store/read", "write"]) {
    assert.equal(new OpenAIToolCallGate({ selectors: [selector] }).register(mcp, 10).kind, "ready", selector);
  }
  const gate = new OpenAIToolCallGate({ selectors: ["mcp:memory-store/*"] });
  assert.equal(gate.register({ ...call, name: "mcp_memory-store_write" }, 10).kind, "ready");
});

test("manual-only calls retain argument overrides when the hook does not match", () => {
  const gate = new OpenAIToolCallGate({ selectors: ["read"] });
  const parked = gate.register({ ...call, manualApprovalRequired: true }, 10);
  assert.equal(parked.kind, "pending");
  assert.equal(parked.pending.kind, "tool_approval");
  const args = { path: "edited.txt" };
  assert.equal(gate.resolveApproval(parked.pending.id, { kind: "approve", payload: { arguments: args } }).status, 202);
  assert.deepEqual(restart(gate).start(call.callId)?.arguments, args);
});

test("a manual rejection or expiry settles a gated call and cannot later unlock execution", () => {
  const inputs: Parameters<OpenAIToolCallGate["resolveApproval"]>[1][] = [
    { kind: "reject", payload: {} },
    { kind: "error", payload: { code: "expired", message: "TTL elapsed" } },
  ];
  for (const input of inputs) {
    const gate = new OpenAIToolCallGate({ matchAll: true });
    gate.register(call, 10);
    gate.resolvePolicy("policy_call_1", "require_approval", 20);
    const result = gate.resolveApproval("pi_call_1", input);
    assert.equal(result.status, 202);
    assert.equal(result.outcome.kind, "settled");
    assert.equal(result.outcome.isError, true);
    const resumed = restart(gate);
    assert.deepEqual(resumed.register(call, 30), result.outcome);
    assert.equal(resumed.start(call.callId), undefined);
  }
});

test("restore keeps suffixed identities, replays settled output, and never reclaims a started call", () => {
  let gate = new OpenAIToolCallGate({ matchAll: true });
  const second = { ...call, arguments: { path: "second.txt", content: "original" } };
  const literalSuffix = { ...call, callId: "call_1#2" };
  assert.equal(gate.register(call, 10).callIdentity, "call_1");
  assert.equal(gate.register(second, 10).callIdentity, "call_1#2");
  assert.equal(gate.register(literalSuffix, 10).callIdentity, "call_1#2#2");
  gate.resolvePolicy("policy_call_1", "allow", 20);
  gate.resolvePolicy("policy_call_1#2", "allow", 20);
  assert.ok(gate.start("call_1"));
  const settled = gate.settle("call_1", { result: "first" });
  assert.deepEqual(gate.start("call_1#2"), { callId: "call_1", name: "write", arguments: second.arguments });

  gate = restart(gate);
  assert.deepEqual(gate.register(call, 30), settled);
  assert.equal(gate.start("call_1"), undefined);
  assert.deepEqual(gate.settle("call_1", "later result"), settled);
  const reordered = { ...second, arguments: { content: "original", path: "second.txt" } };
  assert.deepEqual(gate.register(reordered, 30), { kind: "started", callId: "call_1", callIdentity: "call_1#2" });
  assert.equal(gate.start("call_1#2"), undefined);
  const recovered = gate.settle("call_1#2", "recovered");
  assert.deepEqual(restart(gate).register(second, 40), recovered);
  const waiting = gate.register(literalSuffix, 30);
  assert.equal(waiting.kind, "pending");
  assert.equal(waiting.pending.id, "policy_call_1#2#2");
  assert.equal(waiting.pending.callId, "call_1#2");
});

test("admission rejects malformed instructions and bounds pending arguments in UTF-8 bytes", () => {
  for (const instruction of [
    null, {}, { matchAll: false }, { matchAll: true, selectors: ["write"] }, { selectors: [] },
    { selectors: ["read", "read"] }, { selectors: ["read\n"] }, { selectors: ["mcp:Memory/*"] },
    { selectors: ["*"] }, { selectors: ["a".repeat(129)] },
    { selectors: Array.from({ length: 65 }, (_, i) => `tool${i}`) },
  ]) {
    assert.throws(() => new OpenAIToolCallGate(instruction as ToolCallPolicyInstruction), /Invalid toolCallPolicy/);
  }
  const gate = new OpenAIToolCallGate({ matchAll: true });
  const args = { text: "界".repeat((PENDING_ARGUMENTS_MAX_BYTES - 11) / 3) };
  assert.equal(Buffer.byteLength(JSON.stringify(args)), PENDING_ARGUMENTS_MAX_BYTES);
  assert.equal(gate.register({ ...call, arguments: args }, 10).kind, "pending");
  const result = gate.register({ ...call, arguments: { text: args.text + "a" } }, 10);
  assert.equal(result.kind, "settled");
  assert.deepEqual(result.output, {
    error: { code: "arguments_too_large", message: "Tool arguments exceed the pending input size limit." },
  });
  assert.equal(gate.start(result.callIdentity), undefined);
  assert.equal(new OpenAIToolCallGate().register(call, 10).kind, "ready");
});
