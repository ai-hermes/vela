/** Runtime-side #187 TCK. The driver plays the control plane over HTTP. */
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { assertAnswerContains } from "../lib/checks.mjs";
import { fetchTools, toolMessagesText, newAggregate, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import {
  TOOL, PLAIN, STATIC_DENY, HUMAN_APPROVAL, appendCall, effect, mountPolicyRevision, startPolicyReference,
} from "../lib/tool-call-policy-helper.mjs";

const MATCH = { selectors: [TOOL] };
const ALL = { matchAll: true };
const ANSWER = { text: "tool policy scenario complete" };
const turn = (call) => ({ toolCalls: [call] });
const effectFile = () => `${unique("policy")}.txt`;

function body(response, status = 200) {
  assert.equal(response.status, status, response.text);
  return response.body;
}

async function capabilities(runtime) {
  const { features: advertised } = body(await runtime.client.raw("GET", "/capabilities"));
  const features = { ...runtime.health?.features, ...advertised };
  assert.ok([undefined, false, true].includes(features.toolCallPolicy), "features.toolCallPolicy must be boolean when present");
  if (features.toolCallPolicy === true) {
    assert.equal(features.configRevision, "verify");
    assert.equal(features.toolPolicy, true);
    // The value domain for approvals follows runtime-protocol-v2.md §8.
    assert.ok(features.approvals !== undefined && features.approvals !== false);
  }
  return features;
}

function request(config, toolCallPolicy) {
  return { requestId: unique("policy"), aggregateId: newAggregate("policy"), prompt: ANSWER.text, config, toolCallPolicy };
}

function admissionReceipt(response, created) {
  const { created: creationFlag, ...receipt } = body(response, 202);
  // The Python SDK includes a per-response creation flag alongside the stable receipt.
  if (creationFlag !== undefined) assert.equal(creationFlag, created);
  return receipt;
}

async function submit(runtime, config, policy, ...calls) {
  runtime.mock.setScript([...calls.map(turn), ANSWER]);
  const input = request(config, policy);
  const receipt = admissionReceipt(await runtime.client.submit(input), true);
  assert.ok(Number.isSafeInteger(receipt.submissionId) && receipt.submissionId > 0);
  return { id: receipt.submissionId, input, receipt };
}

async function pending(client, id, kind, call) {
  const record = await client.waitForRecord(id, (value) => value.pendingInputs?.length ||
    ["done", "unanswered"].includes(value.status), { label: `${kind} checkpoint or terminal state` });
  assert.equal(record.state, "interrupted", JSON.stringify(record));
  assert.equal(record.pendingInputs.length, 1, "only one gate can be open for a single invocation");
  const [wait] = record.pendingInputs;
  assert.equal(wait.kind, kind);
  assert.equal(wait.callId, call.id);
  assert.equal(wait.name, call.name);
  assert.equal(wait.arguments?.command, call.arguments.command);
  assert.ok(typeof wait.id === "string" && wait.id.length > 0);
  return wait;
}

function decision(target, kind = "approve", payload = {}) {
  return { idempotencyKey: unique("policy-input"), target: target.id, kind, payload };
}

async function resolve(client, id, request, expected = 202) {
  const result = body(await client.raw("POST", `/submissions/${id}/input`, { body: request }), expected);
  if (expected === 202) {
    assert.equal(result.submissionId, id);
    assert.equal(result.accepted, true);
    assert.ok(typeof result.inputId === "string" && result.inputId.length > 0);
  }
  return result;
}

async function finish(client, id) {
  const record = await client.waitForRecord(id, (value) => value.pendingInputs?.length ||
    ["done", "unanswered"].includes(value.status), { label: "terminal state without another gate" });
  assert.equal(record.status, "done", JSON.stringify(record));
  assert.equal(record.pendingInputs?.length ?? 0, 0);
  assertAnswerContains(record, ANSWER.text);
}

async function restart(runtime, features) {
  if (features.suspend) {
    assert.equal(body(await runtime.client.raw("POST", "/prepare-sleep", { body: {} })).state, "sleeping");
  }
  await runtime.restart();
  const { client } = runtime;
  if (features.suspend) {
    assert.equal(body(await client.raw("POST", "/wake", { body: {} })).state, "ready");
    body(await client.raw("GET", "/readyz"));
  }
  return client;
}

async function denied(runtime, id, call, file, aggregateId) {
  await finish(runtime.client, id);
  const messages = runtime.mock.calls.at(-1)?.body?.messages ?? [];
  const text = toolMessagesText({ body: { messages: messages.filter((message) => message.tool_call_id === call.id) } });
  const result = JSON.parse(text);
  assert.equal(result.error?.code, "tool_denied");
  assert.ok(typeof result.error.message === "string" && result.error.message.length > 0);
  assert.equal(await effect(runtime, file, aggregateId), null);
  if (runtime.adapter) {
    const record = (await fetchTools(runtime.client, id)).find((tool) => tool.callId === call.id);
    assert.equal(record?.isError, true);
    assert.deepEqual(record.arguments, {});
    assert.ok(record.diagnostics.some(({ code }) => code === "tool_denied"));
  }
}

async function invalidAdmission(client, config) {
  for (const policy of [{}, { selectors: [] }, { ...ALL, ...MATCH }]) {
    body(await client.submit(request(config, policy)), 400);
  }
}

async function scenarios(t, runtime, root, features) {
  const plain = await mountPolicyRevision(root, "tck-policy-plain", PLAIN);
  const staticDeny = await mountPolicyRevision(root, "tck-policy-deny", STATIC_DENY);
  const human = await mountPolicyRevision(root, "tck-policy-human", HUMAN_APPROVAL);

  await t.test("D7 rejects ambiguous or empty admission instructions", () => invalidAdmission(runtime.client, plain));

  await t.test("S1 static deny takes precedence over a matching hook", async () => {
    const file = effectFile();
    const call = appendCall(file, "x");
    const { id, input } = await submit(runtime, staticDeny, MATCH, call);
    await denied(runtime, id, call, file, input.aggregateId);
  });

  await t.test("D12 selector miss runs without a hook wait", async () => {
    const file = effectFile();
    const { id, input } = await submit(runtime, plain, { selectors: ["write"] }, appendCall(file, "x"));
    await finish(runtime.client, id);
    assert.equal(await effect(runtime, file, input.aggregateId), "x");
  });

  await t.test("ordinary hook allow executes once without a configured human approval", async () => {
    const file = effectFile();
    const call = appendCall(file, "x");
    const { client } = runtime;
    const { id, input } = await submit(runtime, plain, MATCH, call);
    const hook = await pending(client, id, "approval", call);
    await resolve(client, id, decision(hook, "custom"), 400);
    await resolve(client, id, decision(hook, "approve", { arguments: call.arguments }), 400);
    assert.deepEqual(await pending(client, id, "approval", call), hook);
    assert.equal(await effect(runtime, file, input.aggregateId), null);
    await resolve(client, id, decision(hook));
    await finish(client, id);
    assert.equal(await effect(runtime, file, input.aggregateId), "x");
  });

  await t.test("matchAll deny returns tool_denied with the original call ID and zero effects", async () => {
    const file = effectFile();
    const call = appendCall(file, "x");
    const { client } = runtime;
    // Configure human approval too so a reject must bypass that stage entirely.
    const { id, input } = await submit(runtime, human, ALL, call);
    const hook = await pending(client, id, "approval", call);
    await resolve(client, id, decision(hook, "reject", { reason: "tck denied" }));
    await denied(runtime, id, call, file, input.aggregateId);
  });

  await t.test("expired hook approval returns a redacted tool_denied result", async () => {
    const file = effectFile();
    const call = appendCall(file, "x");
    const { id, input } = await submit(runtime, plain, MATCH, call);
    const hook = await pending(runtime.client, id, "approval", call);
    await resolve(runtime.client, id, decision(hook, "error", { code: "expired", message: "expired" }));
    await denied(runtime, id, call, file, input.aggregateId);
  });

  await t.test("D9/D10 configured human approval survives restart after hook allow", async () => {
    const file = effectFile();
    const call = appendCall(file, "x");
    const { client } = runtime;
    const { id, input } = await submit(runtime, human, MATCH, call);
    const hook = await pending(client, id, "approval", call);
    assert.equal(await effect(runtime, file, input.aggregateId), null);
    const allow = decision(hook);
    const hookReceipt = await resolve(client, id, allow);
    const manual = await pending(client, id, "tool_approval", call);
    assert.notEqual(manual.id, hook.id);
    if (runtime.adapter) assert.match(manual.id, /^tc_human:/);
    assert.equal(await effect(runtime, file, input.aggregateId), null);

    const approve = decision(manual);
    await resolve(client, id, { ...approve, payload: { arguments: {} } }, 400);
    assert.deepEqual(await pending(client, id, "tool_approval", call), manual);
    assert.equal(await effect(runtime, file, input.aggregateId), null);
    const recovered = await restart(runtime, features);
    assert.deepEqual(await pending(recovered, id, "tool_approval", call), manual);
    assert.deepEqual(await resolve(recovered, id, allow), hookReceipt);
    const changedCall = appendCall(file, "y").arguments;
    await resolve(recovered, id, { ...approve, payload: { arguments: changedCall } }, 400);
    assert.deepEqual(await pending(recovered, id, "tool_approval", call), manual);
    assert.equal(await effect(runtime, file, input.aggregateId), null);

    const manualReceipt = await resolve(recovered, id, approve);
    await finish(recovered, id);
    assert.deepEqual(await resolve(recovered, id, approve), manualReceipt);
    assert.equal(await effect(runtime, file, input.aggregateId), "x");
  });

  await t.test("hook-only require_approval opens human approval without static configuration", {
    todo: "awaiting the approved webhook/callback decision and runtime /input mapping",
  });

  if (["openai-agents", "langgraph"].includes(runtime.adapter)) {
    await t.test("a protocol tool parks for its event only after hook and human approval", async () => {
      const name = "wait_for_event";
      const call = { id: unique("call-event"), name, arguments: { source: "webhook", key: "policy:event" } };
      const config = await mountPolicyRevision(root, "tck-policy-event", { approvalConfig: { tools: [name] } });
      const { id } = await submit(runtime, config, { selectors: [name] }, call);
      const client = runtime.client;
      const hook = await pending(client, id, "approval", call);
      await resolve(client, id, decision(hook));
      const human = await pending(client, id, "tool_approval", call);
      assert.match(human.id, /^tc_human:/);
      assert.deepEqual(human.arguments, call.arguments);
      await resolve(client, id, decision(human));
      const event = await pending(client, id, "event", call);
      assert.deepEqual(event.arguments, call.arguments);
      await resolve(client, id, decision(event, "result", { output: "policy-event-seen" }));
      await finish(client, id);
      assert.match(toolMessagesText(runtime.mock.calls.at(-1)), /policy-event-seen/);
    });
  }

  await t.test("restart preserves pending identity and receipts without repeating settled effects", async () => {
    const file = effectFile();
    const first = appendCall(file, "a");
    const second = appendCall(file, "b");
    const { id, input, receipt } = await submit(runtime, plain, ALL, first, second);
    const hook = await pending(runtime.client, id, "approval", first);
    const allow = decision(hook);
    const firstReceipt = await resolve(runtime.client, id, allow);
    const waiting = await pending(runtime.client, id, "approval", second);
    assert.notEqual(waiting.id, hook.id);
    assert.equal(await effect(runtime, file, input.aggregateId), "a");
    runtime.child?.kill("SIGKILL");
    if (runtime.adapter === "pi-durable") await delay(1500);
    const client = runtime.child ? (await runtime.restart()).client : await restart(runtime, features);

    assert.deepEqual(await pending(client, id, "approval", second), waiting);
    const replay = admissionReceipt(await client.submit({ ...input, toolCallPolicy: {} }), false);
    assert.deepEqual(replay, receipt, "admission replay must reuse the pin before validating the new instruction");
    assert.deepEqual(await resolve(client, id, allow), firstReceipt);
    await resolve(client, id, { ...allow, kind: "reject", payload: {} }, 409);
    await resolve(client, id, decision(hook), 409);
    assert.equal(await effect(runtime, file, input.aggregateId), "a");

    await resolve(client, id, decision(waiting));
    await finish(client, id);
    assert.deepEqual(await resolve(client, id, allow), firstReceipt);
    assert.equal(await effect(runtime, file, input.aggregateId), "ab");
  });
}

test("tool.call policy — HTTP reference self-check", { timeout: 120000 }, async (t) => {
  const runtime = await startPolicyReference();
  t.after(() => runtime.stop());
  const features = await capabilities(runtime);
  assert.equal(features.toolCallPolicy, true);
  await scenarios(t, runtime, runtime.workspaceRoot, features);
});

for (const adapter of configuredTargets()) {
  test(`TCK tool.call policy — ${adapter}`, { timeout: 180000 }, async (t) => {
    const root = process.env.TCK_TARGET_URL?.trim() ? undefined
      : await mkdtemp(join(tmpdir(), "vela-tck-policy-revisions-"));
    const testMode = root !== undefined && ["pi-durable", "openai-agents", "langgraph"].includes(adapter) &&
      process.env.TCK_TOOL_CALL_POLICY_VERIFY === "1";
    let runtime;
    t.after(async () => {
      try {
        await runtime?.stop();
      } finally {
        if (root) await rm(root, { recursive: true, force: true });
      }
    });
    runtime = await startRuntime(adapter, {
      env: {
        VELA_CONFIG_DIR: root,
        VELA_PI_CONFIG_REVISION: "verify",
        VELA_OPENAI_CONFIG_REVISION: "verify",
        VELA_LANGGRAPH_CONFIG_REVISION: "verify",
        VELA_DURABLE_PENDING: "1",
        VELA_TEST_TOOL_CALL_POLICY: testMode ? "1" : undefined,
        VELA_LEASE_MS: testMode && adapter === "pi-durable" ? "1000" : undefined,
      },
    });
    const features = await capabilities(runtime);
    if (testMode) assert.notEqual(features.toolCallPolicy, true);
    if (features.toolCallPolicy !== true && !testMode) {
      return t.skip("target does not advertise features.toolCallPolicy");
    }
    if (runtime.external) {
      await t.test("D7 malformed instructions cannot be admitted", () => invalidAdmission(runtime.client));
      return t.test("hook decisions and recovery", {
        skip: "requires TCK-controlled model, verified revision fixtures and process",
      }, () => {});
    }
    await scenarios(t, runtime, root, features);
    if (testMode) {
      await t.test("D7 rejects fresh hook instructions with test admission disabled", async () => {
        await runtime.restart({ env: { VELA_TEST_TOOL_CALL_POLICY: undefined } });
        const config = await mountPolicyRevision(root, "tck-policy-default", PLAIN);
        for (const policy of [MATCH, {}, null]) {
          const refusal = body(await runtime.client.submit(request(config, policy)), 400);
          assert.equal(refusal.error, "toolCallPolicy is not supported");
        }
      });
    }
  });
}
