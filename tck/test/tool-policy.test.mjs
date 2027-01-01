/** #185 S2 black-box TCK. TCK_TOOL_POLICY_VERIFY=1 opts spawned adapters into pre-advertisement verify. */
import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rename, rm, stat, utimes } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { assertAnswerContains, assertCapabilities, assertErrorResponse, assertPendingInputs, extractAnswerText } from "../lib/checks.mjs";
import { fetchTools, hasPendingInputs, newAggregate, offeredToolNames, toolMessagesText, unique } from "../lib/flow.mjs";
import { configuredTargets, startRuntime } from "../lib/runtime-process.mjs";
import { mountRevision, revisionDir, startPolicyFixture, startPolicyMcp, tools } from "../lib/tool-policy-helper.mjs";
const [record, keep] = tools;
const timeout = 120_000;
const verify = process.env.TCK_TOOL_POLICY_VERIFY === "1";
const verifyEnv = {
  "pi-durable": "VELA_PI_CONFIG_REVISION",
  "openai-agents": "VELA_OPENAI_CONFIG_REVISION",
  langgraph: "VELA_LANGGRAPH_CONFIG_REVISION",
};
async function capabilities(runtime) {
  const response = await runtime.client.raw("GET", "/capabilities");
  assert.equal(response.status, 200, response.text);
  const { features } = assertCapabilities(response.body, runtime.harness);
  if (Object.hasOwn(features, "toolPolicy")) assert.equal(typeof features.toolPolicy, "boolean");
  if (features.toolPolicy) assert.equal(features.configRevision, "verify", "D6 requires verified revisions");
  return features;
}

async function submit(client, config, fields = {}) {
  const response = await client.submit({ requestId: unique("policy"), aggregateId: newAggregate("policy"),
    prompt: "Reply with ok", config, ...fields });
  assert.equal(response.status, 202, response.text);
  assert.ok(Number.isSafeInteger(response.body?.submissionId) && response.body.submissionId > 0, response.text);
  return response.body;
}

async function done(client, id, expected = "policy-answer") {
  const result = await client.waitForTerminal(id);
  assert.equal(result.status, "done", JSON.stringify(result));
  assert.equal(hasPendingInputs(result), false);
  if (expected) assertAnswerContains(result, expected);
  return result;
}

async function listing(runtime, config) {
  const { client, mock } = runtime;
  const before = mock.calls.length;
  mock.setScript([{ text: "policy-answer" }]);
  const { submissionId } = await submit(client, config);
  assert.deepEqual((await done(client, submissionId)).config, config);
  assert.equal(mock.calls.length, before + 1);
  return offeredToolNames(mock.calls[before]).sort();
}

function toolCall(name) {
  return { id: `call_${unique("policy").slice(0, 22)}`, name, arguments: { value: unique("side-effect") } };
}

function modelResult(modelRequest, id) {
  const messages = modelRequest.body.messages.filter((message) => message.role === "tool" && message.tool_call_id === id);
  assert.equal(messages.length, 1, `expected one model-visible result for ${id}`);
  const result = toolMessagesText({ body: { messages } });
  assert.ok(result, "tool result must contain text");
  return result;
}

function assertDenied(entry, channel) {
  assert.ok(entry, `${channel} must retain the original call ID`);
  assert.equal(entry.status, "error", channel);
  assert.equal(entry.isError, true, channel);
  assert.deepEqual(entry.arguments, {}, channel);
  assert.ok(entry.diagnostics?.some(({ code }) => code === "tool_denied"), channel);
}

async function pending(client, id, call) {
  const result = await client.waitForPending(id);
  assert.equal(result.state, "interrupted", JSON.stringify(result));
  assertPendingInputs(result.pendingInputs);
  assert.equal(result.pendingInputs.length, 1);
  const [entry] = result.pendingInputs;
  assert.equal(entry.kind, "tool_approval");
  assert.equal(entry.name, call.name);
  assert.equal(entry.callId, call.id);
  assert.deepEqual(entry.arguments, call.arguments);
  return entry;
}

async function approve(runtime, calls, id, entry, call, before) {
  const { client, mock } = runtime;
  assert.equal(calls.length, before, "tool must wait for approval before executing");
  const body = { idempotencyKey: unique("approve"), target: entry.id, kind: "approve", payload: {} };
  const input = () => client.raw("POST", `/submissions/${id}/input`, { body });
  const accepted = await input();
  assert.equal(accepted.status, 202, accepted.text);
  assert.equal(accepted.body.accepted, true);
  assert.equal(accepted.body.submissionId, id);
  assert.ok(accepted.body.inputId);
  const result = await done(client, id);
  assert.match(modelResult(mock.calls.at(-1), call.id), new RegExp(call.arguments.value));
  const history = (await fetchTools(client, id)).filter((tool) => tool.callId === call.id);
  assert.equal(history.length, 1);
  assert.equal(history[0].status, "done");
  const replay = await input();
  assert.equal(replay.status, 202, replay.text);
  assert.deepEqual(replay.body, accepted.body);
  assert.deepEqual(calls.slice(before), [call.arguments.value], "approval and receipt replay execute the tool once");
  return result;
}

async function approvalCases(runtime, root, calls, approvals) {
  // Each source names a different tool. Both stay visible pending approval.
  const config = await mountRevision(root, `{"approvalConfig":{"tools":["${keep.canonical}"]}}`);
  const { client, mock } = runtime;
  for (const { provider } of tools) {
    const call = toolCall(provider);
    const before = calls.length;
    const first = mock.calls.length;
    mock.setScript([{ toolCalls: [call] }, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, config);
    await mock.waitForCalls(first + 1);
    assert.ok(offeredToolNames(mock.calls[first]).includes(provider), "approval rules keep tools visible");
    if (approvals) {
      const entry = await pending(client, submissionId, call);
      await approve(runtime, calls, submissionId, entry, call, before);
    } else {
      await done(client, submissionId);
      assert.match(modelResult(mock.calls.at(-1), call.id), /\bapproval_required\b/);
      assert.equal(calls.length, before, "approval without capability must block execution");
    }
  }
}

async function policyCases(t, runtime, root, calls, features) {
  const { client, mock } = runtime;
  const mount = (bytes) => mountRevision(root, bytes);
  const empty = await mount('{"toolConfig":{"allow":[]}}');
  await t.test("absent and empty allow, malformed legacy rules, and MCP deny precedence", async () => {
    const baseline = await listing(runtime);
    for (const { provider } of tools) assert.ok(baseline.includes(provider), `fixture must register ${provider}`);
    assert.deepEqual(await listing(runtime, await mount('{"toolConfig":{"deny":[]}}')), baseline);
    assert.deepEqual(await listing(runtime, empty), []);
    assert.deepEqual(await listing(runtime, await mount('{"toolConfig":{"allow":null}}')), []);
    for (const deny of [record.canonical, record.provider]) {
      const config = await mount(`{"toolConfig":{"allow":["mcp:policy/*"],"deny":["${deny}"]}}`);
      assert.deepEqual(await listing(runtime, config), [keep.provider]);
    }
  });

  await t.test("forced denied call preserves ID, redacts both audit channels and differs from unknown", async () => {
    const denied = toolCall(record.provider);
    const unknown = toolCall("tck_unregistered");
    const before = calls.length;
    const first = mock.calls.length;
    const gate = Promise.withResolvers();
    // Real adapters need the SSE observer attached before the denial settles; the HTTP fixture
    // replays its retained snapshot, so it is observed after the follow-up model call.
    const liveAdapter = runtime.workspaceRoot !== undefined;
    mock.setScript([{ ...(liveAdapter ? { delayMs: 300 } : {}), toolCalls: [denied, unknown] }, () => gate.promise]);
    const { submissionId } = await submit(client, empty);
    const progress = liveAdapter ? client.waitForProgress(submissionId, (frame) => frame.tools?.some(
      (entry) => entry.callId === denied.id && entry.status === "error")) : undefined;
    try {
      await mock.waitForCalls(first + 2);
      const followup = mock.calls[first + 1];
      const { error } = JSON.parse(modelResult(followup, denied.id));
      assert.equal(error.code, "tool_denied");
      assert.ok(typeof error.message === "string" && error.message.trim());
      assert.ok(!error.message.includes(denied.arguments.value));
      const unknownResult = modelResult(followup, unknown.id);
      assert.doesNotMatch(unknownResult, /tool_denied/);
      assert.match(unknownResult, /unknown|unavailable|not[_ ](?:found|available|registered)|does not exist/i);
      const frame = await (progress ?? client.waitForProgress(submissionId, (candidate) => candidate.tools?.some(
        (entry) => entry.callId === denied.id && entry.status === "error")));
      assertDenied(frame.tools.find((entry) => entry.callId === denied.id), "live progress");
    } finally {
      gate.resolve({ text: "policy-answer" });
    }
    await done(client, submissionId);
    assertDenied((await fetchTools(client, submissionId)).find((entry) => entry.callId === denied.id), "/tools");
    assert.equal(calls.length, before, "neither denied nor unknown calls can reach MCP");
  });

  await t.test(`revision and environment approval union (${features.approvals || "fail closed"})`, () =>
    approvalCases(runtime, root, calls, features.approvals));

  await t.test("in-flight policy stays pinned while new admissions switch and roll back", async () => {
    const original = await mount(`{"toolConfig":{"allow":["${keep.canonical}"]}}`);
    const dir = revisionDir(root, original.digest);
    const held = `${dir}.unmounted`;
    const first = mock.calls.length;
    const before = calls.length;
    const gate = Promise.withResolvers();
    const call = toolCall(keep.provider);
    mock.setScript([() => gate.promise, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, original);
    try {
      await mock.waitForCalls(first + 1);
      assert.deepEqual(offeredToolNames(mock.calls[first]), [keep.provider]);
      await rename(dir, held);
    } finally {
      gate.resolve({ toolCalls: [call] });
    }
    assert.deepEqual((await done(client, submissionId)).config, original);
    assert.deepEqual(calls.slice(before), [call.arguments.value]);
    assert.deepEqual(offeredToolNames(mock.calls[first + 1]), [keep.provider]);
    assert.deepEqual(await listing(runtime, empty), []);
    await rename(held, dir);
    assert.deepEqual(await listing(runtime, original), [keep.provider]);
  });

  await t.test("restart resumes pinned policy after its revision is unmounted", {
    skip: !features.approvals && "restart probe uses durable tool_approval",
  }, async () => {
    const original = await mount(`{"approvalConfig":{"tools":["${keep.canonical}"]},"toolConfig":{"allow":["${keep.canonical}"]}}`);
    const call = toolCall(keep.provider);
    const before = calls.length;
    const fields = { requestId: unique("restart"), aggregateId: newAggregate("restart") };
    mock.setScript([{ toolCalls: [call] }, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, original, fields);
    const entry = await pending(client, submissionId, call);
    await rename(revisionDir(root, original.digest), join(root, `unmounted-restart-${original.digest.slice(-12)}`));
    if (features.suspend) {
      const slept = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(slept.status, 200, slept.text);
    }
    await runtime.restart();
    if (features.suspend) {
      const woken = await runtime.client.raw("POST", "/wake", { body: {} });
      assert.equal(woken.status, 200, woken.text);
    }
    const missing = await runtime.client.submit({ requestId: unique("unmounted"), prompt: "Reply with ok", config: original });
    assertErrorResponse(missing, 409, "new admission cannot use the unmounted revision");
    assert.equal((await submit(runtime.client, empty, fields)).submissionId, submissionId);
    assert.deepEqual(await pending(runtime.client, submissionId, call), entry);
    assert.deepEqual((await approve(runtime, calls, submissionId, entry, call, before)).config, original);
    assert.deepEqual(offeredToolNames(mock.calls.at(-1)), [keep.provider]);
    assert.deepEqual(await listing(runtime, empty), []);
  });
}

const localToolNames = ["bash", "write"];
const localApprovalTool = "write";
const localEnvironmentApproval = "bash";
const mcpSupport = { "pi-durable": true, "openai-agents": false, langgraph: false };

function localToolCall(name) {
  const value = unique("side-effect");
  const id = `call_${unique("policy").slice(0, 22)}`;
  if (name === "write") {
    const fileName = `${value}.txt`;
    const content = unique("content");
    const call = { id, name, arguments: { path: fileName, content } };
    const find = (runtime) => findWorkspaceFile(runtime.workspaceRoot, fileName);
    return {
      call,
      evidence: fileName,
      async assertAbsent(runtime) {
        assert.equal(await find(runtime), undefined, "write target must not exist before approval");
      },
      async assertExecuted(runtime) {
        const path = await find(runtime);
        assert.ok(path, "approved write must create its target file");
        assert.equal(await readFile(path, "utf8"), content);
      },
      async prepareReplay(runtime) {
        const path = await find(runtime);
        assert.ok(path, "write target must exist before replay");
        await utimes(path, new Date(0), new Date(0));
      },
      async assertNotReexecuted(runtime) {
        const path = await find(runtime);
        assert.ok(path, "write target must still exist after replay");
        assert.equal((await stat(path)).mtimeMs, 0, "receipt replay must not rewrite the file");
        assert.equal(await readFile(path, "utf8"), content);
      },
    };
  }
  const fileName = `bash-${value}.txt`;
  const command = `printf '${value}\\n' >> ${fileName} && cat ${fileName}`;
  const call = { id, name, arguments: { command } };
  const countExecutions = async (runtime) => {
    const path = await findWorkspaceFile(runtime.workspaceRoot, fileName);
    if (path === undefined) return 0;
    const text = await readFile(path, "utf8");
    return text.split("\n").filter((line) => line === value).length;
  };
  return {
    call,
    evidence: value,
    async assertAbsent(runtime) {
      assert.equal(await countExecutions(runtime), 0, "bash side-effect file must not exist before approval");
    },
    async assertExecuted(runtime) {
      assert.equal(await countExecutions(runtime), 1, "approved bash must append exactly once");
    },
    async prepareReplay() {},
    async assertNotReexecuted(runtime) {
      assert.equal(await countExecutions(runtime), 1, "receipt replay must not execute bash again");
    },
  };
}

async function findWorkspaceFile(directory, name) {
  let entries;
  try { entries = await readdir(directory, { withFileTypes: true }); }
  catch (error) {
    if (error.code === "ENOENT") return undefined;
    throw error;
  }
  for (const entry of entries) {
    if (entry.isFile() && entry.name === name) return join(directory, entry.name);
    if (entry.isDirectory()) {
      const found = await findWorkspaceFile(join(directory, entry.name), name);
      if (found) return found;
    }
  }
  return undefined;
}

const escapeRegExp = (value) => value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

async function localApprove(runtime, id, entry, call, oracle) {
  const { client, mock } = runtime;
  const before = mock.calls.length;
  const body = { idempotencyKey: unique("approve"), target: entry.id, kind: "approve", payload: {} };
  const input = () => client.raw("POST", `/submissions/${id}/input`, { body });
  const accepted = await input();
  assert.equal(accepted.status, 202, accepted.text);
  assert.equal(accepted.body.accepted, true);
  assert.equal(accepted.body.submissionId, id);
  assert.ok(accepted.body.inputId);
  const result = await done(client, id);
  assert.equal(mock.calls.length, before + 1, "approval releases exactly one follow-up model call");
  assert.match(modelResult(mock.calls.at(-1), call.id), new RegExp(escapeRegExp(oracle.evidence)));
  const history = (await fetchTools(client, id)).filter((tool) => tool.callId === call.id);
  assert.equal(history.length, 1);
  assert.equal(history[0].status, "done");
  await oracle.assertExecuted(runtime);
  await oracle.prepareReplay(runtime);
  const replay = await input();
  assert.equal(replay.status, 202, replay.text);
  assert.deepEqual(replay.body, accepted.body);
  await oracle.assertNotReexecuted(runtime);
  return result;
}

async function localApprovalCases(runtime, root, approvals) {
  // `write` is required by the revision, `bash` by VELA_APPROVAL_TOOLS. Both stay visible.
  const config = await mountRevision(root, `{"approvalConfig":{"tools":["${localApprovalTool}"]}}`);
  const { client, mock } = runtime;
  for (const name of localToolNames) {
    const oracle = localToolCall(name);
    const { call } = oracle;
    const first = mock.calls.length;
    mock.setScript([{ toolCalls: [call] }, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, config);
    await mock.waitForCalls(first + 1);
    assert.ok(offeredToolNames(mock.calls[first]).includes(name), "approval rules keep tools visible");
    if (approvals) {
      const entry = await pending(client, submissionId, call);
      await oracle.assertAbsent(runtime);
      await localApprove(runtime, submissionId, entry, call, oracle);
    } else {
      await done(client, submissionId);
      assert.match(modelResult(mock.calls.at(-1), call.id), /\bapproval_required\b/);
      await oracle.assertAbsent(runtime);
    }
  }
}

async function localPolicyCases(t, runtime, root, features) {
  const { client, mock } = runtime;
  const mount = (bytes) => mountRevision(root, bytes);
  const empty = await mount('{"toolConfig":{"allow":[]}}');

  await t.test("deny hides tools from the model list (absent/empty allow and malformed legacy rules)", async () => {
    const baseline = await listing(runtime);
    for (const name of localToolNames) assert.ok(baseline.includes(name), `adapter must expose baseline tool ${name}`);
    assert.deepEqual(await listing(runtime, await mount('{"toolConfig":{"deny":[]}}')), baseline);
    assert.deepEqual(await listing(runtime, empty), []);
    assert.deepEqual(await listing(runtime, await mount('{"toolConfig":{"allow":null}}')), []);
    assert.deepEqual(await listing(runtime, await mount('{"toolConfig":{"allow":["bash","write"]}}')), ["bash", "write"]);
    for (const deny of localToolNames) {
      const visible = await listing(runtime, await mount(`{"toolConfig":{"deny":["${deny}"]}}`));
      assert.ok(!visible.includes(deny), `denied tool ${deny} must not be offered to the model`);
      const other = localToolNames.find((name) => name !== deny);
      assert.ok(visible.includes(other), `non-denied baseline tool ${other} must remain visible`);
    }
  });

  await t.test("forced denied call returns tool_denied and is audited under the original call ID", async () => {
    const { call: denied } = localToolCall("write");
    const unknown = { id: `call_${unique("policy").slice(0, 22)}`, name: "tck_unregistered",
      arguments: { value: unique("unknown") } };
    const first = mock.calls.length;
    const gate = Promise.withResolvers();
    // Delay the scripted turn so the SSE observer attaches before the tool result settles.
    mock.setScript([{ delayMs: 300, toolCalls: [denied, unknown] }, () => gate.promise]);
    const { submissionId } = await submit(client, empty);
    const progress = client.waitForProgress(submissionId, (frame) =>
      frame.tools?.some((entry) => entry.callId === denied.id && entry.status === "error"));
    try {
      await mock.waitForCalls(first + 2);
      const followup = mock.calls[first + 1];
      const { error } = JSON.parse(modelResult(followup, denied.id));
      assert.equal(error.code, "tool_denied");
      assert.ok(typeof error.message === "string" && error.message.trim());
      assert.ok(!error.message.includes(denied.arguments.path));
      const unknownResult = modelResult(followup, unknown.id);
      assert.doesNotMatch(unknownResult, /tool_denied/);
      assert.match(unknownResult, /unknown|unavailable|not[_ ](?:found|available|registered)|does not exist/i);
      const frame = await progress;
      assertDenied(frame.tools.find((entry) => entry.callId === denied.id), "live progress");
    } finally {
      gate.resolve({ text: "policy-answer" });
    }
    await done(client, submissionId);
    assertDenied((await fetchTools(client, submissionId)).find((entry) => entry.callId === denied.id), "/tools");
    assert.equal(await findWorkspaceFile(runtime.workspaceRoot, denied.arguments.path), undefined,
      "denied write must not execute");
  });

  await t.test(`revision and environment approval union triggers tool_approval pending (${features.approvals || "fail closed"})`, () =>
    localApprovalCases(runtime, root, features.approvals));

  await t.test("rollback applies the older revision to the next submission while in-flight policy stays pinned", async () => {
    const original = await mount('{"toolConfig":{"allow":["write"]}}');
    const newer = await mount('{"toolConfig":{"allow":["bash"]}}');
    assert.deepEqual(await listing(runtime, newer), ["bash"]);
    assert.deepEqual(await listing(runtime, original), ["write"], "rollback to the older revision governs the next submission");

    const dir = revisionDir(root, original.digest);
    const held = `${dir}.unmounted`;
    const first = mock.calls.length;
    const gate = Promise.withResolvers();
    const { call, assertExecuted } = localToolCall("write");
    mock.setScript([() => gate.promise, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, original);
    try {
      await mock.waitForCalls(first + 1);
      assert.deepEqual(offeredToolNames(mock.calls[first]), ["write"]);
      await rename(dir, held);
    } finally {
      gate.resolve({ toolCalls: [call] });
    }
    assert.deepEqual((await done(client, submissionId)).config, original);
    assert.doesNotMatch(modelResult(mock.calls[first + 1], call.id), /tool_denied/);
    await assertExecuted(runtime);
    assert.deepEqual(offeredToolNames(mock.calls[first + 1]), ["write"]);
    assert.deepEqual(await listing(runtime, empty), []);
    await rename(held, dir);
    assert.deepEqual(await listing(runtime, original), ["write"]);
  });

  await t.test("restart resumes pinned policy after its revision is unmounted", {
    skip: !features.approvals && "restart probe uses durable tool_approval",
  }, async () => {
    const original = await mount('{"approvalConfig":{"tools":["write"]},"toolConfig":{"allow":["write"]}}');
    const oracle = localToolCall("write");
    const { call } = oracle;
    const fields = { requestId: unique("restart"), aggregateId: newAggregate("restart") };
    mock.setScript([{ toolCalls: [call] }, { text: "policy-answer" }]);
    const { submissionId } = await submit(client, original, fields);
    const entry = await pending(client, submissionId, call);
    await rename(revisionDir(root, original.digest), join(root, `unmounted-restart-${original.digest.slice(-12)}`));
    if (features.suspend) {
      const slept = await client.raw("POST", "/prepare-sleep", { body: {} });
      assert.equal(slept.status, 200, slept.text);
    }
    await runtime.restart();
    if (features.suspend) {
      const woken = await runtime.client.raw("POST", "/wake", { body: {} });
      assert.equal(woken.status, 200, woken.text);
    }
    const missing = await runtime.client.submit({ requestId: unique("unmounted"), prompt: "Reply with ok", config: original });
    assertErrorResponse(missing, 409, "new admission cannot use the unmounted revision");
    assert.equal((await submit(runtime.client, empty, fields)).submissionId, submissionId);
    assert.deepEqual(await pending(runtime.client, submissionId, call), entry);
    assert.deepEqual((await localApprove(runtime, submissionId, entry, call, oracle)).config, original);
    assert.deepEqual(offeredToolNames(mock.calls.at(-1)), ["write"]);
    assert.deepEqual(await listing(runtime, empty), []);
  });
}

async function tempRoot(t) {
  const root = await mkdtemp(join(tmpdir(), "vela-tool-policy-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

for (const adapter of configuredTargets()) {
  test(`${adapter} tool policy`, { timeout }, async (t) => {
    const runtime = await startRuntime(adapter);
    let features;
    try {
      features = await capabilities(runtime);
      await t.test("submission without config still completes", async () => {
        if (!runtime.external) return listing(runtime);
        const { submissionId } = await submit(runtime.client);
        assert.ok(extractAnswerText(await done(runtime.client, submissionId, null)).trim());
      });
    } finally {
      await runtime.stop();
    }
    const skip = runtime.external ? "external target owns the model, mount and process lifecycle"
      : !features.toolPolicy && !verify ? "features.toolPolicy is absent or false" : false;
    await t.test("verified tool policy", { skip }, async (t) => {
      const root = await tempRoot(t);
      const supportsMcp = mcpSupport[adapter] === true;
      const mcp = supportsMcp ? await startPolicyMcp(t, root) : undefined;
      const candidate = await startRuntime(adapter, { env: {
        ...(mcp?.env ?? {}),
        VELA_CONFIG_DIR: root,
        VELA_APPROVAL_TOOLS: supportsMcp
          ? `${localEnvironmentApproval},${record.provider}`
          : localEnvironmentApproval,
        VELA_DURABLE_PENDING: "1",
        ...(verify ? { [verifyEnv[adapter]]: "verify" } : {}),
      } });
      t.after(() => candidate.stop());
      const enabled = await capabilities(candidate);
      // Pre-P8 adapters can run internal verify while still advertising echo.
      if (!verify) assert.equal(enabled.toolPolicy, true);
      await localPolicyCases(t, candidate, root, enabled);
      if (mcp) await policyCases(t, candidate, root, mcp.calls, enabled);
    });
  });
}

test("tool policy HTTP fixture exercises S2 with approvals on and off", { timeout }, async (t) => {
  const root = await tempRoot(t);
  const { runtime, calls } = await startPolicyFixture(t, root, true);
  await policyCases(t, runtime, root, calls, await capabilities(runtime));
  await t.test("approval fails closed with capability disabled", async (t) => {
    const dir = await tempRoot(t);
    const { runtime, calls } = await startPolicyFixture(t, dir, false);
    assert.equal((await capabilities(runtime)).approvals, false);
    await approvalCases(runtime, dir, calls, false);
  });
});
