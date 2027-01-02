/**
 * Wiring tests for the framework-compatible shim (`createOpenAIHarnessAdapter` in `index.js`).
 *
 * These exercise the structural `HarnessAdapter` surface against the local Chat Completions mock,
 * mirroring how the framework envelope drives an adapter: `open` -> `ready` -> `submit` -> `status`
 * (with the control-plane `answerEntry` shape) -> `progress(id, signal, emit)` -> `toolCalls`,
 * plus the translated error names for `prepareSleep`/`wake`/unconfigured `ready`.
 *
 * The shim is deliberately independent of `runtime/src/harness/adapter.ts` (absent on this branch);
 * assertions therefore check `error.name`/`error.status`, the fields the framework envelope maps.
 */

import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  createOpenAIHarnessAdapter,
  type FrameworkSubmission,
} from "../src/adapters/openai-agents/index.js";
import { createMockModelServer } from "./openai-agents-mock.js";

interface WireSnapshot {
  seq: number;
  text: string;
  tools: Array<{ callId: string; status: string }>;
}

interface AnswerEntry {
  model: Array<{
    provider: string;
    model: string;
    content: Array<{ type: string; text: string }>;
  }>;
}

function mockEnv(baseURL: string, workspaceRoot: string, stateRoot: string): NodeJS.ProcessEnv {
  return {
    VELA_LLM_BASE_URL: baseURL,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "chat_completions",
    VELA_WORKSPACE_ROOT: workspaceRoot,
    VELA_STATE_DIR: stateRoot,
  };
}

test("framework shim wires open/ready/submit/status/progress/toolCalls end to end", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? { toolCalls: [{ id: "wire_call", name: "bash", arguments: { command: "echo wired" } }], delayMs: 150 }
      : { text: "wire answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wiring-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "wire-harness",
    env: { ...mockEnv(mock.url, workspaceRoot, stateRoot), VELA_RUN_BUDGET_PRICING: "1" },
    workspaceRoot,
  });
  try {
    assert.equal(adapter.harnessId, "wire-harness");

    const health = await adapter.open();
    assert.equal(health.state, "ready");
    await adapter.ready();
    assert.equal(adapter.health().state, "ready");

    const input = {
      requestId: "wire-1",
      aggregateId: "default",
      prompt: "please echo wired",
    };
    await assert.rejects(() => adapter.submit({ ...input, runBudget: null }), {
      name: "HttpError",
      status: 400,
      message: "budget pricing snapshot unavailable",
    });
    const submitted = await adapter.submit(input);
    assert.equal(submitted.status, "placed");
    assert.equal(typeof submitted.submissionId, "number");

    // Consume the progress stream through the seam signature; it resolves when the stream ends.
    const frames: WireSnapshot[] = [];
    const controller = new AbortController();
    await adapter.progress(submitted.submissionId, controller.signal, (snapshot) =>
      frames.push(snapshot as WireSnapshot),
    );
    assert.ok(frames.length >= 1, "progress emitted at least one snapshot");
    assert.ok(
      frames.some((frame) => frame.tools.some((tool) => tool.callId === "wire_call")),
      "the bash call appears in a live snapshot",
    );
    assert.equal(frames.at(-1)!.text, "wire answer");

    const status = (await adapter.status(submitted.submissionId)) as FrameworkSubmission;
    assert.equal(status.status, "done");
    assert.deepEqual(status.model, { provider: "openai-compatible", id: "mock-model" });
    const answerEntry = (status as unknown as { answerEntry: AnswerEntry }).answerEntry;
    assert.equal(answerEntry.model[0]!.provider, "openai-compatible");
    assert.equal(answerEntry.model[0]!.model, "mock-model");
    assert.deepEqual(answerEntry.model[0]!.content, [{ type: "text", text: "wire answer" }]);

    const tools = await adapter.toolCalls(submitted.submissionId, { limit: 50 });
    assert.equal(tools.tools.length, 1);
    assert.equal(tools.tools[0]!.callId, "wire_call");
    assert.equal(tools.nextCursor, null);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("framework shim status exposes v2 state for non-terminal submissions and omits it at terminal", async () => {
  const mock = await createMockModelServer((call) =>
    call.index === 1
      ? {
          toolCalls: [{ id: "wire_state_call", name: "bash", arguments: { command: "echo state" } }],
          delayMs: 400,
        }
      : { text: "state answer" },
  );
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wiring-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "state-harness",
    env: {
      ...mockEnv(mock.url, workspaceRoot, stateRoot),
      VELA_DURABLE_PENDING: "1",
      VELA_APPROVAL_TOOLS: "bash",
    },
    workspaceRoot,
  });
  try {
    await adapter.open();
    const submitted = await adapter.submit({ requestId: "state-1", aggregateId: "default", prompt: "state" });
    assert.equal(submitted.status, "placed");
    await mock.waitForCalls(1);
    const running = (await adapter.status(submitted.submissionId)) as FrameworkSubmission;
    assert.equal(running.status, "placed");
    assert.equal(running.state, "running");

    let pending: FrameworkSubmission | undefined;
    const pendingDeadline = Date.now() + 10000;
    while (Date.now() < pendingDeadline) {
      const current = await adapter.status(submitted.submissionId);
      if (
        current?.status === "placed"
        && current.state === "interrupted"
        && (current.pendingInputs as unknown[] | undefined)?.length === 1
      ) {
        pending = current;
        break;
      }
      await delay(20);
    }
    assert.ok(pending, "non-terminal interrupted status exposes state and pendingInputs");
    const pendingInputs = pending.pendingInputs as Array<{ id: string }>;
    await adapter.input!(submitted.submissionId, {
      idempotencyKey: "shim-state-approve",
      kind: "approve",
      target: pendingInputs[0]!.id,
      payload: {},
    });

    let done: FrameworkSubmission | undefined;
    const doneDeadline = Date.now() + 10000;
    while (Date.now() < doneDeadline) {
      const current = await adapter.status(submitted.submissionId);
      if (current?.status === "done") {
        done = current;
        break;
      }
      await delay(20);
    }
    assert.ok(done, "submission reaches done");
    assert.equal("state" in done, false);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("ready throws a 503 HttpError-named error when the harness is not configured", async () => {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wiring-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "unconfigured",
    env: { VELA_WORKSPACE_ROOT: workspaceRoot },
    workspaceRoot,
  });
  try {
    await assert.rejects(
      () => adapter.ready(),
      (error: unknown) => {
        const named = error as { name?: string; status?: number };
        assert.equal(named.name, "HttpError");
        assert.equal(named.status, 503);
        return true;
      },
    );
  } finally {
    await adapter.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("prepareSleep and wake both map an in-flight run to AdapterBusyError", async () => {
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wiring-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "busy-harness",
    env: mockEnv(mock.url, workspaceRoot, stateRoot),
    workspaceRoot,
  });
  try {
    await adapter.open();
    const submitted = await adapter.submit({ requestId: "busy-1", aggregateId: "default", prompt: "slow" });
    assert.equal(submitted.status, "placed");
    await mock.waitForCalls(1);
    await assert.rejects(
      () => adapter.prepareSleep(),
      (error: unknown) => {
        assert.equal((error as { name?: string }).name, "AdapterBusyError");
        return true;
      },
    );
    // Resuming alongside a live run would let two runs write the same submission.
    await assert.rejects(
      () => adapter.wake(),
      (error: unknown) => {
        assert.equal((error as { name?: string }).name, "AdapterBusyError");
        return true;
      },
    );
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("progress resolves immediately when the signal is already aborted", async () => {
  const mock = await createMockModelServer(() => ({ text: "late", delayMs: 5000 }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-wiring-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "abort-harness",
    env: mockEnv(mock.url, workspaceRoot, stateRoot),
    workspaceRoot,
  });
  try {
    await adapter.open();
    const submitted = await adapter.submit({ requestId: "abort-1", aggregateId: "default", prompt: "slow" });
    await mock.waitForCalls(1);
    const controller = new AbortController();
    controller.abort();
    await adapter.progress(submitted.submissionId, controller.signal, () => undefined);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("framework shim hides input by default and exposes it when durable pending is enabled", () => {
  const defaultShim = createOpenAIHarnessAdapter({
    harnessId: "input-default",
    env: { VELA_WORKSPACE_ROOT: "/tmp/vela-oa-wiring", VELA_STATE_DIR: "/tmp/vela-oa-state" },
  });
  assert.equal(defaultShim.input, undefined);
  assert.equal("approvals" in defaultShim.capabilities().features, false);
  assert.equal("subagentCalls" in defaultShim.capabilities().features, false);
  assert.equal("eventWaits" in defaultShim.capabilities().features, false);
  assert.equal("inputInjection" in defaultShim.capabilities().features, false);
  assert.equal(defaultShim.capabilities().features.artifacts, true);

  const enabled = createOpenAIHarnessAdapter({
    harnessId: "input-enabled",
    env: {
      VELA_WORKSPACE_ROOT: "/tmp/vela-oa-wiring",
      VELA_STATE_DIR: "/tmp/vela-oa-state",
      VELA_DURABLE_PENDING: "1",
    },
  });
  assert.equal(typeof enabled.input, "function");
  assert.equal(enabled.capabilities().features.approvals, "live+decisions");
  assert.equal(enabled.capabilities().features.subagentCalls, true);
  assert.equal(enabled.capabilities().features.eventWaits, true);
  assert.equal(enabled.capabilities().features.artifacts, true);
  assert.equal("inputInjection" in enabled.capabilities().features, false);

  const disabled = createOpenAIHarnessAdapter({
    harnessId: "input-disabled",
    env: {
      VELA_WORKSPACE_ROOT: "/tmp/vela-oa-wiring",
      VELA_STATE_DIR: "/tmp/vela-oa-state",
      VELA_DURABLE_PENDING: "0",
    },
  });
  assert.equal(disabled.input, undefined);
  assert.equal("approvals" in disabled.capabilities().features, false);
  assert.equal("subagentCalls" in disabled.capabilities().features, false);
  assert.equal("eventWaits" in disabled.capabilities().features, false);
  assert.equal("inputInjection" in disabled.capabilities().features, false);
  assert.equal(disabled.capabilities().features.artifacts, true);
});
