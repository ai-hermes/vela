/**
 * Per-submission model selection (§7.6) for the OpenAI Agents adapter.
 *
 * These tests drive the framework-compatible shim (`createOpenAIHarnessAdapter`) exactly like the
 * shared runtime envelope does: `open` -> `submit` (with an optional `model`) -> `status` -> mock
 * model calls, plus the durable-pending restart path (adapter close/reopen on the same state dir).
 *
 * Coverage: capability declaration, shape/availability admission errors after requestId
 * deduplication, GET echo + answer provider/model equality, per-submission switching within one
 * conversation (including the omitted-model return to the deployment default), and restart
 * recovery that keeps using the persisted model.
 */

import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/index.js";
import type { FrameworkSubmission } from "../src/adapters/openai-agents/index.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const DEFAULT_REF = { provider: "openai-compatible", id: "mock-model" };
const MODEL_A = { provider: "openai-compatible", id: "mock-model-a" };
const MODEL_B = { provider: "openai-compatible", id: "mock-model-b" };

function baseEnv(baseURL: string, workspaceRoot: string, stateRoot: string): NodeJS.ProcessEnv {
  return {
    VELA_LLM_BASE_URL: baseURL,
    VELA_LLM_API_KEY: "test-key",
    VELA_LLM_MODEL: "mock-model",
    VELA_LLM_API: "chat_completions",
    VELA_LLM_PROVIDER: "openai-compatible",
    VELA_LLM_AVAILABLE_MODELS: `${MODEL_A.id},${MODEL_B.id}`,
    VELA_WORKSPACE_ROOT: workspaceRoot,
    VELA_STATE_DIR: stateRoot,
  };
}

interface AnswerEntry {
  model: Array<{ provider: string; model: string; content: Array<{ type: string; text: string }> }>;
}

interface WireSubmission extends FrameworkSubmission {
  model?: { provider: string; id: string };
  pendingInputs?: Array<{ id: string; kind: string }>;
  state?: "running" | "waiting" | "interrupted";
  answerEntry?: AnswerEntry;
  usage?: Array<{ model?: string }>;
}

function answerEntryOf(status: FrameworkSubmission): AnswerEntry {
  return (status as WireSubmission).answerEntry!;
}

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(25);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

function terminal(status: FrameworkSubmission): boolean {
  return status.status === "done" || status.status === "unanswered";
}

async function waitTerminal(adapter: ReturnType<typeof createOpenAIHarnessAdapter>, id: number): Promise<FrameworkSubmission> {
  return eventually(async () => {
    const status = await adapter.status(id);
    return status !== undefined && terminal(status) ? status : undefined;
  });
}

test("openai-agents declares modelSelection, validates after dedup and echoes the effective model", async () => {
  const mock = await createMockModelServer(() => ({ text: "ok" }));
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "msel-echo",
    env: baseEnv(mock.url, workspaceRoot, stateRoot),
    workspaceRoot,
  });
  try {
    assert.equal(adapter.capabilities().features.modelSelection, true);
    await adapter.open();

    // Invalid shapes fail on new admission with the fixed error string.
    for (const bad of [
      null, 7, [], "x",
      { provider: "openai-compatible" },
      { id: "mock-model" },
      { provider: "", id: "mock-model" },
      { provider: "openai-compatible", id: "" },
      { provider: "openai-compatible", id: "mock-model", extra: true },
    ]) {
      await assert.rejects(
        () => adapter.submit({ requestId: `bad-${JSON.stringify(bad).slice(0, 12)}`, aggregateId: "echo", prompt: "x", model: bad }),
        (error: Error & { status?: number }) =>
          error.name === "HttpError" && error.status === 400 && error.message === "invalid model",
      );
    }

    // A provider/id outside the configured set is loudly unavailable.
    await assert.rejects(
      () => adapter.submit({
        requestId: "missing",
        aggregateId: "echo",
        prompt: "x",
        model: { provider: "tck-unconfigured", id: "missing-model" },
      }),
      (error: Error & { status?: number }) =>
        error.name === "HttpError" && error.status === 400 && error.message === "model not available",
    );

    // Explicit model A is admitted, persisted and echoed; the answer matches it.
    const explicit = await adapter.submit({
      requestId: "explicit", aggregateId: "echo", prompt: "aa", model: MODEL_A,
    });
    const done = await waitTerminal(adapter, explicit.submissionId);
    assert.equal(done.status, "done", JSON.stringify(done));
    assert.deepEqual(done.model, MODEL_A);
    const entry = answerEntryOf(done);
    assert.equal(entry.model[0]!.provider, MODEL_A.provider);
    assert.equal(entry.model[0]!.model, MODEL_A.id);
    assert.deepEqual(mock.calls.at(-1)!.body.model, MODEL_A.id);

    // Dedup by requestId first: a replay ignores `model` entirely (even an invalid one).
    const replay = await adapter.submit({
      requestId: "explicit", aggregateId: "echo", prompt: "ignored", model: MODEL_B,
    });
    assert.equal(replay.submissionId, explicit.submissionId);
    const replayInvalid = await adapter.submit({
      requestId: "explicit", aggregateId: "echo", prompt: "ignored", model: { provider: "", id: "" },
    });
    assert.equal(replayInvalid.submissionId, explicit.submissionId);
    const afterReplay = await adapter.status(explicit.submissionId);
    assert.deepEqual(afterReplay!.model, MODEL_A);
    assert.equal(mock.calls.filter((call) => call.body.model === MODEL_B.id).length, 0);

    // Omitted model uses the deployment default and echoes it.
    const plain = await adapter.submit({ requestId: "plain", aggregateId: "echo", prompt: "bb" });
    const plainDone = await waitTerminal(adapter, plain.submissionId);
    assert.deepEqual(plainDone.model, DEFAULT_REF);
    assert.equal((plainDone as WireSubmission).usage?.[0]?.model, DEFAULT_REF.id);
    assert.deepEqual(mock.calls.at(-1)!.body.model, DEFAULT_REF.id);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("per-submission switching works within one conversation", async () => {
  const requested: string[] = [];
  const mock = await createMockModelServer((call) => {
    requested.push(String(call.body.model));
    return { text: `answer-${call.index}` };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-state-"));
  const adapter = createOpenAIHarnessAdapter({
    harnessId: "msel-switch",
    env: baseEnv(mock.url, workspaceRoot, stateRoot),
    workspaceRoot,
  });
  try {
    await adapter.open();
    const aggregateId = "switch-conversation";
    const sequence: Array<{ selected?: { provider: string; id: string }; expected: { provider: string; id: string } }> = [
      { selected: MODEL_A, expected: MODEL_A },
      { selected: MODEL_B, expected: MODEL_B },
      { selected: undefined, expected: DEFAULT_REF },
      { selected: MODEL_A, expected: MODEL_A },
    ];
    for (const [index, step] of sequence.entries()) {
      const submitted = await adapter.submit({
        requestId: `switch-${index}`,
        aggregateId,
        prompt: `turn ${index}`,
        ...(step.selected === undefined ? {} : { model: step.selected }),
      });
      const done = await waitTerminal(adapter, submitted.submissionId);
      assert.equal(done.status, "done", JSON.stringify(done));
      assert.deepEqual(done.model, step.expected);
      assert.equal(answerEntryOf(done).model[0]!.model, step.expected.id);
    }
    assert.deepEqual(requested, [MODEL_A.id, MODEL_B.id, DEFAULT_REF.id, MODEL_A.id]);
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});

test("restart recovery keeps using the persisted model", async () => {
  const requested: string[] = [];
  const mock = await createMockModelServer((call) => {
    requested.push(String(call.body.model));
    return call.index === 1
      ? { toolCalls: [{ id: "call_park", name: "bash", arguments: { command: "echo parked" } }] }
      : { text: "restart-seen" };
  });
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-"));
  const stateRoot = await mkdtemp(join(tmpdir(), "vela-oa-msel-state-"));
  const harnessId = "msel-restart";
  const env = {
    ...baseEnv(mock.url, workspaceRoot, stateRoot),
    VELA_DURABLE_PENDING: "1",
    VELA_APPROVAL_TOOLS: "bash",
  };
  let adapter = createOpenAIHarnessAdapter({ harnessId, env, workspaceRoot });
  try {
    await adapter.open();
    const submitted = await adapter.submit({
      requestId: "restart-1",
      aggregateId: "restart",
      prompt: "park with selected model",
      model: MODEL_B,
    });
    const id = submitted.submissionId;

    // Park on a pending tool approval and observe the persisted model before restart.
    const pending = await eventually(async () => {
      const status = await adapter.status(id);
      const wire = status as WireSubmission | undefined;
      return wire !== undefined && wire.status === "placed" && wire.state === "interrupted"
        && (wire.pendingInputs?.length ?? 0) > 0
        ? wire
        : undefined;
    });
    assert.deepEqual(pending!.model, MODEL_B);
    const toolPending = pending!.pendingInputs![0]!;
    assert.equal(toolPending.kind, "tool_approval");

    // Simulate a process restart: same state dir, fresh adapter instance.
    await adapter.close();
    adapter = createOpenAIHarnessAdapter({ harnessId, env, workspaceRoot });
    await adapter.open();
    const reopened = await eventually(async () => {
      const status = await adapter.status(id);
      const wire = status as WireSubmission | undefined;
      return wire !== undefined && wire.status === "placed" && wire.state === "interrupted"
        && (wire.pendingInputs?.length ?? 0) > 0
        ? wire
        : undefined;
    });
    assert.deepEqual(reopened!.model, MODEL_B, "restart must keep the persisted model");

    await adapter.input!(id, {
      idempotencyKey: "restart-approve",
      kind: "approve",
      target: toolPending.id,
      payload: {},
    });
    const done = await waitTerminal(adapter, id);
    assert.equal(done.status, "done", JSON.stringify(done));
    assert.deepEqual(done.model, MODEL_B);
    assert.equal(answerEntryOf(done).model[0]!.model, MODEL_B.id);
    await mock.waitForCalls(2);
    assert.deepEqual(requested, [MODEL_B.id, MODEL_B.id], "both calls use the persisted model");
  } finally {
    await adapter.close();
    await mock.close();
    await rm(workspaceRoot, { recursive: true, force: true });
    await rm(stateRoot, { recursive: true, force: true });
  }
});
