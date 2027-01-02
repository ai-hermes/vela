import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAISpikeHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { FileSessionStore } from "../src/adapters/openai-agents/store.js";
import { OpenAIAgentsRunBudget } from "../src/openai-agents-run-budget.js";
import type { OpenAIAdapterOptions } from "../src/adapters/openai-agents/index.js";
import type { OpenAIHarnessAdapter, SubmissionStatus } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer, type MockModelServer, type MockResponder } from "./openai-agents-mock.js";

const PRICING = '{"providers":{"openai":{"m":{"cachedInputNanoUsdPerMillion":500000,'
  + '"inputNanoUsdPerMillion":2000000,"outputNanoUsdPerMillion":3500000}}},"schemaVersion":1}';

async function eventually<T>(fn: () => Promise<T | undefined>, timeout = 15000): Promise<T> {
  const end = Date.now() + timeout;
  do {
    const value = await fn();
    if (value !== undefined) return value;
    await delay(20);
  } while (Date.now() < end);
  throw new Error(`Condition did not become true within ${timeout}ms`);
}

async function waitPending(adapter: OpenAIHarnessAdapter, id: number, kind?: string): Promise<SubmissionStatus> {
  return eventually(async () => {
    const status = await adapter.status(id);
    return status.status === "interrupted"
      && (status.pendingInputs?.length ?? 0) > 0
      && (kind === undefined || status.pendingInputs!.some((entry) => entry.kind === kind))
      ? status
      : undefined;
  });
}

async function waitTerminal(adapter: OpenAIHarnessAdapter, id: number): Promise<SubmissionStatus> {
  return eventually(async () => {
    const status = await adapter.status(id);
    return ["done", "error", "unanswered"].includes(status.status) ? status : undefined;
  });
}

async function setup(t: TestContext, responder: MockResponder) {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-budget-adapter-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const configDir = join(root, "config");
  const bytes = Buffer.from(PRICING);
  const digest = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
  const pricingPath = join(configDir, "pricing", "p-1", `sha256-${digest.slice(7)}`, "table.json");
  await mkdir(dirname(pricingPath), { recursive: true });
  await writeFile(pricingPath, bytes);
  const mock: MockModelServer = await createMockModelServer(responder);
  t.after(() => mock.close());
  const options: OpenAIAdapterOptions = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions",
    workspaceRoot: join(root, "workspace"),
    stateRoot: join(root, "state"),
    durablePending: true,
    approvalTools: ["bash"],
    env: {
      VELA_TEST_RUN_BUDGET: "1",
      VELA_RUN_BUDGET_PRICING: "1",
      VELA_CONFIG_DIR: configDir,
      VELA_LLM_PROVIDER: "openai",
      VELA_OPENAI_CONFIG_REVISION: "echo",
    },
  };
  const adapter = createOpenAISpikeHarnessAdapter(options);
  await adapter.open();
  t.after(() => adapter.close());
  return { adapter, mock, root, pricing: { version: "p-1", digest } };
}

test("budget approval does not hijack a later tool approval resume", async (t) => {
  const { adapter, mock, pricing } = await setup(t, (call) => {
    if (call.index === 1) {
      return {
        toolCalls: [{ id: "call_w", name: "write", arguments: { path: "x.txt", content: "x" } }],
        usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
      };
    }
    if (call.index === 2) {
      return {
        toolCalls: [{ id: "call_b", name: "bash", arguments: { command: "echo hi" } }],
        usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
      };
    }
    return { text: "resumed answer" };
  });
  const { submissionId } = await adapter.submit("budget-resume", "run tools", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    maxParallel: 2,
    pricing,
  });
  const budget = await waitPending(adapter, submissionId, "budget");
  const budgetWait = budget.pendingInputs!.find((entry) => entry.kind === "budget")!;
  await adapter.input(submissionId, {
    idempotencyKey: "budget-approve",
    kind: "approve",
    target: budgetWait.id,
    payload: { arguments: { maxTokens: 100000 } },
  });
  const tool = await waitPending(adapter, submissionId, "tool_approval");
  const toolWait = tool.pendingInputs!.find((entry) => entry.kind === "tool_approval")!;
  await adapter.input(submissionId, {
    idempotencyKey: "tool-approve",
    kind: "approve",
    target: toolWait.id,
    payload: {},
  });
  const done = await waitTerminal(adapter, submissionId);
  assert.equal(done.status, "done", JSON.stringify(done));
  assert.equal(done.answer, "resumed answer");
  assert.equal(mock.calls.length, 3);
});

test("provider error settles unknown usage and finalises as error", async (t) => {
  const { adapter, mock, pricing } = await setup(t, () => ({ badRequest: "provider rejected request" }));
  const { submissionId } = await adapter.submit("budget-error", "fail", "default", undefined, {}, {
    maxTokens: 100000,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "fail",
    pricing,
  });
  const terminal = await waitTerminal(adapter, submissionId);
  assert.equal(terminal.status, "error", JSON.stringify(terminal));
  assert.match(terminal.error ?? "", /provider rejected request/);
  assert.ok(typeof terminal.budgetCharge?.chargedTokens === "number"
    && terminal.budgetCharge.chargedTokens > 0, JSON.stringify(terminal));
  assert.equal(mock.calls.length, 1);
  const stored = await adapter.status(submissionId);
  assert.equal(stored.status, "error");
});


async function simulateBudgetWriteBeforeCrash(
  root: string, submissionId: number, decision: Parameters<OpenAIAgentsRunBudget["resolvePending"]>[1],
) {
  const store = new FileSessionStore(join(root, "workspace"), join(root, "state"), "default");
  const record = await store.findBySubmissionId(submissionId);
  assert.ok(record?.budgetSnapshot, "budget snapshot must exist");
  const gate = await OpenAIAgentsRunBudget.restore(record.budgetSnapshot, async (snapshot) => {
    const latest = (await store.findBySubmissionId(submissionId)) ?? record;
    await store.updateSubmission({ ...latest, budgetSnapshot: snapshot, updatedAt: Date.now() });
  });
  const pending = gate.view.pending;
  assert.ok(pending, "budget pending must be open");
  const resolved = await gate.resolvePending(pending.id, decision);
  assert.ok(resolved, "simulated budget write must succeed");
  return pending.id;
}

test("budget decision already written before checkpoint CAS is treated as applied", async (t) => {
  const { adapter, mock, pricing, root } = await setup(t, () => ({ text: "recovered after budget write" }));
  const { submissionId } = await adapter.submit("budget-crash-approve", "run", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    pricing,
  });
  await waitPending(adapter, submissionId, "budget");
  const pendingId = await simulateBudgetWriteBeforeCrash(root, submissionId, {
    kind: "approve",
    arguments: { maxTokens: 100000 },
  });
  const accepted = await adapter.input(submissionId, {
    idempotencyKey: "retry-after-crash",
    kind: "approve",
    target: pendingId,
    payload: { arguments: { maxTokens: 100000 } },
  });
  assert.equal(accepted.inputId, `in_${pendingId}`);
  const done = await waitTerminal(adapter, submissionId);
  assert.equal(done.status, "done", JSON.stringify(done));
  assert.equal(done.answer, "recovered after budget write");
  assert.equal(mock.calls.length, 1);
});

test("budget rejection written before checkpoint CAS resumes with the synthetic message", async (t) => {
  const { adapter, mock, pricing, root } = await setup(t, () => ({ text: "unexpected" }));
  const { submissionId } = await adapter.submit("budget-crash-reject", "run", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    pricing,
  });
  await waitPending(adapter, submissionId, "budget");
  const pendingId = await simulateBudgetWriteBeforeCrash(root, submissionId, { kind: "reject" });
  await adapter.input(submissionId, {
    idempotencyKey: "retry-after-crash-reject",
    kind: "reject",
    target: pendingId,
    payload: {},
  });
  const terminal = await waitTerminal(adapter, submissionId);
  assert.equal(terminal.status, "unanswered", JSON.stringify(terminal));
  assert.equal(terminal.error, "budget_exhausted");
  assert.equal(mock.calls.length, 0);
});

test("approve persisted before checkpoint CAS rejects a reject or error retry with 409", async (t) => {
  const { adapter, mock, pricing, root } = await setup(t, () => ({ text: "unexpected" }));
  const { submissionId } = await adapter.submit("budget-crash-approve-conflict", "run", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    pricing,
  });
  const waiting = await waitPending(adapter, submissionId, "budget");
  const pendingId = await simulateBudgetWriteBeforeCrash(root, submissionId, {
    kind: "approve",
    arguments: { maxTokens: 100000 },
  });
  await assert.rejects(
    adapter.input(submissionId, {
      idempotencyKey: "retry-reject-after-approve", kind: "reject", target: pendingId, payload: {},
    }),
    { status: 409 },
  );
  await assert.rejects(
    adapter.input(submissionId, {
      idempotencyKey: "retry-error-after-approve", kind: "error", target: pendingId,
      payload: { code: "expired", message: "expired" },
    }),
    { status: 409 },
  );
  const still = await adapter.status(submissionId);
  assert.equal(still.status, "interrupted");
  assert.equal(still.pendingInputs?.[0]?.id, waiting.pendingInputs?.[0]?.id);
  assert.equal(mock.calls.length, 0);
});

test("reject persisted before checkpoint CAS rejects an approve retry with 409", async (t) => {
  const { adapter, mock, pricing, root } = await setup(t, () => ({ text: "unexpected" }));
  const { submissionId } = await adapter.submit("budget-crash-reject-conflict", "run", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    pricing,
  });
  await waitPending(adapter, submissionId, "budget");
  const pendingId = await simulateBudgetWriteBeforeCrash(root, submissionId, { kind: "reject" });
  await assert.rejects(
    adapter.input(submissionId, {
      idempotencyKey: "retry-approve-after-reject",
      kind: "approve",
      target: pendingId,
      payload: { arguments: { maxTokens: 100000 } },
    }),
    { status: 409 },
  );
  const still = await adapter.status(submissionId);
  assert.equal(still.status, "interrupted");
  assert.equal(mock.calls.length, 0);
});

test("approve persisted before checkpoint CAS rejects an approve retry with different arguments", async (t) => {
  const { adapter, mock, pricing, root } = await setup(t, () => ({ text: "unexpected" }));
  const { submissionId } = await adapter.submit("budget-crash-approve-args", "run", "default", undefined, {}, {
    maxTokens: 1,
    ceiling: { maxTokens: 100000 },
    minOutputTokens: 1,
    onExhausted: "pending",
    pricing,
  });
  await waitPending(adapter, submissionId, "budget");
  const pendingId = await simulateBudgetWriteBeforeCrash(root, submissionId, {
    kind: "approve",
    arguments: { maxTokens: 50000 },
  });
  await assert.rejects(
    adapter.input(submissionId, {
      idempotencyKey: "retry-approve-different-args",
      kind: "approve",
      target: pendingId,
      payload: { arguments: { maxTokens: 60000 } },
    }),
    { status: 409 },
  );
  assert.equal((await adapter.status(submissionId)).status, "interrupted");
  assert.equal(mock.calls.length, 0);
});
