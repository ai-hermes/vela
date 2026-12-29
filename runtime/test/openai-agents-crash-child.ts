/**
 * Crash-simulation child for the OpenAI adapter restart/fault-injection tests. Not a `*.test.ts`
 * file, so the runner does not execute it directly; tests spawn it with `node --import tsx`.
 *
 * Default mode (Phase 2): admits one submission, waits until the adapter has persisted a checkpoint
 * containing the tool output, then hard-exits to imitate a crash mid-run.
 *
 * `VELA_CRASH_MODE` selects pending-input fault scenarios:
 * - `waiting`: park on a pending input, then exit hard (new process must see the same pending).
 * - `crash-before-resume`: approve a pending decision with `beforeResume` gated forever; the test
 *   kills the process while the checkpoint stays `ready_to_resume`.
 * - `crash-during-resume`: approve a pending decision, let the background resume reach the next
 *   model call, and stay alive until the test kills the process.
 */

import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";

function approvalTools(): string[] {
  return (process.env.VELA_APPROVAL_TOOLS ?? "")
    .split(",")
    .map((name) => name.trim())
    .filter((name) => name !== "");
}

async function waitForPending(adapter: ReturnType<typeof createOpenAIHarnessAdapter>, submissionId: number): Promise<void> {
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    const status = await adapter.status(submissionId);
    if (status.status === "interrupted" && (status.pendingInputs?.length ?? 0) > 0) return;
    await delay(10);
  }
  throw new Error("pending input did not appear");
}

async function main(): Promise<void> {
  const workspaceRoot = process.env.VELA_WORKSPACE_ROOT;
  if (!workspaceRoot) throw new Error("VELA_WORKSPACE_ROOT is required");
  const stateRoot = process.env.VELA_STATE_DIR;
  if (!stateRoot) throw new Error("VELA_STATE_DIR is required");
  const mode = process.env.VELA_CRASH_MODE;

  if (mode === "waiting" || mode === "crash-before-resume" || mode === "crash-during-resume") {
    const adapter = createOpenAIHarnessAdapter({
      baseURL: process.env.VELA_LLM_BASE_URL,
      apiKey: process.env.VELA_LLM_API_KEY ?? "k",
      model: process.env.VELA_LLM_MODEL ?? "m",
      api: "chat_completions",
      workspaceRoot,
      stateRoot,
      approvalTools: approvalTools(),
      durablePending: true,
      ...(mode === "crash-before-resume"
        ? { beforeResume: () => new Promise<void>(() => undefined) }
        : {}),
    });
    await adapter.open();
    const { submissionId } = await adapter.submit(
      `req-${mode}`, `prompt-${mode}`, process.env.VELA_CRASH_AGGREGATE ?? "default",
    );
    await waitForPending(adapter, submissionId);
    if (mode === "waiting") {
      process.exit(9);
    }
    const status = await adapter.status(submissionId);
    const target = status.pendingInputs![0]!.id;
    await adapter.input(submissionId, {
      idempotencyKey: `approve-${mode}`,
      kind: "approve",
      target,
      payload: {},
    });
    if (mode === "crash-before-resume") {
      setInterval(() => undefined, 1000);
      return;
    }
    setInterval(() => undefined, 1000);
    return;
  }

  const adapter = createOpenAIHarnessAdapter();
  await adapter.open();
  const { submissionId } = await adapter.submit("req-crash", "crash me", "default");
  const checkpoint = join(stateRoot, "openai-agents", "default", "runs", `${submissionId}.state.json`);
  const deadline = Date.now() + 20000;
  while (Date.now() < deadline) {
    try {
      const text = await readFile(checkpoint, "utf8");
      if (text.includes("call_crash")) {
        // Let the SDK issue (and block on) the next model turn before we hard-exit, so the checkpoint
        // on disk is a resumable in-flight state rather than a terminal one.
        await delay(200);
        process.exit(7);
      }
    } catch {
      /* not written yet */
    }
    await delay(10);
  }
  process.exit(3);
}

void main().catch((error) => {
  console.error(error);
  process.exit(1);
});
