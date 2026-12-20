/**
 * Crash-simulation child for the Phase 2 resume test. Not a `*.test.ts` file, so the runner does not
 * execute it directly; `openai-agents-phase2.test.ts` spawns it with `node --import tsx`.
 *
 * It admits one submission, waits until the adapter has persisted a `RunState` checkpoint that
 * already contains the tool output, then hard-exits (no `close()`, no graceful flush) to imitate a
 * process crash mid-run. The parent then re-opens the same `VELA_WORKSPACE_ROOT` and `VELA_STATE_DIR`
 * and wakes it.
 */

import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";

async function main(): Promise<void> {
  const workspaceRoot = process.env.VELA_WORKSPACE_ROOT;
  if (!workspaceRoot) throw new Error("VELA_WORKSPACE_ROOT is required");
  const stateRoot = process.env.VELA_STATE_DIR;
  if (!stateRoot) throw new Error("VELA_STATE_DIR is required");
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
