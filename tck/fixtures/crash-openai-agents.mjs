import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { join } from "node:path";

export const aggregateId = "crash-write";
export const callId = "call_crash_write";
export const filename = "effect.txt";
export const contents = "workspace effect\n";
export const toolOutput = `Successfully wrote to ${filename}`;

export function crashEnvironment(probe) {
  return {
    NODE_OPTIONS: `--import=${import.meta.url}`,
    VELA_DURABLE_PENDING: "1",
    VELA_TCK_OPENAI_CRASH_PROBE: probe.url,
  };
}

// Preloaded only in the test's server process. The model never gets the probe URL.
const probeUrl = process.env.VELA_TCK_OPENAI_CRASH_PROBE;
if (probeUrl) {
  const { FileSessionStore } = await import("../../runtime/dist/adapters/openai-agents/store.js");
  const target = join(await fs.realpath(process.env.VELA_WORKSPACE_ROOT), aggregateId, filename);

  async function post(point) {
    const response = await fetch(`${probeUrl}/${point}`, { method: "POST" });
    if (response.status !== 204) throw new Error(`crash probe ${point} returned ${response.status}`);
  }

  const writeFile = fs.writeFile;
  fs.writeFile = async (path, ...args) => {
    if (path !== target) return writeFile(path, ...args);
    // The built-in write tool reaches this point after its started record and path validation.
    await post("tool");
    await writeFile(path, ...args);
    // The probe appends a separate downstream record before acknowledging the mutation.
    await post("mutation");
  };
  syncBuiltinESMExports();

  const settle = FileSessionStore.prototype.settleToolExecution;
  FileSessionStore.prototype.settleToolExecution = async function (id, identity, result) {
    await settle.call(this, id, identity, result);
    if (this.conversationId === aggregateId && identity === callId && result.status === "done") {
      // The real execution ledger has committed; the tool has yet to return to the SDK.
      await post("committed");
    }
  };
}
