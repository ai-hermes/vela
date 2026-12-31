import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { basename, dirname } from "node:path";

export const callId = "call_crash_write";
export const filename = "crash-marker.txt";
export const contents = "workspace effect\n";

export function crashEnvironment(probe) {
  return {
    NODE_OPTIONS: `--import=${import.meta.url}`,
    VELA_DURABLE_PENDING: "1",
    VELA_TCK_PI_CRASH_PROBE: probe.url,
  };
}

const probeUrl = process.env.VELA_TCK_PI_CRASH_PROBE;
if (probeUrl) {
  const { PiToolExecutions } = await import("../../runtime/dist/adapters/pi-durable/tool-executions.js");
  const root = await fs.realpath(process.env.VELA_WORKSPACE_ROOT);

  async function post(point) {
    const response = await fetch(`${probeUrl}/${point}`, { method: "POST" });
    if (response.status !== 204) throw new Error(`crash probe ${point} returned ${response.status}`);
  }

  const writeFile = fs.writeFile;
  fs.writeFile = async (path, ...args) => {
    if (typeof path !== "string" || basename(path) !== filename || dirname(dirname(path)) !== root) {
      return writeFile(path, ...args);
    }
    // The built-in write uses this path after the workspace guard and write-ahead intent.
    await post("tool");
    await writeFile(path, ...args);
    await post("mutation");
  };
  syncBuiltinESMExports();

  const saveOutcome = PiToolExecutions.prototype.saveOutcome;
  PiToolExecutions.prototype.saveOutcome = async function (id, outcome) {
    await saveOutcome.call(this, id, outcome);
    if (id.callId === callId && outcome.kind === "returned" && !outcome.result.isError) {
      // PostgreSQL committed the Vela outcome, before the wrapper returns it to Pi.
      await post("committed");
    }
  };
}
