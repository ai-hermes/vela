import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { createCrashProbe } from "../lib/crash.mjs";
import { createMockModelServer } from "../lib/mock-model.mjs";

const fixture = fileURLToPath(new URL("../fixtures/crash-child.mjs", import.meta.url));

async function setup(t, cut, idle = false) {
  const probe = await createCrashProbe(cut);
  t.after(() => probe.close());
  const mock = await createMockModelServer(probe.model(() => ({ text: "ok" })));
  t.after(() => mock.close());
  const cwd = mkdtempSync(join(tmpdir(), "vela-fake-"));
  const runtime = {
    cwd,
    restart() {
      const args = idle ? ["-e", "process.stdin.resume()"] : [fixture, mock.url, probe.url];
      this.child = spawn(process.execPath, args, { cwd, stdio: ["pipe", "ignore", "inherit"] });
    },
    async stop() {
      const child = this.child;
      if (child.exitCode === null && child.signalCode === null) {
        const exit = once(child, "exit");
        child.kill("SIGKILL");
        await exit;
      }
      rmSync(cwd, { recursive: true, force: true });
    },
  };
  t.after(() => runtime.stop());
  runtime.restart();
  return { probe, runtime };
}

for (const [cut, tool, mutation] of [
  ["model", 0, 0],
  ["tool", 1, 0],
  ["mutation", 1, 1],
  ["committed", 1, 1],
]) {
  test(`SIGKILL at ${cut} and restart in place`, { timeout: 15000 }, async (t) => {
    const { probe, runtime } = await setup(t, cut);
    await probe.killAtCut(runtime);
    assert.equal(runtime.child.signalCode, "SIGKILL");
    assert.equal(existsSync(join(runtime.cwd, "answered")), cut !== "model");
    assert.equal(existsSync(join(runtime.cwd, "result")), cut === "committed");
    assert.deepEqual(probe.counts(), { model: 1, tool, mutation });
    runtime.restart();
    assert.deepEqual(await once(runtime.child, "exit"), [0, null]);
    assert.deepEqual(probe.counts(), { model: 3, tool: tool + 1, mutation });
  });
}

test("missing cut stops and reaps the runtime", async (t) => {
  const { probe, runtime } = await setup(t, "mutation", true);
  await assert.rejects(probe.killAtCut(runtime, 100), /timeout waiting for mutation/);
  assert.equal(runtime.child.signalCode, "SIGKILL");
  assert.equal(existsSync(runtime.cwd), false);
});
