import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { appendFileSync, mkdtempSync, rmSync, statSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";

const counters = ["model", "tool", "mutation"];

/**
 * One fixture per crash. Register close() with the test. Pass model(script)
 * as startRuntime's script. Trusted fixture code must await POST to url plus
 * /tool on body entry, /mutation to perform the simulated downstream write,
 * and /committed only after durable result commit. Never expose this endpoint
 * to sandboxed commands. The selected response stays pending until death.
 */
export async function createCrashProbe(cut) {
  if (![...counters, "committed"].includes(cut)) throw new Error("unknown crash cut");
  const prefix = "/" + randomUUID();
  let dir;
  let armed = true;
  let reached;
  const arrival = new Promise((resolve) => { reached = resolve; });
  let release;
  const barrier = new Promise((resolve) => { release = resolve; });

  async function record(point) {
    // Each byte is one event. Complete the append before acknowledging the
    // operation or notifying the killer. No read-modify-write across requests.
    if (point !== "committed") appendFileSync(join(dir, point), "1");
    if (armed && cut === point) {
      reached();
      await barrier;
    }
  }

  const server = createServer(async (req, res) => {
    req.resume();
    const point = ["tool", "mutation", "committed"].find((p) => req.url === prefix + "/" + p);
    if (req.method !== "POST" || !point) return res.writeHead(404).end();
    try {
      await record(point);
      res.writeHead(204).end();
    } catch {
      res.writeHead(500).end();
    }
  });
  try {
    dir = mkdtempSync(join(tmpdir(), "vela-crash-"));
    for (const key of counters) appendFileSync(join(dir, key), "");
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
  } catch (error) {
    server.close();
    if (dir) rmSync(dir, { recursive: true, force: true });
    throw error;
  }

  function disarm() {
    armed = false;
    release();
  }

  return {
    url: `http://127.0.0.1:${server.address().port}${prefix}`,
    model(script) {
      return async (call) => {
        const [, turn] = await Promise.all([record("model"), script(call)]);
        return turn;
      };
    },
    counts() {
      return Object.fromEntries(counters.map((key) => [key, statSync(join(dir, key)).size]));
    },
    // Use the local startRuntime handle. Restart separately so callers can
    // inspect the crash snapshot and prepare recovery scripts first.
    async killAtCut(runtime, timeoutMs = 10000) {
      const child = runtime.child;
      if (runtime.external || !child) throw new Error("requires a local runtime");
      if (!armed) throw new Error("probe already disarmed");
      const controller = new AbortController();
      let timer;
      try {
        if (child.exitCode !== null || child.signalCode !== null) throw new Error("runtime already exited");
        const exit = once(child, "exit", { signal: controller.signal });
        const timeout = new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error(`timeout waiting for ${cut} crash`)), timeoutMs);
        });
        const event = await Promise.race([arrival, exit, timeout]);
        if (event || !child.kill("SIGKILL")) throw new Error(`runtime exited before ${cut} kill`);
        const [, signal] = await Promise.race([exit, timeout]);
        if (signal !== "SIGKILL") throw new Error(`unexpected exit signal ${signal}`);
      } catch (error) {
        await runtime.stop();
        throw error;
      } finally {
        clearTimeout(timer);
        controller.abort();
        disarm();
      }
    },
    async close() {
      disarm();
      await new Promise((resolve) => {
        server.close(resolve);
        server.closeAllConnections();
      });
      rmSync(dir, { recursive: true, force: true });
    },
  };
}
