// In-memory reference for checking the TCK driver over HTTP before any adapter advertises §12.
import { createHash, randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { createClient } from "./client.mjs";

const stores = new Map();
const token = "tck-audit-reference";
const decimal = (value) => typeof value === "string" && /^\d+$/.test(value) && BigInt(value) <= 9223372036854775807n;

export async function startAuditReference({ env = {} } = {}) {
  const workspaceRoot = await mkdtemp(join(tmpdir(), "vela-audit-reference-"));
  const store = env.VELA_STATE_DIR;
  const runs = stores.get(store) ?? new Map();
  if (store) stores.set(store, runs);
  const capacity = Number(env.VELA_TEST_AUDIT_JOURNAL_CAP ?? 200);
  let fault = env.VELA_TEST_AUDIT_FAULT;
  let script = [], calls = 0, server;
  const mock = {
    setScript(turns) { script = [...turns]; calls = 0; },
    async waitForCalls(n) {
      for (let retries = 200; calls < n && retries > 0; retries--) await delay(5);
      if (calls < n) throw new Error(`only received ${calls} mock calls, expected ${n}`);
    },
  };
  const runtime = { mock, workspaceRoot, child: new EventEmitter(), markGap(id) { runs.get(id).gap = true; } };

  function settle(run, call) {
    if (fault === "crash_before_failure_flush") {
      runtime.child.emit("exit", 1, null);
      return false;
    }
    if (fault === "fail_next_write") { run.failures++; fault = undefined; }
    const endedAt = Date.now();
    const isError = call.arguments.command === "exit 7";
    const event = { callId: call.id, name: call.name, endedAt, status: isError ? "error" : "done" };
    run.tools.push({ ...event, isError, error: isError ? "exit 7" : null, arguments: call.arguments,
      kind: "model", parentCallId: null, output: [], diagnostics: [], startedAt: endedAt, durationMs: 0, truncated: false });
    run.tail++;
    if (run.events.size < capacity) {
      const callId = `call_${createHash("sha256").update(call.id).digest("hex")}`;
      run.events.set(run.tail, { ...event, callId, seq: String(run.tail), result: isError ? "failure" : "success" });
    }
    return true;
  }

  async function advance(run) {
    run.state = "running";
    while (script.length > 0) {
      let next = script.shift();
      calls++;
      if (typeof next === "function") next = await next();
      const call = next.toolCalls?.[0];
      if (!call) break;
      if (env.VELA_APPROVAL_TOOLS === call.name) {
        run.state = "interrupted";
        run.held = call;
        return;
      }
      if (!settle(run, call)) return;
    }
    run.status = "done";
  }

  async function handle(req, res) {
    const send = (code, data) => res.writeHead(code, { "content-type": "application/json" }).end(JSON.stringify(data));
    const error = (code, message, extra) => send(code, { error: message, ...extra });
    if (req.headers.authorization !== `Bearer ${token}`) return error(401, "unauthorized");
    const { pathname, searchParams } = new URL(req.url, "http://localhost");
    if (pathname === "/capabilities") return send(200, { features: { toolAuditJournal: true } });
    if (pathname === "/wake") return send(200, { state: "ready" });
    if (pathname === "/prepare-sleep") {
      if ([...runs.values()].some((run) => run.status === "placed" && run.state === "running")) return error(409, "running");
      return send(200, { state: "sleeping" });
    }
    if (pathname === "/submissions") {
      const id = runs.size + 1;
      const run = { journalId: randomUUID(), tail: 0, acked: 0, failures: 0, events: new Map(), tools: [], status: "placed" };
      runs.set(id, run);
      send(202, { submissionId: id });
      await advance(run);
      return;
    }
    const [, , id, route, action] = pathname.split("/");
    const run = runs.get(Number(id));
    if (!run) return error(404, "submission not found");
    if (!route) return send(200, { status: run.status, state: run.state,
      pendingInputs: run.held ? [{ id: "pi_approval", kind: "tool_approval", callId: run.held.id }] : [] });
    if (route === "tools") return send(200, { tools: run.tools, nextCursor: null });
    if (route === "input") {
      send(202, {});
      const call = run.held;
      run.held = undefined;
      if (settle(run, call)) await advance(run);
      return;
    }
    const { journalId, tail } = run;
    const highWatermark = String(tail);
    const exceeds = () => error(409, "tool audit sequence exceeds high watermark", { journalId, highWatermark });
    if (action === "ack") {
      const chunks = await Array.fromAsync(req);
      const input = JSON.parse(Buffer.concat(chunks));
      if (Object.keys(input).length !== 2 || typeof input.journalId !== "string" || !decimal(input.through)) return error(400, "bad ACK");
      if (input.journalId !== journalId) return error(409, "tool audit journal mismatch", { journalId });
      if (BigInt(input.through) > BigInt(tail)) return exceeds();
      run.acked = Math.max(run.acked, Number(input.through));
      for (const seq of run.events.keys()) if (seq <= run.acked) run.events.delete(seq);
      return send(200, { ackedThrough: String(run.acked) });
    }
    const after = searchParams.get("after") ?? "0";
    const limit = Number(searchParams.get("limit") ?? 50);
    if (!decimal(after) || !Number.isInteger(limit) || limit < 1 || limit > 200) return error(400, "bad cursor or limit");
    if (BigInt(after) > BigInt(tail)) return exceeds();
    if (Number(after) < run.acked) return error(409, "tool audit cursor was compacted");
    const writeFailures = String(run.failures);
    if (run.gap && Number(after) === tail) return error(409, "tool audit journal gap", { journalId, writeFailures });
    const events = [];
    let seq = Number(after) + 1;
    while (seq <= tail && events.length < limit && run.events.has(seq)) events.push(run.events.get(seq++));
    const droppedSinceSeq = seq <= tail && !run.events.has(seq) ? String(seq) : null;
    while (seq <= tail && !run.events.has(seq)) seq++;
    send(200, { journalId, highWatermark, writeFailures, events, capacity: String(capacity), retained: String(run.events.size),
      droppedSinceSeq, droppedCount: droppedSinceSeq === null ? "0" : String(seq - Number(droppedSinceSeq)),
      finalSeq: run.status === "done" && !run.gap ? highWatermark : null });
  }

  async function listen() {
    server = createServer((req, res) => void handle(req, res).catch((error) => res.destroy(error)));
    await once(server.listen(0, "127.0.0.1"), "listening");
    runtime.client = createClient({ baseUrl: `http://127.0.0.1:${server.address().port}`, token });
  }
  const close = () => new Promise((resolve) => { server.close(resolve); server.closeAllConnections(); });
  runtime.restart = async ({ env: overrides } = {}) => {
    await close();
    if (overrides && Object.hasOwn(overrides, "VELA_TEST_AUDIT_FAULT")) fault = overrides.VELA_TEST_AUDIT_FAULT;
    await listen();
  };
  runtime.stop = async () => { await close(); await rm(workspaceRoot, { recursive: true, force: true }); };
  await listen();
  return runtime;
}
