import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { appendFile, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "./client.mjs";

export async function mountPolicyRevision(root, revisionId, config) {
  const bytes = JSON.stringify(config);
  const hex = createHash("sha256").update(bytes).digest("hex");
  const directory = join(root, "revisions", `sha256-${hex}`);
  await mkdir(directory, { recursive: true });
  await writeFile(join(directory, "config.json"), bytes);
  return { revisionId, digest: `sha256:${hex}` };
}

export const TOOL = "bash";
export const PLAIN = {};
export const STATIC_DENY = { toolConfig: { deny: [TOOL] } };
export const HUMAN_APPROVAL = { approvalConfig: { tools: [TOOL] } };

// Keep the side effect count observable even if the runtime deduplicates its tool records.
export function appendCall(file, value) {
  return { id: `call_${randomUUID()}`, name: TOOL, arguments: { command: `printf '${value}' >> ${file}` } };
}

async function findWorkspaceFile(directory, name) {
  let entries;
  try { entries = await readdir(directory, { withFileTypes: true }); }
  catch (error) {
    if (error.code === "ENOENT") return undefined;
    throw error;
  }
  for (const entry of entries) {
    if (entry.isFile() && entry.name === name) return join(directory, entry.name);
    if (entry.isDirectory()) {
      const found = await findWorkspaceFile(join(directory, entry.name), name);
      if (found) return found;
    }
  }
  return undefined;
}

export async function effect(runtime, file, aggregateId) {
  if (runtime.adapter === "pi-durable") {
    const found = await findWorkspaceFile(runtime.workspaceRoot, file);
    return found === undefined ? null : readFile(found, "utf8");
  }
  try {
    const path = runtime.adapter === "openai-agents" ? [aggregateId, file] : [file];
    return await readFile(join(runtime.workspaceRoot, ...path), "utf8");
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    return null;
  }
}

const FEATURES = { toolCallPolicy: true, toolPolicy: true, approvals: true, configRevision: "verify", suspend: true };

// A small HTTP fixture for exercising the driver on main, where adapters can omit the capability.
// Each listener reloads the run and receipts from disk. It never executes model-supplied shell code.
export async function startPolicyReference() {
  const root = await mkdtemp(join(tmpdir(), "vela-tck-tool-call-policy-"));
  const stateFile = join(root, "state.json");
  const token = randomUUID();
  let server;
  let script;
  const calls = [];
  const runtime = {
    workspaceRoot: root,
    mock: { calls, setScript(turns) { script = [...turns]; calls.length = 0; } },
    async restart() { await close(); await listen(); },
    async stop() { await close(); await rm(root, { recursive: true, force: true }); },
  };

  const close = () => {
    if (!server?.listening) return;
    return new Promise((resolve) => {
      server.close(resolve);
      server.closeAllConnections();
    });
  };

  await writeFile(stateFile, JSON.stringify({ runs: [], sleeping: false }));

  async function listen() {
    const state = JSON.parse(await readFile(stateFile, "utf8"));
    const save = () => writeFile(stateFile, JSON.stringify(state));

    function park(run, kind) {
      const { id: callId, name, arguments: args } = run.call;
      run.pending = { id: `${kind}_${callId}`, callId, name, kind, arguments: args };
    }

    async function advance(run, denied = false) {
      if (run.call) {
        const { id: tool_call_id, arguments: { command } } = run.call;
        let content = JSON.stringify({ error: { code: "tool_denied", message: "Tool denied by policy." } });
        if (!denied) {
          const match = /^printf '([a-z])' >> (policy-[a-f0-9-]+\.txt)$/.exec(command);
          if (!match) throw new Error("unexpected reference tool arguments");
          await appendFile(join(root, match[2]), match[1]);
          content = "";
        }
        calls.push({ body: { messages: [{ role: "tool", tool_call_id, content }] } });
      }

      const turn = script.shift();
      if ("text" in turn) {
        run.answer = turn.text;
        return;
      }
      run.call = turn.toolCalls[0];
      if (run.config.toolConfig?.deny.includes(run.call.name)) return advance(run, true);
      if (run.policy?.matchAll || run.policy?.selectors?.includes(run.call.name)) {
        park(run, "approval");
      } else {
        await afterHook(run);
      }
    }

    async function afterHook(run) {
      if (run.config.approvalConfig?.tools.includes(run.call.name)) park(run, "tool_approval");
      else await advance(run);
    }

    async function dispatch(req, payload) {
      const { method, url } = req;
      if (req.headers.authorization !== `Bearer ${token}`) return [401, { error: "unauthorized" }];
      if (method === "GET" && url === "/capabilities") return [200, { harness: "reference", features: FEATURES }];
      if (method === "GET" && ["/health", "/readyz"].includes(url)) return [200, { state: "ready" }];
      if (method === "POST" && ["/prepare-sleep", "/wake"].includes(url)) {
        state.sleeping = url === "/prepare-sleep";
        await save();
        return [200, { state: state.sleeping ? "sleeping" : "ready" }];
      }
      if (method === "POST" && url === "/submissions") {
        const { requestId, toolCallPolicy: policy, config } = payload;
        const existing = state.runs.find((run) => run.requestId === requestId);
        if (existing) return [202, { submissionId: existing.id }];
        const selectors = Array.isArray(policy?.selectors) && policy.selectors.length > 0;
        if (!policy || Object.keys(policy).length !== 1 || !(policy.matchAll === true || selectors)) {
          return [400, { error: "invalid toolCallPolicy" }];
        }
        const file = join(root, "revisions", config.digest.replace(":", "-"), "config.json");
        const run = { id: state.runs.length + 1, requestId, policy, config: JSON.parse(await readFile(file, "utf8")), receipts: [] };
        await advance(run);
        state.runs.push(run);
        await save();
        return [202, { submissionId: run.id }];
      }
      const [, id, input] = /^\/submissions\/(\d+)(\/input)?$/.exec(url) ?? [];
      const run = state.runs[Number(id) - 1];
      if (!run) return [404, { error: "unknown submission" }];
      if (method === "GET" && !input) {
        return [200, run.pending
          ? { status: "placed", state: "interrupted", pendingInputs: [run.pending] }
          : { status: "done", answer: run.answer }];
      }
      if (method !== "POST" || !input) return [404, { error: "unknown route" }];
      if (state.sleeping) return [409, { error: "sleeping" }];
      const prior = run.receipts.find(({ request }) => request.idempotencyKey === payload.idempotencyKey);
      if (prior && JSON.stringify(prior.request) === JSON.stringify(payload)) return [202, prior.response];
      if (prior) return [409, { error: "idempotency key conflict" }];
      if (run.receipts.some(({ request }) => request.target === payload.target)) {
        return [409, { error: "input already resolved" }];
      }
      if (run.pending?.id !== payload.target) return [404, { error: "unknown pending" }];
      if (!["approve", "reject", "error"].includes(payload.kind)) {
        return [400, { error: "input kind does not match approval pending" }];
      }
      if (payload.kind === "approve" && Object.keys(payload.payload).length) return [400, { error: "approval overrides forbidden" }];
      const { kind } = run.pending;
      delete run.pending;
      if (payload.kind !== "approve") await advance(run, true);
      else if (kind === "approval") await afterHook(run);
      else await advance(run);
      const response = { submissionId: run.id, inputId: randomUUID(), accepted: true };
      run.receipts.push({ request: payload, response });
      await save();
      return [202, response];
    }

    server = createServer(async (req, res) => {
      try {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const [status, body] = await dispatch(req, chunks.length ? JSON.parse(Buffer.concat(chunks)) : undefined);
        res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
      } catch (error) {
        res.writeHead(500).end(error.message);
      }
    });
    await once(server.listen(0, "127.0.0.1"), "listening");
    runtime.client = createClient({ baseUrl: `http://127.0.0.1:${server.address().port}`, token });
  }

  try {
    await listen();
    return runtime;
  } catch (error) {
    await runtime.stop();
    throw error;
  }
}
