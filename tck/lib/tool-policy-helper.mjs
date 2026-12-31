import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import { join } from "node:path";
import { createClient } from "./client.mjs";
import { createMockModelServer } from "./mock-model.mjs";

export const tools = ["record", "keep"].map((name) => ({
  name,
  provider: `mcp_policy_${name}`,
  canonical: `mcp:policy/${name}`,
  inputSchema: { type: "object", properties: { value: { type: "string" } }, required: ["value"] },
}));

export function revisionDir(root, digest) {
  return join(root, "revisions", digest.replace(":", "-"));
}

export async function mountRevision(root, bytes) {
  // Callers supply canonical UTF-8 JSON, as the materializer would.
  const digest = `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
  const dir = revisionDir(root, digest);
  await mkdir(dir, { recursive: true });
  await writeFile(join(dir, "config.json"), bytes);
  await writeFile(join(dir, "manifest.json"), JSON.stringify({ schemaVersion: 1, configDigest: digest, skills: [] }));
  return { revisionId: `rev_${randomUUID()}`, digest };
}

async function listen(server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return `127.0.0.1:${server.address().port}`;
}

function close(server) {
  return new Promise((resolve) => {
    server.close(resolve);
    server.closeAllConnections();
  });
}

async function readJSON(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString());
}

function json(res, status, body) {
  res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
}

export async function startPolicyMcp(t, directory) {
  const key = join(directory, "key.pem");
  const cert = join(directory, "cert.pem");
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", key, "-out", cert], { stdio: "ignore" });
  const calls = [];
  const server = createHttpsServer({ key: await readFile(key), cert: await readFile(cert) }, async (req, res) => {
    try {
      const { id, method, params } = await readJSON(req);
      const reply = (result) => json(res, 200, { jsonrpc: "2.0", id, result });
      if (method === "initialize") return reply({ protocolVersion: params.protocolVersion,
        capabilities: { tools: {} }, serverInfo: { name: "policy", version: "1" } });
      if (method === "notifications/initialized") return res.writeHead(202).end();
      if (method === "tools/list") return reply({ tools: tools.map(({ name, inputSchema }) => ({ name, inputSchema })) });
      if (method === "tools/call") {
        calls.push(params.arguments.value);
        return reply({ content: [{ type: "text", text: params.arguments.value }] });
      }
      json(res, 400, { error: "unsupported MCP method" });
    } catch (error) {
      json(res, 500, { error: error.message });
    }
  });
  const address = await listen(server);
  t.after(() => close(server));
  return { calls, env: { NODE_EXTRA_CA_CERTS: cert, SSL_CERT_FILE: cert,
    VELA_MCP_SERVERS: JSON.stringify([{ name: "policy", url: `https://${address}/mcp` }]) } };
}

// Small wire producer for exercising the same client assertions before adapters advertise S2.
export async function startPolicyFixture(t, root, approvals) {
  const mock = await createMockModelServer();
  t.after(() => mock.close());
  const harness = "tool-policy-fixture";
  const token = randomUUID();
  const checkpoint = join(root, "checkpoint.json");
  const calls = [];
  let server, checkpointWrite;
  const runtime = { harness, mock, async restart() {
    if (server) await close(server);
    await checkpointWrite;
    const saved = await readFile(checkpoint, "utf8").catch((error) => {
      if (error.code !== "ENOENT") throw error;
      return "[]";
    });
    const runs = new Map(JSON.parse(saved));
    const model = async (run) => {
      const response = await fetch(`${mock.url}/chat/completions`, {
        method: "POST", body: JSON.stringify({ messages: run.messages, tools: run.definitions }),
      });
      return (await response.json()).choices[0].message;
    };
    const settle = (run, call, code) => {
      const args = JSON.parse(call.function.arguments);
      const content = code ? JSON.stringify({ error: { code, message: "Tool call refused." } }) : args.value;
      if (!code) calls.push(args.value);
      run.messages.push({ role: "tool", tool_call_id: call.id, content });
      run.records.push({ callId: call.id, name: call.function.name, kind: "model", parentCallId: null,
        status: code ? "error" : "done", isError: Boolean(code), error: code ?? null,
        arguments: code ? {} : args, output: [{ type: "text", text: content }],
        diagnostics: code ? [{ code, severity: "error", message: "Tool call refused." }] : [],
        startedAt: 0, endedAt: 0, durationMs: 0, truncated: false });
    };
    const finish = (run, { content }) => Object.assign(run.record, { answer: content, status: "done", state: undefined });
    const execute = async (run, gate) => {
      const answer = await model(run);
      if (!answer.tool_calls?.length) return finish(run, answer);
      run.messages.push(answer);
      for (const call of answer.tool_calls) {
        const code = gate(call.function.name);
        if (code === "pending") {
          run.parked = call;
          run.record.state = "interrupted";
          run.record.pendingInputs = [{ id: `pending_${call.id}`, kind: "tool_approval", callId: call.id,
            name: call.function.name, arguments: JSON.parse(call.function.arguments), createdAt: 0, expiresAt: null }];
          checkpointWrite = writeFile(checkpoint, JSON.stringify([...runs]));
          await checkpointWrite;
          return;
        }
        settle(run, call, code);
      }
      await finish(run, await model(run));
    };

    server = createServer(async (req, res) => {
      try {
        if (req.headers.authorization !== `Bearer ${token}`) return json(res, 401, { error: "unauthorized" });
        const [path] = req.url.split("?");
        if (path === "/capabilities") return json(res, 200, { harness, protocolVersion: "2", features: {
          toolPolicy: true, configRevision: "verify", approvals: approvals ? "live+decisions" : false,
          toolCallArguments: "live+history", toolCallDetails: "live+history", toolCallOutput: "live+history",
          toolCallFullOutput: "live+history", toolCallHistory: true, toolCallPagination: true,
          nestedToolCalls: false, thinking: false, images: false, usage: false, cancel: false,
          suspend: true, durableResume: true,
        } });
        if (path === "/prepare-sleep") return json(res, 200, { state: "sleeping" });
        if (path === "/wake") return json(res, 200, { state: "ready" });
        if (path === "/submissions") {
          const { requestId, config, prompt } = await readJSON(req);
          if (runs.has(requestId)) return json(res, 202, runs.get(requestId).receipt);
          let bundle = {};
          if (config) {
            const bytes = await readFile(join(revisionDir(root, config.digest), "config.json")).catch(() => null);
            if (!bytes || `sha256:${createHash("sha256").update(bytes).digest("hex")}` !== config.digest) {
              return json(res, 409, { error: "config mismatch" });
            }
            bundle = JSON.parse(bytes);
          }
          const { allow, deny = [] } = bundle.toolConfig ?? {};
          const matches = (list, tool) => list.some((entry) => [tool.canonical, tool.provider, "mcp:policy/*"].includes(entry));
          const visible = tools.filter((tool) => (allow === undefined || (Array.isArray(allow) && matches(allow, tool)))
            && !matches(deny, tool));
          const approvalNames = new Set([tools[0].provider, ...(bundle.approvalConfig?.tools ?? [])]);
          const gate = (name) => {
            const tool = tools.find((entry) => entry.provider === name);
            if (!tool) return "unknown_tool";
            if (!visible.includes(tool)) return "tool_denied";
            if (approvalNames.has(tool.provider) || approvalNames.has(tool.canonical)) {
              return approvals ? "pending" : "approval_required";
            }
          };
          const submissionId = runs.size + 1;
          const run = { receipt: { submissionId }, record: { submissionId, config, status: "placed", pendingInputs: [] },
            records: [], messages: [{ role: "user", content: prompt }], definitions: visible.map((tool) => ({
              type: "function", function: { name: tool.provider, parameters: tool.inputSchema },
            })) };
          runs.set(requestId, run);
          json(res, 202, run.receipt);
          await execute(run, gate).catch((error) => Object.assign(run.record, { status: "unanswered", error: error.message }));
          return;
        }
        const [, , id, action] = path.split("/");
        const run = [...runs.values()].find(({ receipt }) => receipt.submissionId === Number(id));
        if (!run) return json(res, 404, { error: "unknown submission" });
        if (action === "tools") return json(res, 200, { tools: run.records, nextCursor: null });
        if (action === "stream") {
          res.writeHead(200, { "content-type": "text/event-stream" }).end(`event: progress\ndata: ${JSON.stringify({
            state: run.record.state, pendingInputs: run.record.pendingInputs, tools: run.records,
          })}\n\n`);
          return;
        }
        if (action === "input") {
          const { idempotencyKey, target } = await readJSON(req);
          if (run.input?.inputId === idempotencyKey) return json(res, 202, run.input);
          if (run.record.pendingInputs[0]?.id !== target) return json(res, 409, { error: "input already resolved" });
          run.input = { ...run.receipt, accepted: true, inputId: idempotencyKey };
          run.record.pendingInputs = [];
          settle(run, run.parked);
          json(res, 202, run.input);
          await finish(run, await model(run));
          return;
        }
        json(res, 200, run.record);
      } catch (error) {
        if (!res.headersSent) json(res, 500, { error: error.message });
      }
    });
    runtime.client = createClient({ baseUrl: `http://${await listen(server)}`, token });
  } };
  await runtime.restart();
  t.after(() => close(server));
  return { runtime, calls };
}
