import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { promisify } from "node:util";
import { configuredTargets, startRuntime, TCK_TENANT_ID } from "../lib/runtime-process.mjs";

const targets = process.env.TCK_TARGET_URL?.trim() ? [] : configuredTargets();
const warningEvent = "tool_idempotency_disabled";

for (const adapter of targets) {
  test(`${adapter} warns once at startup when tool identity is missing`, { timeout: 45_000 }, async (t) => {
    const runtime = await startRuntime(adapter, { env: { VELA_AGENT_ID: undefined } });
    t.after(() => runtime.stop());
    const warnings = runtime.stderr().split("\n").filter((line) => line.includes(warningEvent));
    assert.equal(warnings.length, 1);
    const { message } = JSON.parse(warnings[0]);
    assert.match(message, /uses submission identity .* from the control plane when available/);
    assert.match(message, /VELA_TENANT_ID and VELA_AGENT_ID fallback is unavailable for submissions without stored identity/);
  });
}

test("Pi sends a scoped idempotency key to MCP with the default TCK identity", {
  skip: !targets.includes("pi-durable"),
  timeout: 45_000,
}, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "vela-tck-mcp-tls-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const keyPath = join(directory, "key.pem");
  const certPath = join(directory, "cert.pem");
  await promisify(execFile)("openssl", [
    "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
    "-keyout", keyPath, "-out", certPath,
  ]);

  const calls = [];
  const server = createServer({ key: await readFile(keyPath), cert: await readFile(certPath) }, async (req, res) => {
    req.setEncoding("utf8");
    let body = "";
    for await (const chunk of req) body += chunk;
    const { method, id, params } = JSON.parse(body);
    let result;
    switch (method) {
      case "initialize":
        result = { protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "tck", version: "1" } };
        break;
      case "notifications/initialized":
        res.writeHead(202).end();
        return;
      case "tools/list":
        result = { tools: [{ name: "record", inputSchema: { type: "object", properties: {} } }] };
        break;
      case "tools/call":
        calls.push({ header: req.headers["idempotency-key"], meta: params._meta?.["io.github.ai-hermes.vela/idempotencyKey"] });
        result = { content: [{ type: "text", text: "recorded" }] };
        break;
      default:
        res.writeHead(400).end();
        return;
    }
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => server.close(resolve)));

  const requestId = "tck-idempotency";
  const callId = "call_tck_record";
  const aggregateId = "tck-aggregate";
  const runtime = await startRuntime("pi-durable", {
    env: {
      NODE_EXTRA_CA_CERTS: certPath,
      VELA_MCP_SERVERS: JSON.stringify([{ name: "tck", url: `https://127.0.0.1:${server.address().port}/mcp` }]),
    },
    script: [
      { toolCalls: [{ id: callId, name: "mcp_tck_record", arguments: {} }] },
      { text: "done" },
    ],
  });
  try {
    assert.doesNotMatch(runtime.stderr(), new RegExp(warningEvent));
    const response = await runtime.client.submit({ requestId, aggregateId, prompt: "Call the record tool" });
    assert.equal(response.status, 202, response.text);
    const terminal = await runtime.client.waitForTerminal(response.body.submissionId);
    assert.equal(terminal.status, "done");
    const expected = createHash("sha256")
      .update(JSON.stringify([TCK_TENANT_ID, runtime.harnessId, aggregateId, requestId, callId]))
      .digest("hex");
    assert.deepEqual(calls, [{ header: expected, meta: expected }]);
  } finally {
    await runtime.stop();
  }
});
