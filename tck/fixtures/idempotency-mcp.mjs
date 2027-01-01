import { execFile } from "node:child_process";
import { EventEmitter, once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";

export async function startIdempotencyMcp(t, { holdFirstReply = false } = {}) {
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
  const resultsByKey = new Map();
  let effectCount = 0;
  const events = new EventEmitter();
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
      case "tools/call": {
        const meta = params._meta?.["io.github.ai-hermes.vela/idempotencyKey"];
        calls.push({ header: req.headers["idempotency-key"], meta });
        if (typeof meta === "string" && resultsByKey.has(meta)) {
          result = resultsByKey.get(meta);
        } else {
          result = { content: [{ type: "text", text: `recorded effect ${++effectCount}` }] };
          if (typeof meta === "string") resultsByKey.set(meta, result);
        }
        events.emit("delivery");
        // Keep the first delivery in flight after applying its effect and saving its result.
        if (holdFirstReply && calls.length === 1) return;
        break;
      }
      default:
        res.writeHead(400).end();
        return;
    }
    res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => {
    server.close(resolve);
    server.closeAllConnections();
  }));

  return {
    env: {
      NODE_EXTRA_CA_CERTS: certPath,
      VELA_MCP_SERVERS: JSON.stringify([{ name: "tck", url: `https://127.0.0.1:${server.address().port}/mcp` }]),
    },
    calls,
    get effectCount() { return effectCount; },
    async waitForFirstDelivery() {
      if (calls.length === 0) await once(events, "delivery", { signal: AbortSignal.timeout(10000) });
    },
  };
}
