import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  InvalidMcpServersError, McpSnapshotPool, loadVerifiedMcpSnapshot, restoreMcpSnapshot,
  serializeMcpSnapshot, type McpSnapshotRef,
} from "../src/mcp-snapshot.js";

const identity = { tenantId: "tenant-a", agentId: "agent-a", revisionId: "rev_first" };
const digest = (bytes: string | Buffer) => `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
const emptyDigest = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
const endpoint = "https://catalog.example.com:65535/mcp/v1";
const catalog = (url: string) => JSON.stringify({ transport: "http", url });
const declared = (server: string) => `{"mcpServers":{"catalog":${server}}}`;
const mismatch = { status: 409, message: "config mismatch" };

async function fixture(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "vela-mcp-snapshot-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return {
    dir,
    async mount(bytes: string | Buffer, configDigest = digest(bytes)): Promise<McpSnapshotRef> {
      const path = join(dir, "revisions", `sha256-${configDigest.slice(7)}`, "config.json");
      await mkdir(dirname(path), { recursive: true });
      await writeFile(path, bytes);
      return { ...identity, configDigest };
    },
    load: (ref: McpSnapshotRef) => loadVerifiedMcpSnapshot(ref, dir),
  };
}

test("omitted mcpServers inherits env and an explicit empty map clears it", async (t) => {
  const mount = await fixture(t);
  const previous = process.env.VELA_CONFIG_DIR;
  process.env.VELA_CONFIG_DIR = mount.dir;
  t.after(() => {
    if (previous === undefined) delete process.env.VELA_CONFIG_DIR;
    else process.env.VELA_CONFIG_DIR = previous;
  });
  const inherited = await loadVerifiedMcpSnapshot(await mount.mount("{}", emptyDigest));
  const empty = await mount.load(await mount.mount('{"mcpServers":{}}'));
  assert.deepEqual(inherited.selection, { kind: "inherit_env" });
  assert.deepEqual(empty.selection, { kind: "empty" });
  assert.notEqual(inherited.pin.configDigest, empty.pin.configDigest);
});

test("loads strict declarations and pins the original revision through a mount switch", async (t) => {
  const mount = await fixture(t);
  const source = '{"mcpServers":{' +
    `"catalog":{"auth":{"credentialRef":"catalog-read"},"transport":"http","url":"${endpoint}"},` +
    '"memory":{"auth":{"audience":"provider:memory"},"maxRetries":1,"timeoutMs":60000,' +
    '"transport":"http","url":"https://memory.example.com/"}},"metadata":{"10":"😀","2":"é","😀":0,"\uE000":1e+21}}';
  const ref = await mount.mount(source);
  const first = await mount.load(ref);
  const serialized = serializeMcpSnapshot(first);
  assert.deepEqual(first.selection, { kind: "declared_servers", servers: [
    { name: "catalog", transport: "http", url: endpoint, auth: { credentialRef: "catalog-read" },
      timeoutMs: 5000, maxRetries: 0 },
    { name: "memory", transport: "http", url: "https://memory.example.com/", auth: { audience: "provider:memory" },
      timeoutMs: 60000, maxRetries: 1 },
  ] });
  assert.deepEqual(first.pin, { ...ref, configBytesBase64: Buffer.from(source).toString("base64") });

  const next = await mount.mount('{"mcpServers":{}}');
  assert.equal((await mount.load({ ...next, revisionId: "rev_next" })).selection.kind, "empty");
  await rm(join(mount.dir, "revisions", `sha256-${ref.configDigest.slice(7)}`), { recursive: true });
  await assert.rejects(mount.load(ref), mismatch);
  assert.deepEqual(restoreMcpSnapshot(serialized), first);
  assert.throws(() => restoreMcpSnapshot(JSON.stringify({
    ...first.pin, configBytesBase64: Buffer.from("{}").toString("base64"),
  })), mismatch);
});

test("rejects malformed digest syntax before lookup and digest mismatches over exact bytes", async (t) => {
  const mount = await fixture(t);
  await assert.rejects(mount.load({ ...identity, configDigest: "../../config.json" }),
    { status: 400, message: "invalid config" });
  const ref = await mount.mount('{"mcpServers":{}}', emptyDigest);
  await assert.rejects(mount.load(ref), mismatch);
});

test("rejects invalid UTF-8 and non-JCS files even with matching raw digests", async (t) => {
  const mount = await fixture(t);
  for (const bytes of [
    Buffer.from([0xff]),
    "\uFEFF{}",
    "{}\n",
    '{"metadata":{"2":0,"10":0}}',
    '{"mcpServers":{"catalog":{},"\\u0063atalog":{}}}',
    '{"metadata":"\\ud800"}',
    '{"metadata":1e400}',
    declared(`{"timeoutMs":5e3,"transport":"http","url":"${endpoint}"}`),
    declared(`{"maxRetries":-0,"transport":"http","url":"${endpoint}"}`),
  ]) {
    await assert.rejects(mount.load(await mount.mount(bytes)), mismatch);
  }
});

test("invalid declared MCP schemas fail closed with a redacted error", async (t) => {
  const mount = await fixture(t);
  const previous = process.env.VELA_MCP_SERVERS;
  process.env.VELA_MCP_SERVERS = '[{"name":"legacy","url":"https://legacy.example.com/"}]';
  t.after(() => {
    if (previous === undefined) delete process.env.VELA_MCP_SERVERS;
    else process.env.VELA_MCP_SERVERS = previous;
  });
  const valid = await mount.load(await mount.mount(declared(catalog(endpoint))));
  assert.deepEqual(valid.selection, { kind: "declared_servers", servers: [
    { name: "catalog", transport: "http", url: endpoint, timeoutMs: 5000, maxRetries: 0 },
  ] });
  const keyShape = "sk-abcdefghijklmnop";
  const invalidUrls = [
    "http://catalog.example.com/",
    "https://localhost/",
    "https://127.0.0.1/",
    "https://[::1]/",
    "https://Catalog.example.com/",
    "https://catalog.example.com./",
    "https://catalog.example.com",
    "https://catalog.example.com:00080/",
    "https://catalog.example.com:65536/",
    "https://@catalog.example.com/",
    "https://u:p@catalog.example.com/",
    "https://catalog.example.com/?",
    "https://catalog.example.com/#",
    "https://catalog.example.com/a//b",
    "https://catalog.example.com/a/",
    "https://catalog.example.com/a/./b",
    "https://catalog.example.com/a/../b",
    "https://catalog.example.com/%61",
    "https://catalog.example.com/é",
    "https://catalog.example.com/a b",
    "https://catalog.example.com/a\\b",
    `https://${keyShape}.example.com/`,
    `https://catalog.example.com/${keyShape}`,
    "https://catalog.example.com/eyJa.payload.signature",
  ];
  const invalid = [
    '{"mcpServers":null}',
    '{"mcpServers":[]}',
    `{"mcpServers":{"Bad_Name":${catalog(endpoint)}}}`,
    `{"mcpServers":{"${keyShape}":${catalog(endpoint)}}}`,
    `{"mcpServers":{${Array.from({ length: 9 }, (_, i) => `"s${i}":${catalog(endpoint)}`).join(",")}}}`,
    declared("null"),
    declared(`{"transport":"stdio","url":"${endpoint}"}`),
    declared(`{"headers":{"Authorization":"Bearer fake"},"transport":"http","url":"${endpoint}"}`),
    declared(`{"__proto__":{},"transport":"http","url":"${endpoint}"}`),
    declared(`{"auth":{"audience":"provider:memory","credentialRef":"memory"},"transport":"http","url":"${endpoint}"}`),
    declared(`{"auth":{"audience":"provider:${keyShape}"},"transport":"http","url":"${endpoint}"}`),
    declared(`{"auth":{"credentialRef":"${keyShape}"},"transport":"http","url":"${endpoint}"}`),
    declared(`{"auth":null,"transport":"http","url":"${endpoint}"}`),
    declared(`{"maxRetries":2,"transport":"http","url":"${endpoint}"}`),
    declared(`{"timeoutMs":60001,"transport":"http","url":"${endpoint}"}`),
    ...invalidUrls.map((url) => declared(catalog(url))),
  ];
  for (const [index, bytes] of invalid.entries()) {
    await assert.rejects(mount.load(await mount.mount(bytes)),
      { name: InvalidMcpServersError.name, message: "invalid mcpServers" }, `case ${index + 1}`);
  }
});

test("shares one concurrent discovery per scope and evicts after the last lease", async () => {
  const pool = new McpSnapshotPool<{ id: number }>();
  const ref = { ...identity, configDigest: emptyDigest };
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  let discoveries = 0;
  const discover = async () => {
    const id = ++discoveries;
    await gate;
    return { sessions: { id }, tools: [{ server: "catalog", rawName: "Get-Item", providerAlias: "mcp_catalog_get-item" }] };
  };
  const first = pool.acquire(ref, discover);
  const restoredRef = { ...ref, revisionId: "rev_copy" };
  const second = pool.acquire(restoredRef, discover);
  const otherKeys = [
    pool.acquire({ ...ref, tenantId: "tenant-b" }, discover),
    pool.acquire({ ...ref, agentId: "agent-b" }, discover),
    pool.acquire({ ...ref, configDigest: digest("new") }, discover),
  ];
  await Promise.resolve();
  assert.equal(discoveries, 4);
  openGate();
  const [a, b] = await Promise.all([first, second]);
  const others = await Promise.all(otherKeys);
  assert.equal(a.registry, b.registry);
  assert.equal(new Set([a, ...others].map((lease) => lease.registry.sessions)).size, 4);
  assert.equal(new Set([a, ...others].map((lease) => lease.registry.tools)).size, 4);
  const tool = a.registry.getTool("mcp:catalog/get-item");
  assert.equal(tool?.rawName, "Get-Item");
  assert.equal(tool, a.registry.getTool("mcp_catalog_get-item"));
  a.release();
  a.release();
  const c = await pool.acquire(ref, discover);
  assert.equal(c.registry, b.registry);
  assert.equal(discoveries, 4);
  for (const lease of [b, c, ...others]) lease.release();
  const fresh = await pool.acquire(ref, discover);
  assert.equal(fresh.registry.sessions.id, 5);
  fresh.release();
});

test("rejects canonical name and provider alias collisions atomically and allows retry", async () => {
  const pool = new McpSnapshotPool<object>();
  const scope = { ...identity, configDigest: emptyDigest };
  const a = { server: "catalog", rawName: "Get Item", providerAlias: "catalog_get_item" };
  const b = { server: "catalog", rawName: "get_item" };
  const c = { server: "memory", rawName: "get_item", providerAlias: a.providerAlias };
  const collision = async () => ({ sessions: {}, tools: [a, b] });
  const rejected = await Promise.allSettled([pool.acquire(scope, collision), pool.acquire(scope, collision)]);
  for (const result of rejected) {
    assert.equal(result.status, "rejected");
    assert.match((result.reason as Error).message, /MCP tool name collision/);
  }
  await assert.rejects(pool.acquire(scope, async () => ({ sessions: {}, tools: [a, c] })),
    { message: "MCP tool name collision" });
  const recovered = await pool.acquire(scope, async () => ({ sessions: {}, tools: [a, { ...c, providerAlias: undefined }] }));
  assert.deepEqual(recovered.registry.tools.map((tool) => tool.canonicalName),
    ["mcp:catalog/get_item", "mcp:memory/get_item"]);
  recovered.release();
});
