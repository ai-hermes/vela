import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import fs from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";
import { createOpenAISpikeHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { createOpenAIHarnessServer } from "../src/adapters/openai-agents/server.js";
import { createMockModelServer } from "./openai-agents-mock.js";

const TOKEN = "test-config-token";
const EMPTY_DIGEST = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
const SKILL_DIGEST = "sha256:38c4b5485e6c13db1a1bc9a91d4fc814bdd002a47f59685ff028d8d991575d03";
const SKILL_BYTES = '{"prompt":"你好","skills":[{"image":"registry.example/ns/skill@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","name":"demo"}]}';

async function startServer(t: TestContext, mode?: "echo" | "verify") {
  const root = await fs.mkdtemp(join(tmpdir(), "vela-oa-revision-"));
  const configDir = join(root, "config");
  const mock = await createMockModelServer(() => ({ text: "ok" }));
  const app = createOpenAIHarnessServer({
    token: TOKEN,
    adapter: createOpenAISpikeHarnessAdapter({
      baseURL: mock.url,
      apiKey: "k",
      model: "m",
      api: "chat_completions",
      instructions: "deployment instructions",
      workspaceRoot: join(root, "workspace"),
      stateRoot: join(root, "state"),
      env: { VELA_OPENAI_CONFIG_REVISION: mode, VELA_CONFIG_DIR: configDir },
    }),
  });
  t.after(async () => {
    await app.close();
    await mock.close();
    await fs.rm(root, { recursive: true, force: true });
  });
  const { port } = await app.listen();
  async function api(path: string, expectedStatus: number, body?: unknown) {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: body === undefined ? "GET" : "POST",
      headers: { authorization: `Bearer ${TOKEN}`, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(5000),
    });
    const result = await response.json();
    assert.equal(response.status, expectedStatus, JSON.stringify(result));
    return result;
  }
  return { api, configDir, mock };
}

test("default echo accepts an opaque digest, and dedup precedes config validation", async (t) => {
  const { api } = await startServer(t);
  assert.equal((await api("/capabilities", 200)).features.configRevision, "echo");
  const config = { revisionId: "echo", digest: "arbitrary digest" };
  const request = { requestId: "echo", prompt: "hi" };
  const accepted = await api("/submissions", 202, { ...request, config });
  assert.deepEqual(await api("/submissions", 202, { ...request, config: null }), accepted);
  assert.deepEqual((await api(`/submissions/${accepted.submissionId}`, 200)).config, config);
});

test("OpenAI Agents applies the revision text vectors to system instructions only", async (t) => {
  const { api, configDir, mock } = await startServer(t, "verify");
  const vectors = [
    [{ instructions: "rules", prompt: "context", modelParams: { model: "fast", temperature: 1.7 } },
      "\n\nrules\n\ncontext"],
    [{ instructions: "rules" }, "\n\nrules"],
    [{ instructions: "", prompt: "context" }, "\n\ncontext"],
    [{ prompt: "" }, ""],
    [{}, ""],
    [{ instructions: " " }, "\n\n "],
  ] as const;
  for (const [index, [revision, suffix]] of vectors.entries()) {
    const bytes = JSON.stringify(revision);
    const hex = createHash("sha256").update(bytes).digest("hex");
    const dir = join(configDir, "revisions", `sha256-${hex}`);
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(join(dir, "config.json"), bytes);
    await api("/submissions", 202, {
      requestId: `vector-${index}`, aggregateId: `vector-${index}`, prompt: "user task",
      config: { revisionId: "vector", digest: `sha256:${hex}` },
    });
    await mock.waitForCalls(index + 1);
    const { body } = mock.calls[index]!;
    assert.equal(body.model, "m");
    assert.notEqual(body.temperature, 1.7);
    assert.deepEqual(body.messages, [
      { role: "system", content: `deployment instructions${suffix}` },
      { role: "user", content: [{ type: "text", text: "user task" }] },
    ]);
  }
});

test("verify hashes exact bytes, validates before opening the mount, and only reads on fresh admission", async (t) => {
  const { api, configDir, mock } = await startServer(t, "verify");
  const openFile = fs.open;
  const configReads: string[] = [];
  const openSpy = t.mock.method(fs, "open", (...args: Parameters<typeof fs.open>) => {
    const [path] = args;
    if (typeof path === "string" && path.startsWith(`${configDir}/`)) configReads.push(path);
    return openFile(...args);
  });
  syncBuiltinESMExports();
  t.after(() => {
    openSpy.mock.restore();
    syncBuiltinESMExports();
  });

  const request = { requestId: "first", prompt: "sent user prompt" };
  const emptyRef = { revisionId: "../audit-only", digest: EMPTY_DIGEST };
  const skillRef = { revisionId: "skill", digest: SKILL_DIGEST };
  const submit = (config: unknown, status: number, requestId = request.requestId) =>
    api("/submissions", status, { ...request, requestId, config });
  assert.deepEqual(await submit({ ...emptyRef, digest: `${EMPTY_DIGEST}\n` }, 400), { error: "invalid config" });
  assert.deepEqual(await submit({ ...emptyRef, digest: "../../config.json" }, 400), { error: "invalid config" });
  assert.deepEqual(await submit(null, 400), { error: "invalid config" });
  assert.deepEqual(configReads, []);
  assert.deepEqual(await submit(emptyRef, 409), { error: "config mismatch" });
  assert.equal((await api("/readyz", 200)).state, "ready");

  async function mount(digest: string, bytes: string) {
    const path = join(configDir, "revisions", `sha256-${digest.slice(7)}`, "config.json");
    await fs.mkdir(dirname(path), { recursive: true });
    await fs.writeFile(path, bytes);
  }
  await mount(EMPTY_DIGEST, "{}\n");
  assert.deepEqual(await submit(emptyRef, 409), { error: "config mismatch" });
  const corrupt = "{";
  const corruptDigest = `sha256:${createHash("sha256").update(corrupt).digest("hex")}`;
  await mount(corruptDigest, corrupt);
  assert.deepEqual(await submit({ revisionId: "corrupt", digest: corruptDigest }, 409), { error: "config mismatch" });
  assert.equal((await api("/readyz", 200)).state, "ready");

  await mount(EMPTY_DIGEST, "{}");
  await mount(SKILL_DIGEST, SKILL_BYTES);
  const readsBeforeAdmission = configReads.length;
  const [first, duplicate] = await Promise.all([submit(emptyRef, 202), submit(emptyRef, 202)]);
  assert.equal(first.submissionId, 1);
  assert.deepEqual(duplicate, first);
  const alias = { ...emptyRef, revisionId: "alias" };
  const second = await submit(alias, 202, "second");
  const third = await submit(skillRef, 202, "third");
  const fourth = await api("/submissions", 202, { ...request, requestId: "without-config" });
  await mock.waitForCalls(4);
  assert.equal(configReads.length, readsBeforeAdmission + 3);
  assert.equal((await api("/capabilities", 200)).features.configRevision, "verify");

  await fs.rm(configDir, { recursive: true });
  assert.deepEqual(await submit(skillRef, 202), first);
  assert.deepEqual(await submit({}, 202), first);
  assert.equal(configReads.length, readsBeforeAdmission + 3);
  for (const [id, expected] of [
    [first.submissionId, emptyRef],
    [second.submissionId, alias],
    [third.submissionId, skillRef],
    [fourth.submissionId, undefined],
  ]) {
    const record = await api(`/submissions/${id}`, 200);
    assert.deepEqual(record.config, expected);
    assert.equal(Object.hasOwn(record, "configBytesBase64"), false);
    assert.equal(Object.hasOwn(record, "configApplicationVersion"), false);
  }
  assert.equal(mock.calls.length, 4);
});
