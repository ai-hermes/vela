import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ArtifactStore } from "../src/artifact-store.js";
import { createOpenAIHarnessAdapter } from "../src/adapters/openai-agents/adapter.js";
import { createArtifactPublishTool } from "../src/adapters/openai-agents/artifacts.js";
import { FileSessionStore } from "../src/adapters/openai-agents/store.js";
import type { CapturedToolCall } from "../src/adapters/openai-agents/types.js";
import { createMockModelServer } from "./openai-agents-mock.js";

async function waitForDone(adapter: ReturnType<typeof createOpenAIHarnessAdapter>, id: number) {
  const deadline = Date.now() + 15000;
  let record = await adapter.status(id);
  while (record.status === "running" && Date.now() < deadline) {
    await delay(25);
    record = await adapter.status(id);
  }
  assert.equal(record.status, "done", JSON.stringify(record));
  return record;
}

test("OpenAI publish, immutable content, GET refs and retention cleanup", async () => {
  const body = "openai-artifact-body";
  const digest = `sha256:${createHash("sha256").update(body).digest("hex")}`;
  const mock = await createMockModelServer((call) => {
    if (call.index === 1) {
      return { toolCalls: [{ id: "write_1", name: "bash", arguments: { command: `printf %s '${body}' > report.txt` } }] };
    }
    if (call.index === 2) {
      return { toolCalls: [{ id: "publish_1", name: "publish_artifact", arguments: { path: "report.txt" } }] };
    }
    if (call.index === 3) {
      return { toolCalls: [{ id: "mutate_1", name: "bash", arguments: { command: "printf changed > report.txt" } }] };
    }
    return { text: "published" };
  });
  const root = await mkdtemp(join(tmpdir(), "vela-oa-artifacts-"));
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const artifactRoot = join(root, "private");
  const options = {
    baseURL: mock.url,
    apiKey: "k",
    model: "m",
    api: "chat_completions" as const,
    workspaceRoot,
    stateRoot,
    env: { VELA_ARTIFACT_DIR: artifactRoot },
  };
  try {
    const first = createOpenAIHarnessAdapter(options);
    await first.open();
    assert.equal(first.capabilities().features.artifacts, true);
    const { submissionId } = await first.submit("artifact-1", "publish a report");
    const done = await waitForDone(first, submissionId);
    assert.equal(done.artifacts?.length, 1);
    const artifact = done.artifacts![0]!;
    assert.match(artifact.uri, /^vela-runtime-artifact:art_[a-f0-9]{32}$/);
    assert.equal(artifact.name, "report.txt");
    assert.equal(artifact.mediaType, "text/plain");
    assert.equal(artifact.size, Buffer.byteLength(body));
    assert.equal(artifact.digest, digest);
    const offeredTools = mock.calls[0]!.body.tools as Array<{
      function?: { name?: string };
      name?: string;
    }>;
    assert.ok(offeredTools.some(
      (entry: { function?: { name?: string }; name?: string }) =>
        (entry.function?.name ?? entry.name) === "publish_artifact",
    ));

    const artifactId = artifact.uri.slice("vela-runtime-artifact:".length);
    const content = await first.artifactContent(submissionId, artifactId);
    assert.ok(content);
    const chunks: Buffer[] = [];
    for await (const chunk of content.stream) chunks.push(Buffer.from(chunk));
    assert.equal(Buffer.concat(chunks).toString(), body);
    assert.equal(await readFile(join(workspaceRoot, "default", "report.txt"), "utf8"), "changed");
    await assert.rejects(readFile(join(workspaceRoot, "default", artifactId)), /ENOENT/);

    await first.close();
    const reopened = createOpenAIHarnessAdapter(options);
    await reopened.open();
    assert.deepEqual((await reopened.status(submissionId)).artifacts, done.artifacts);
    await reopened.cleanupArtifacts(submissionId);
    await reopened.cleanupArtifacts(submissionId);
    assert.equal(await reopened.artifactContent(submissionId, artifactId), undefined);
    assert.deepEqual(await readdir(artifactRoot), []);
    await reopened.close();
  } finally {
    await mock.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("OpenAI artifact replay reuses committed metadata and removes crash temporaries", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-artifact-replay-"));
  const workspaceRoot = join(root, "workspace");
  const cwd = join(workspaceRoot, "default");
  const stateRoot = join(root, "state");
  const privateRoot = join(root, "private");
  await mkdir(cwd, { recursive: true });
  await writeFile(join(cwd, "source.txt"), "stable bytes", "utf8");
  const store = new FileSessionStore(workspaceRoot, stateRoot, "default");
  const artifactStore = new ArtifactStore(privateRoot);
  const captured: CapturedToolCall[] = [];
  const input = JSON.stringify({ path: "source.txt" });
  const details = { toolCall: { callId: "call_crash" } } as never;
  const limits = { maxBytes: 1024, maxTotalBytes: 2048 };
  try {
    const crashing = createArtifactPublishTool({
      cwd,
      submissionId: 1,
      sessionStore: store,
      artifactStore,
      limits,
      sink: {
        async settle(call) {
          captured.push(call);
          throw new Error("crash after artifact metadata commit");
        },
      },
      lock: <T>(fn: () => Promise<T>) => fn(),
    });
    await crashing.invoke({} as never, input, details);
    const committed = await store.readArtifacts(1);
    assert.equal(committed.length, 1, "metadata is durable before the retained tool result");
    const artifactDir = join(privateRoot, "1");
    await writeFile(join(artifactDir, ".tmp-crash"), "partial", "utf8");
    await writeFile(join(cwd, "source.txt"), "changed after crash", "utf8");

    const replayed = createArtifactPublishTool({
      cwd,
      submissionId: 1,
      sessionStore: store,
      artifactStore,
      limits,
      sink: { settle: (call) => void captured.push(call) },
      lock: <T>(fn: () => Promise<T>) => fn(),
    });
    const output = await replayed.invoke({} as never, input, details);
    assert.equal(output, JSON.stringify({
      artifactId: committed[0]!.artifactId,
      name: "source.txt",
      mediaType: "text/plain",
      size: committed[0]!.size,
      digest: committed[0]!.digest,
    }));
    assert.equal((await store.readArtifacts(1)).length, 1);
    assert.equal(captured.at(-1)?.name, "publish_artifact");
    assert.equal((await readdir(artifactDir)).some((name) => name.startsWith(".tmp-")), false);
    const opened = await artifactStore.open(committed[0]!.file);
    assert.ok(opened);
    const chunks: Buffer[] = [];
    for await (const chunk of opened.stream) chunks.push(Buffer.from(chunk));
    assert.equal(Buffer.concat(chunks).toString(), "stable bytes");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("OpenAI publish rejects missing tool call identity before replay", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-artifact-call-id-"));
  const workspaceRoot = join(root, "workspace");
  const cwd = join(workspaceRoot, "default");
  await mkdir(cwd, { recursive: true });
  await writeFile(join(cwd, "source.txt"), "must not be copied", "utf8");
  const store = new FileSessionStore(workspaceRoot, join(root, "state"), "default");
  const captured: CapturedToolCall[] = [];
  const publisher = createArtifactPublishTool({
    cwd,
    submissionId: 1,
    sessionStore: store,
    artifactStore: new ArtifactStore(join(root, "private")),
    limits: { maxBytes: 1024, maxTotalBytes: 2048 },
    sink: { settle: (call) => void captured.push(call) },
    lock: <T>(fn: () => Promise<T>) => fn(),
  });
  try {
    for (const details of [undefined, { toolCall: { callId: "" } }, { toolCall: { callId: 7 } }]) {
      const output = await publisher.invoke(
        {} as never,
        JSON.stringify({ path: "source.txt" }),
        details as never,
      );
      assert.equal(output, "invalid_tool_call_id: publish_artifact requires the SDK tool call ID");
    }
    assert.deepEqual(await store.readArtifacts(1), []);
    assert.deepEqual(captured, []);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
