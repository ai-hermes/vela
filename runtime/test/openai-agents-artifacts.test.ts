import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { text } from "node:stream/consumers";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { ArtifactStore } from "../src/artifact-store.js";
import { createOpenAIHarnessAdapter, WAKE_NO_STATE_REASON } from "../src/adapters/openai-agents/adapter.js";
import { createArtifactPublishTool } from "../src/adapters/openai-agents/artifacts.js";
import type { RunCheckpoint } from "../src/adapters/openai-agents/pending.js";
import { FileSessionStore, FileWorkspaceStore } from "../src/adapters/openai-agents/store.js";
import type { CapturedToolCall } from "../src/adapters/openai-agents/types.js";
import type { ToolCallRecord } from "../src/protocol.js";
import { createMockModelServer } from "./openai-agents-mock.js";

test("OpenAI startup retention expires terminal and legacy interrupted bytes, or is disabled", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-retention-"));
  const mock = await createMockModelServer(() => ({ text: "unused" }));
  try {
    for (const days of ["7", "0"]) {
      const workspaceRoot = join(root, days, "workspace"), stateRoot = join(root, days, "state");
      const artifacts = new ArtifactStore(join(root, days, "private"));
      const workspace = new FileWorkspaceStore(join(stateRoot, "openai-agents"));
      const session = new FileSessionStore(workspaceRoot, stateRoot, "default");
      await session.ensure();
      const source = join(root, "source.txt");
      await writeFile(source, "published");
      const at = Date.now();
      const cases = ["done", "error", "unanswered", "running", "interrupted", "done", "interrupted"] as const;
      for (const [index, status] of cases.entries()) {
        const id = await workspace.allocateSubmission("default");
        const legacyDegraded = index === 6;
        await session.upsertSubmission({ submissionId: id, requestId: `req-${id}`, conversationId: "default",
          aggregateId: "default", prompt: "test", type: "input", status, answer: null,
          error: legacyDegraded ? WAKE_NO_STATE_REASON : null,
          model: "m", api: "chat_completions", createdAt: 1, updatedAt: index === 5 ? at : at - 8 * 86400000 });
        const published = await artifacts.publish({ submissionId: id, artifactId: "art_test", sourcePath: source, maxBytes: 100 });
        await session.appendArtifact(id, { ...published, artifactId: "art_test", invocationKey: `${id}:call-${id}`,
          name: "source.txt", mediaType: "text/plain", createdAt: 1 });
        const checkpoint: RunCheckpoint = {
          version: 1, phase: "closed", submissionId: id, agentName: "m",
          toolNames: ["publish_artifact"], configDigest: "sha256:test", runState: `state-${id}`,
          pending: [], receipts: {},
        };
        await session.writeCheckpoint(id, checkpoint);
        const toolRecord: ToolCallRecord = {
          callId: `call-${id}`, name: "publish_artifact", kind: "model", parentCallId: null,
          status: "done", isError: false, error: null, arguments: { path: "source.txt" },
          output: [{ type: "text", text: "published" }], diagnostics: [],
          startedAt: 1, endedAt: 2, durationMs: 1, truncated: false,
        };
        await session.appendToolRecord(id, toolRecord);
        // Keep one expired submission non-empty to prove cleaning preserves unexpected files.
        if (index === 1) await writeFile(join(artifacts.root, String(id), "unpublished"), "keep");
      }
      const adapter = createOpenAIHarnessAdapter({ baseURL: mock.url, apiKey: "k", model: "m",
        api: "chat_completions", workspaceRoot, stateRoot, durablePending: false,
        env: { VELA_ARTIFACT_DIR: artifacts.root, VELA_ARTIFACT_RETENTION_DAYS: days } });
      try {
        await adapter.open();
        if (days === "7") {
          // The scan is asynchronous. The last expired candidate must be pruned before checking.
          const deadline = Date.now() + 5000;
          while ((await artifacts.submissionIds()).includes(7) && Date.now() < deadline) await delay(10);
        }
        for (const [index] of cases.entries()) {
          const id = index + 1, content = await artifacts.open(`${id}/art_test`);
          const expired = days === "7" && (index < 3 || cases[index] === "interrupted");
          assert.equal(content === undefined, expired);
          content?.stream.destroy();
          assert.equal((await session.readArtifacts(id)).length, 1);
          assert.equal((await session.readCheckpoint(id))?.runState, `state-${id}`);
          assert.equal((await session.readToolRecords(id)).length, 1);
          if (index === 1) {
            assert.equal(await readFile(join(artifacts.root, String(id), "unpublished"), "utf8"), "keep");
          } else if (expired) {
            await assert.rejects(
              readdir(join(artifacts.root, String(id))),
              (error: NodeJS.ErrnoException) => error.code === "ENOENT",
            );
          }
          const status = await adapter.status(id);
          assert.equal(status.artifacts?.length, 1);
          const history = await adapter.toolCalls(id, 50);
          assert.equal(history.tools.length, 1);
        }
        assert.equal(await adapter.artifactContent(1, "art_test") === undefined, days === "7");
        for (const id of [5, 7]) {
          const interrupted = await adapter.artifactContent(id, "art_test");
          assert.equal(interrupted === undefined, days === "7");
          interrupted?.stream.destroy();
          assert.equal((await adapter.status(id)).status, "interrupted");
        }
        assert.equal((await adapter.submit("req-1", "test")).submissionId, 1);
        await adapter.close();
        await adapter.open();
        assert.equal((await adapter.status(1)).artifacts?.length, 1);
        const restarted = await adapter.artifactContent(1, "art_test");
        assert.equal(restarted === undefined, days === "7");
        restarted?.stream.destroy();
      } finally { await adapter.close(); }
    }
    assert.equal(mock.calls.length, 0);
  } finally { await mock.close(); await rm(root, { recursive: true, force: true }); }
});

test("OpenAI retains one hourly sweep across open and stops it on sleep or close", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-retention-lifecycle-"));
  t.mock.timers.enable({ apis: ["setInterval"] });
  let finishFirstScan!: (ids: number[]) => void;
  const firstScan = new Promise<number[]>((resolve) => { finishFirstScan = resolve; });
  const scan = t.mock.method(ArtifactStore.prototype, "submissionIds", async () => []);
  scan.mock.mockImplementationOnce(() => firstScan);
  const adapter = createOpenAIHarnessAdapter({
    baseURL: "http://127.0.0.1:1/v1", apiKey: "k", model: "m",
    workspaceRoot: join(root, "workspace"), stateRoot: join(root, "state"),
    env: { VELA_ARTIFACT_RETENTION_DAYS: "7" },
  });
  const hour = 60 * 60 * 1000;
  try {
    await adapter.open();
    await adapter.open();
    assert.equal(scan.mock.callCount(), 1);
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 1);
    assert.equal((await adapter.prepareSleep()).state, "sleeping");
    finishFirstScan([]);
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 1);
    await adapter.wake();
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 3);
    await adapter.close();
    t.mock.timers.tick(hour);
    assert.equal(scan.mock.callCount(), 3);
  } finally {
    finishFirstScan([]);
    await adapter.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("OpenAI startup retention preserves the oldest interrupted artifact with a waiting checkpoint", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-oa-retention-waiting-"));
  const mock = await createMockModelServer(({ index }) => {
    if (index === 1 || index === 3) {
      return { toolCalls: [{ id: `publish_${index}`, name: "publish_artifact", arguments: { path: "report.txt" } }] };
    }
    if (index === 2) {
      return { toolCalls: [{ id: "wait_1", name: "call_agent", arguments: { agent: "worker", prompt: "work" } }] };
    }
    return { text: index === 4 ? "terminal" : "resumed" };
  });
  const workspaceRoot = join(root, "workspace");
  const stateRoot = join(root, "state");
  const artifacts = new ArtifactStore(join(root, "private"));
  let now = Date.now();
  const options = {
    baseURL: mock.url, apiKey: "k", model: "m", api: "chat_completions" as const,
    workspaceRoot, stateRoot, durablePending: true, now: () => now,
    env: { VELA_ARTIFACT_DIR: artifacts.root, VELA_ARTIFACT_RETENTION_DAYS: "7" },
  };
  const first = createOpenAIHarnessAdapter(options);
  const reopened = createOpenAIHarnessAdapter(options);
  try {
    for (const conversation of ["default", "terminal"]) {
      const cwd = join(workspaceRoot, conversation);
      await mkdir(cwd, { recursive: true });
      await writeFile(join(cwd, "report.txt"), conversation);
    }
    await first.open();
    const { submissionId: waitingId } = await first.submit("waiting", "Publish, then wait for the child");
    let waiting = await first.status(waitingId);
    const waitingDeadline = Date.now() + 15000;
    // Pending input may be visible before the live tool finishes parking.
    while ((waiting.status !== "interrupted" || !waiting.pendingInputs?.length) && Date.now() < waitingDeadline) {
      await delay(25);
      waiting = await first.status(waitingId);
    }
    assert.equal(waiting.status, "interrupted");
    assert.equal(waiting.pendingInputs?.length, 1);
    assert.equal(waiting.artifacts?.length, 1);
    const session = new FileSessionStore(workspaceRoot, stateRoot, "default");
    const checkpoint = await session.readCheckpoint(waitingId);
    assert.equal(checkpoint?.phase, "waiting");
    assert.ok(checkpoint?.runState);

    const { submissionId: terminalId } = await first.submit("terminal", "Publish and finish", "terminal");
    assert.equal((await waitForDone(first, terminalId)).artifacts?.length, 1);
    await first.close();
    assert.deepEqual(await artifacts.submissionIds(), [waitingId, terminalId]);
    now += 8 * 86400000;
    await reopened.open();

    // The startup scan visits ascending submission IDs. The later terminal
    // directory disappearing establishes that it already swept the waiting run.
    const sweepDeadline = Date.now() + 5000;
    while ((await artifacts.submissionIds()).includes(terminalId) && Date.now() < sweepDeadline) await delay(10);
    assert.deepEqual(await artifacts.submissionIds(), [waitingId]);
    const recovered = await reopened.status(waitingId);
    assert.equal(recovered.status, "interrupted");
    assert.deepEqual(recovered.pendingInputs, waiting.pendingInputs);
    assert.deepEqual(recovered.artifacts, waiting.artifacts);
    assert.deepEqual(await session.readCheckpoint(waitingId), checkpoint);
    const content = await reopened.artifactContent(waitingId, waiting.artifacts![0]!.uri.split(":")[1]!);
    assert.ok(content);
    assert.equal(await text(content.stream), "default");

    await reopened.input(waitingId, {
      kind: "result", target: waiting.pendingInputs![0]!.id,
      idempotencyKey: "retention-resume", payload: { output: "child finished" },
    });
    assert.equal((await waitForDone(reopened, waitingId)).answer, "resumed");
  } finally {
    await first.close();
    await reopened.close();
    await mock.close();
    await rm(root, { recursive: true, force: true });
  }
});

async function waitForDone(adapter: ReturnType<typeof createOpenAIHarnessAdapter>, id: number) {
  const deadline = Date.now() + 15000;
  let record = await adapter.status(id);
  while ((record.status === "running" || record.status === "interrupted") && Date.now() < deadline) {
    await delay(25);
    record = await adapter.status(id);
  }
  assert.equal(record.status, "done", JSON.stringify(record));
  return record;
}

test("OpenAI publish, immutable content, GET refs and explicit cleanup", async () => {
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
    assert.deepEqual((await reopened.status(submissionId)).artifacts, done.artifacts);
    assert.deepEqual(await readdir(join(artifactRoot, String(submissionId))), []);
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
