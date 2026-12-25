import assert from "node:assert/strict";
import { mkdtemp, mkdir, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { LiveDoc, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { NodeExecutionEnv } from "@earendil-works/pi-durable/env/node";
import { ArtifactStore } from "../src/artifact-store.js";
import { ArtifactPublishError } from "../src/artifact-store.js";
import {
  ArtifactDoc,
  listPublishedArtifacts,
  publishArtifact,
  publishedArtifactRef,
  type StoredArtifact,
} from "../src/artifact-publish.js";
import { WorkspaceBoundaryError } from "../src/workspace-boundary.js";

function fakeApi(
  env: NodeExecutionEnv,
  doc: { artifacts: unknown[] },
  memos: Map<string, unknown>,
  identity: { taskId?: number; callId?: string } = {},
): ToolExecutionApi {
  const api = {
    conversationId: 1,
    taskId: identity.taskId ?? 1,
    callId: identity.callId ?? "call-1",
    env,
    now: () => 123,
    snapshot: async (token: unknown) => (token === LiveDoc ? { run: { inputs: [7] } } : doc),
    commit: async (change: (tx: unknown) => unknown) => change({ doc: async () => doc }),
    memo: async (name: string, candidate: unknown) => {
      const existing = memos.get(name);
      if (existing !== undefined) return existing;
      memos.set(name, candidate);
      return candidate;
    },
  };
  return api as unknown as ToolExecutionApi;
}

function record(index: number): StoredArtifact {
  return {
    artifactId: `art_${index}`,
    invocationKey: `1:${index}:call-${index}`,
    name: `file-${index}.txt`,
    mediaType: "text/plain",
    size: 1,
    digest: `sha256:${"0".repeat(64)}`,
    file: `7/art_${index}`,
    createdAt: 1,
  };
}

test("publishArtifact is idempotent across a replayed invocation", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-publish-"));
  try {
    const workspace = join(root, "workspace");
    const artifacts = join(root, "artifacts");
    await mkdir(workspace, { recursive: true });
    await writeFile(join(workspace, "report.txt"), "first bytes");
    const env = new NodeExecutionEnv({ cwd: workspace, shellPath: "/bin/bash", shellEnv: {} });
    const doc = { artifacts: [] as unknown[] };
    const memos = new Map<string, unknown>();
    const api = fakeApi(env, doc, memos);
    const store = new ArtifactStore(artifacts);
    const limits = { maxBytes: 1024, maxTotalBytes: 4096 };

    const first = await publishArtifact(store, limits, api, { path: "report.txt" }, ctx);
    const firstText = (first.output as Array<{ text?: string }>)[0]!.text!;
    const firstBody = JSON.parse(firstText);
    assert.match(firstBody.artifactId, /^art_[0-9a-f]{24}$/);
    assert.equal(firstBody.size, Buffer.byteLength("first bytes"));
    assert.equal(firstBody.mediaType, "text/plain");

    // Same task/call identity and same durable memo: no second record, same artifact id.
    const replay = await publishArtifact(store, limits, api, { path: "report.txt" }, ctx);
    const replayBody = JSON.parse((replay.output as Array<{ text?: string }>)[0]!.text!);
    assert.equal(replayBody.artifactId, firstBody.artifactId);
    assert.equal(doc.artifacts.length, 1);
    assert.deepEqual(await readdir(join(artifacts, "7")), [firstBody.artifactId]);

    const records = await listPublishedArtifacts(
      { snapshot: async () => doc } as unknown as Parameters<typeof listPublishedArtifacts>[0],
      7,
      ctx,
    );
    assert.equal(records.length, 1);
    assert.deepEqual(publishedArtifactRef(records[0]!), {
      uri: `vela-runtime-artifact:${firstBody.artifactId}`,
      name: "report.txt",
      mediaType: "text/plain",
      size: firstBody.size,
      digest: firstBody.digest,
    });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publishArtifact enforces per-file, per-submission and count limits", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-limits-"));
  try {
    const workspace = join(root, "workspace");
    await mkdir(workspace, { recursive: true });
    await writeFile(join(workspace, "a.txt"), "aaaa");
    await writeFile(join(workspace, "b.txt"), "bbbb");
    const env = new NodeExecutionEnv({ cwd: workspace, shellPath: "/bin/bash", shellEnv: {} });
    const store = new ArtifactStore(join(root, "artifacts"));

    await assert.rejects(
      publishArtifact(
        store,
        { maxBytes: 2, maxTotalBytes: 10 },
        fakeApi(env, { artifacts: [] }, new Map()),
        { path: "a.txt" },
        ctx,
      ),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "artifact_too_large",
    );

    const doc = { artifacts: [] as unknown[] };
    const memos = new Map<string, unknown>();
    const api = fakeApi(env, doc, memos);
    await publishArtifact(
      store,
      { maxBytes: 10, maxTotalBytes: 6 },
      api,
      { path: "a.txt" },
      ctx,
    );
    await assert.rejects(
      publishArtifact(
        store,
        { maxBytes: 10, maxTotalBytes: 6 },
        fakeApi(env, doc, memos, { callId: "call-2", taskId: 2 }),
        { path: "b.txt" },
        ctx,
      ),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "artifact_total_too_large",
    );
    assert.equal(doc.artifacts.length, 1);

    const full = { artifacts: Array.from({ length: 64 }, (_, index) => record(index)) };
    await assert.rejects(
      publishArtifact(
        store,
        { maxBytes: 10, maxTotalBytes: 10_000 },
        fakeApi(env, full, new Map(), { callId: "call-99", taskId: 99 }),
        { path: "a.txt" },
        ctx,
      ),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "too_many_artifacts",
    );
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publishArtifact rejects paths outside the workspace and non-files", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-paths-"));
  try {
    const workspace = join(root, "workspace");
    await mkdir(workspace, { recursive: true });
    await mkdir(join(workspace, "subdir"));
    const env = new NodeExecutionEnv({ cwd: workspace, shellPath: "/bin/bash", shellEnv: {} });
    const store = new ArtifactStore(join(root, "artifacts"));
    const limits = { maxBytes: 10, maxTotalBytes: 10 };

    await assert.rejects(
      publishArtifact(
        store,
        limits,
        fakeApi(env, { artifacts: [] }, new Map()),
        { path: "../outside.txt" },
        ctx,
      ),
      WorkspaceBoundaryError,
    );
    await assert.rejects(
      publishArtifact(
        store,
        limits,
        fakeApi(env, { artifacts: [] }, new Map(), { callId: "call-dir", taskId: 2 }),
        { path: "subdir" },
        ctx,
      ),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "not_a_regular_file",
    );
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
