import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import {
  ArtifactPublishError,
  ArtifactStore,
  inferMediaType,
  validateArtifactName,
  validateMediaType,
} from "../src/artifact-store.js";

function digest(bytes: Buffer): string {
  return `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
}

test("publish copies bytes, hashes the copy and stores it read-only", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-store-"));
  try {
    const workspace = join(root, "workspace");
    const artifacts = join(root, "artifacts");
    await mkdir(workspace, { recursive: true });
    const source = join(workspace, "report.txt");
    const bytes = Buffer.from("hello artifact\n", "utf8");
    await writeFile(source, bytes);

    const store = new ArtifactStore(artifacts);
    const published = await store.publish({
      submissionId: 7,
      artifactId: "art_abc",
      sourcePath: source,
      maxBytes: 1024,
    });
    assert.equal(published.size, bytes.length);
    assert.equal(published.digest, digest(bytes));
    assert.equal(published.file, "7/art_abc");
    assert.deepEqual(await readFile(join(artifacts, "7", "art_abc")), bytes);

    const opened = await store.open(published.file);
    assert.ok(opened);
    assert.equal(opened.size, bytes.length);
    const chunks: Buffer[] = [];
    for await (const chunk of opened.stream) chunks.push(Buffer.from(chunk));
    assert.deepEqual(Buffer.concat(chunks), bytes);

    // A later workspace change never reaches the private copy.
    await writeFile(source, "changed");
    assert.deepEqual(await readFile(join(artifacts, "7", "art_abc")), bytes);

    // Submission cleanup is idempotent and scoped to one submission.
    await store.publish({
      submissionId: 8,
      artifactId: "art_other",
      sourcePath: source,
      maxBytes: 1024,
    });
    await store.removeSubmission(7);
    await store.removeSubmission(7);
    assert.deepEqual(await readdir(artifacts), ["8"]);
    assert.deepEqual(await readdir(join(artifacts, "8")), ["art_other"]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publish enforces the byte limit and leaves no file behind", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-limit-"));
  try {
    const source = join(root, "big.bin");
    await writeFile(source, Buffer.alloc(64, 1));
    const store = new ArtifactStore(join(root, "artifacts"));
    await assert.rejects(
      store.publish({ submissionId: 1, artifactId: "art_big", sourcePath: source, maxBytes: 32 }),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "artifact_too_large",
    );
    assert.deepEqual(await readdir(join(store.root, "1")), []);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publish survives rollback and retention pruning before the temp file opens", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-prune-"));
  const sourcePath = join(root, "source.txt");
  const store = new ArtifactStore(join(root, "private"));
  const options = { submissionId: 1, sourcePath, maxBytes: 1024 };
  let markCopying!: () => void;
  let resume!: () => void;
  const copying = new Promise<void>((resolve) => { markCopying = resolve; });
  const canResume = new Promise<void>((resolve) => { resume = resolve; });
  let pending: ReturnType<ArtifactStore["publish"]> | undefined;
  try {
    await writeFile(sourcePath, "artifact");
    await store.publish({ ...options, artifactId: "old" });
    t.mock.method(store as unknown as { removeStaleTemporaryFiles(dir: string): Promise<void> },
      "removeStaleTemporaryFiles", async () => {
        markCopying();
        await canResume;
      });
    pending = store.publish({ ...options, artifactId: "new" });
    await copying;
    await store.remove(1, "old");
    assert.deepEqual(await readdir(join(store.root, "1")), []);
    await store.pruneEmptySubmissionDir(1);
    resume();
    const { file } = await pending;
    assert.equal(await readFile(join(store.root, file), "utf8"), "artifact");
  } finally {
    resume();
    await pending?.catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("publish rejects directories and open rejects malformed locations", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-shape-"));
  try {
    const dir = join(root, "dir");
    await mkdir(dir);
    const store = new ArtifactStore(join(root, "artifacts"));
    await assert.rejects(
      store.publish({ submissionId: 1, artifactId: "art_dir", sourcePath: dir, maxBytes: 10 }),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "not_a_regular_file",
    );
    await assert.rejects(store.open("../outside"), /invalid private artifact location/);
    assert.equal(await store.open("1/art_missing"), undefined);
    await assert.rejects(
      store.publish({ submissionId: 1, artifactId: "bad/id", sourcePath: dir, maxBytes: 10 }),
      /artifact id must match/,
    );
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publish rejects a FIFO without blocking", { timeout: 5000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-fifo-"));
  try {
    const fifo = join(root, "out.pdf");
    execFileSync("mkfifo", [fifo]);
    const store = new ArtifactStore(join(root, "artifacts"));
    await assert.rejects(
      store.publish({ submissionId: 1, artifactId: "art_fifo", sourcePath: fifo, maxBytes: 1024 }),
      (error: unknown) => error instanceof ArtifactPublishError
        && error.code === "not_a_regular_file",
    );
    assert.deepEqual(await readdir(join(store.root, "1")), []);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("publish removes stale temporary files and keeps concurrent copies", async () => {
  const root = await mkdtemp(join(tmpdir(), "vela-artifact-temp-"));
  try {
    const source = join(root, "report.txt");
    await writeFile(source, "report");
    const store = new ArtifactStore(join(root, "artifacts"));
    const staleDir = join(store.root, "9");
    await mkdir(staleDir, { recursive: true });
    await writeFile(join(staleDir, ".tmp-art_stale-deadbeef"), "stale");
    const published = await store.publish({
      submissionId: 9,
      artifactId: "art_new",
      sourcePath: source,
      maxBytes: 1024,
    });
    assert.equal(published.file, "9/art_new");
    assert.deepEqual((await readdir(staleDir)).sort(), ["art_new"]);

    const [first, second] = await Promise.all([
      store.publish({ submissionId: 10, artifactId: "art_a", sourcePath: source, maxBytes: 1024 }),
      store.publish({ submissionId: 10, artifactId: "art_b", sourcePath: source, maxBytes: 1024 }),
    ]);
    assert.deepEqual([first.file, second.file].sort(), ["10/art_a", "10/art_b"]);
    assert.deepEqual((await readdir(join(store.root, "10"))).sort(), ["art_a", "art_b"]);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("media type inference and metadata validation are defensive", () => {
  assert.equal(inferMediaType("report.txt"), "text/plain");
  assert.equal(inferMediaType("a.b.PDF"), "application/pdf");
  assert.equal(inferMediaType("noext"), "application/octet-stream");
  assert.equal(inferMediaType("trailing."), "application/octet-stream");

  assert.equal(validateArtifactName("report.pdf"), "report.pdf");
  for (const bad of ["", "a/b", "a\u0000b", "x".repeat(256)]) {
    assert.throws(() => validateArtifactName(bad), /artifact name/);
  }
  assert.equal(validateMediaType("application/pdf"), "application/pdf");
  for (const bad of ["", "text", "text/plain; charset=utf-8", "a/b\r\nx: y", "a/b c"]) {
    assert.throws(() => validateMediaType(bad), /mediaType/);
  }
});
