/**
 * Private on-disk storage for runtime-published agent artifacts (D3a,
 * `docs/agent-artifacts.md` §3–§4).
 *
 * Published bytes are copied out of the conversation workspace into a runtime-private tree that
 * model file tools cannot reach, hashed while copying, and stored read-only. The tree defaults to a
 * sibling of the per-conversation workspace root (same volume, survives Actor sleep) and can be
 * pointed at a durable volume with `VELA_ARTIFACT_DIR`. It must never overlap the workspace.
 *
 * The store owns bytes only. Durable metadata (artifact id, name, media type, size, digest and the
 * private file location) belongs to the adapter's persistence, which is what makes crash recovery
 * and replay idempotent.
 */

import { createHash, randomBytes } from "node:crypto";
import { constants } from "node:fs";
import {
  chmod,
  mkdir,
  open,
  readdir,
  rename,
  rm,
  rmdir,
  unlink,
  type FileHandle,
} from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import type { Readable } from "node:stream";
import { workspaceRoot } from "./config.js";
import { isWithinWorkspace } from "./workspace-boundary.js";

/** Default per-file cap, aligned with the control plane's `CONTROL_ARTIFACT_MAX_BYTES` default. */
export const DEFAULT_ARTIFACT_MAX_BYTES = 64 * 1024 * 1024;
/** Default per-submission cap across all published artifacts. */
export const DEFAULT_ARTIFACT_MAX_TOTAL_BYTES = 256 * 1024 * 1024;

export const ARTIFACT_ID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/;
const ARTIFACT_FILE_PATTERN = /^[1-9]\d*\/[A-Za-z0-9_-]{1,64}$/;
const COPY_CHUNK_BYTES = 64 * 1024;
/**
 * Temp paths currently owned by an in-process publish. Stale-temp cleanup skips these so a
 * concurrent publish never removes another copy in flight. The artifact root is per-runtime, so
 * this process-local set is sufficient for the documented deployment model.
 */
const activeTempPaths = new Set<string>();

/** A publish failure that is reported to the model as a tool error, never a crashed run. */
export class ArtifactPublishError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "ArtifactPublishError";
  }
}

function byteLimit(name: string, raw: string | undefined, fallback: number): number {
  if (raw === undefined || raw.trim() === "") return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer number of bytes`);
  }
  return value;
}

/** Validated publish limits from the environment. */
export function artifactLimits(env: NodeJS.ProcessEnv = process.env): { maxBytes: number; maxTotalBytes: number } {
  const maxBytes = byteLimit("VELA_ARTIFACT_MAX_BYTES", env.VELA_ARTIFACT_MAX_BYTES, DEFAULT_ARTIFACT_MAX_BYTES);
  const maxTotalBytes = byteLimit(
    "VELA_ARTIFACT_MAX_TOTAL_BYTES",
    env.VELA_ARTIFACT_MAX_TOTAL_BYTES,
    DEFAULT_ARTIFACT_MAX_TOTAL_BYTES,
  );
  if (maxTotalBytes < maxBytes) {
    throw new Error("VELA_ARTIFACT_MAX_TOTAL_BYTES must be at least VELA_ARTIFACT_MAX_BYTES");
  }
  return { maxBytes, maxTotalBytes };
}

/**
 * Root of the private artifact tree. Defaults to `.vela-artifacts` beside the workspace root, so
 * it lives on the same volume without being reachable through the conversation workspace. The two
 * trees must not overlap in either direction.
 */
export function artifactRoot(
  workspace = workspaceRoot(),
  env: NodeJS.ProcessEnv = process.env,
): string {
  const workspacePath = resolve(workspace);
  const configured = env.VELA_ARTIFACT_DIR?.trim();
  const root = resolve(configured || join(dirname(workspacePath), ".vela-artifacts"));
  if (isWithinWorkspace(workspacePath, root) || isWithinWorkspace(root, workspacePath)) {
    throw new Error(
      "VELA_ARTIFACT_DIR must be a directory outside the conversation workspace root (and must not contain it)",
    );
  }
  return root;
}

export function newArtifactId(): string {
  return `art_${randomBytes(12).toString("hex")}`;
}

/** `name` defaults to the basename; it is metadata only and never used as a path. */
export function validateArtifactName(name: unknown): string {
  if (typeof name !== "string" || name.length === 0) {
    throw new ArtifactPublishError("invalid_name", "artifact name must be a non-empty string");
  }
  if (Buffer.byteLength(name, "utf8") > 255) {
    throw new ArtifactPublishError("invalid_name", "artifact name must be at most 255 UTF-8 bytes");
  }
  if (name.includes("/") || /[\u0000-\u001F\u007F]/.test(name)) {
    throw new ArtifactPublishError("invalid_name", "artifact name must not contain '/' or control characters");
  }
  return name;
}

/** Media types are emitted as response header values, so keep them to RFC 6838 tokens. */
export function validateMediaType(value: unknown): string {
  if (typeof value !== "string" || value.length === 0 || value.length > 255) {
    throw new ArtifactPublishError("invalid_media_type", "mediaType must be a non-empty string of at most 255 characters");
  }
  if (!/^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*\/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$/.test(value)) {
    throw new ArtifactPublishError("invalid_media_type", "mediaType must be a valid type/subtype token");
  }
  return value;
}

const MEDIA_TYPES: Readonly<Record<string, string>> = {
  txt: "text/plain",
  md: "text/markdown",
  csv: "text/csv",
  html: "text/html",
  htm: "text/html",
  xml: "application/xml",
  json: "application/json",
  pdf: "application/pdf",
  png: "image/png",
  jpg: "image/jpeg",
  jpeg: "image/jpeg",
  gif: "image/gif",
  webp: "image/webp",
  svg: "image/svg+xml",
  zip: "application/zip",
  gz: "application/gzip",
  tgz: "application/gzip",
  tar: "application/x-tar",
  mp3: "audio/mpeg",
  wav: "audio/wav",
  mp4: "video/mp4",
  webm: "video/webm",
  xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  docx: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  pptx: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
};

/** Best-effort media type from the file extension; unknown extensions are opaque bytes. */
export function inferMediaType(name: string): string {
  const dot = name.lastIndexOf(".");
  const extension = dot < 0 || dot === name.length - 1 ? "" : name.slice(dot + 1).toLowerCase();
  return MEDIA_TYPES[extension] ?? "application/octet-stream";
}

async function fsyncDir(path: string): Promise<void> {
  let handle: FileHandle | undefined;
  try {
    handle = await open(path, "r");
    await handle.sync();
  } catch {
    // Directory fsync is a durability nicety; some filesystems do not support it.
  } finally {
    await handle?.close().catch(() => undefined);
  }
}

export interface ArtifactPublishResult {
  size: number;
  digest: string;
  /** Private file location relative to the store root, `<submissionId>/<artifactId>`. */
  file: string;
}

/** Private artifact bytes for one runtime process. Instances are cheap and stateless. */
export class ArtifactStore {
  readonly root: string;

  constructor(root: string = artifactRoot()) {
    this.root = resolve(root);
  }

  /** Candidate submissions only; durable metadata decides which files may be removed. */
  async submissionIds(): Promise<number[]> {
    const entries = await readdir(this.root, { withFileTypes: true }).catch((error) => {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    });
    return entries.filter((entry) => entry.isDirectory() && /^[1-9]\d*$/.test(entry.name))
      .map((entry) => Number(entry.name)).filter(Number.isSafeInteger).sort((a, b) => a - b);
  }

  private submissionDir(submissionId: number): string {
    if (!Number.isSafeInteger(submissionId) || submissionId <= 0) {
      throw new ArtifactPublishError("invalid_submission", "submission id must be a positive integer");
    }
    return join(this.root, String(submissionId));
  }

  /**
   * Copy `sourcePath` into the private tree, hashing and bounding the copy while it streams. The
   * destination is written to a temp file, fsynced, then atomically renamed, so a reader never sees
   * a partial artifact and a crash leaves at most an unreferenced temp file.
   */
  async publish(options: {
    submissionId: number;
    artifactId: string;
    sourcePath: string;
    maxBytes: number;
  }): Promise<ArtifactPublishResult> {
    if (!ARTIFACT_ID_PATTERN.test(options.artifactId)) {
      throw new ArtifactPublishError("invalid_artifact_id", "artifact id must match [A-Za-z0-9_-]{1,64}");
    }
    if (!Number.isSafeInteger(options.maxBytes) || options.maxBytes <= 0) {
      throw new ArtifactPublishError("invalid_limit", "artifact byte limit must be a positive integer");
    }
    const dir = this.submissionDir(options.submissionId);
    await mkdir(dir, { recursive: true, mode: 0o700 });
    const finalPath = join(dir, options.artifactId);
    const tempPath = join(dir, `.tmp-${options.artifactId}-${randomBytes(6).toString("hex")}`);
    activeTempPaths.add(tempPath);
    let source: FileHandle | undefined;
    let destination: FileHandle | undefined;
    let renamed = false;
    try {
      await this.removeStaleTemporaryFiles(dir);
      // O_NONBLOCK keeps a FIFO or device open from waiting for a writer. The descriptor fstat
      // below rejects every non-regular input before any bytes are read.
      source = await open(
        options.sourcePath,
        constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
      );
      // Check the opened descriptor, not the path, so the type verdict covers the file being read.
      const info = await source.stat();
      if (!info.isFile()) {
        throw new ArtifactPublishError("not_a_regular_file", "artifact path must name a regular file");
      }
      try {
        destination = await open(tempPath, "wx", 0o600);
      } catch (error) {
        // A retention sweep can prune the directory before this copy opens its temp file.
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        await mkdir(dir, { recursive: true, mode: 0o700 });
        destination = await open(tempPath, "wx", 0o600);
      }
      const hash = createHash("sha256");
      const buffer = Buffer.allocUnsafe(COPY_CHUNK_BYTES);
      let position = 0;
      let size = 0;
      for (;;) {
        const { bytesRead } = await source.read(buffer, 0, buffer.length, position);
        if (bytesRead === 0) break;
        position += bytesRead;
        size += bytesRead;
        if (size > options.maxBytes) {
          throw new ArtifactPublishError(
            "artifact_too_large",
            `artifact exceeds the ${options.maxBytes}-byte limit`,
          );
        }
        const chunk = buffer.subarray(0, bytesRead);
        hash.update(chunk);
        let offset = 0;
        while (offset < chunk.length) {
          const { bytesWritten } = await destination.write(chunk, offset, chunk.length - offset);
          offset += bytesWritten;
        }
      }
      await destination.sync();
      await destination.close();
      destination = undefined;
      await rename(tempPath, finalPath);
      renamed = true;
      await chmod(finalPath, 0o400);
      await fsyncDir(dir);
      return {
        size,
        digest: `sha256:${hash.digest("hex")}`,
        file: `${options.submissionId}/${options.artifactId}`,
      };
    } catch (error) {
      await destination?.close().catch(() => undefined);
      await unlink(tempPath).catch(() => undefined);
      if (renamed) await unlink(finalPath).catch(() => undefined);
      throw error;
    } finally {
      activeTempPaths.delete(tempPath);
      await source?.close().catch(() => undefined);
    }
  }

  /** Remove crash-leftover `.tmp-*` files in one submission, skipping in-flight copies. */
  private async removeStaleTemporaryFiles(dir: string): Promise<void> {
    let entries: string[];
    try {
      entries = await readdir(dir);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
      throw error;
    }
    await Promise.all(entries
      .filter((name) => name.startsWith(".tmp-"))
      .map(async (name) => {
        const path = join(dir, name);
        if (activeTempPaths.has(path)) return;
        await unlink(path).catch((error) => {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        });
      }));
  }

  /** Open a stored artifact by its private relative location; `undefined` when it is gone. */
  async open(file: string): Promise<{ stream: Readable; size: number } | undefined> {
    if (!ARTIFACT_FILE_PATTERN.test(file)) {
      throw new ArtifactPublishError("invalid_artifact_file", "invalid private artifact location");
    }
    const path = resolve(this.root, file);
    if (!isWithinWorkspace(this.root, path)) {
      throw new ArtifactPublishError("invalid_artifact_file", "invalid private artifact location");
    }
    let handle: FileHandle | undefined;
    try {
      handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
      const info = await handle.stat();
      if (!info.isFile()) {
        await handle.close();
        return undefined;
      }
      return {
        // The stream owns the handle: closing it closes the descriptor exactly once, and the
        // handle's GC finalizer knows it no longer owns a descriptor (a bare fd here crashes the
        // process with EBADF when the handle is collected).
        stream: handle.createReadStream({ autoClose: true }),
        size: info.size,
      };
    } catch (error) {
      await handle?.close().catch(() => undefined);
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw error;
    }
  }

  /** Remove one artifact without disturbing concurrent publishers in the directory. */
  async remove(submissionId: number, artifactId: string): Promise<void> {
    if (!ARTIFACT_ID_PATTERN.test(artifactId)) return;
    const dir = this.submissionDir(submissionId);
    await unlink(join(dir, artifactId)).catch((error) => {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    });
  }

  /** Retention only: unexpected or unpublished files keep the directory in place. */
  async pruneEmptySubmissionDir(submissionId: number): Promise<void> {
    await rmdir(this.submissionDir(submissionId)).catch((error) => {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== "ENOENT" && code !== "ENOTEMPTY" && code !== "EEXIST") throw error;
    });
  }

  /** Remove crash-left copy temporaries. Call with the submission's publish lock held. */
  async removeTemporaryFiles(submissionId: number): Promise<void> {
    const dir = this.submissionDir(submissionId);
    const entries = await readdir(dir, { withFileTypes: true }).catch((error: unknown) => {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    });
    for (const entry of entries) {
      if (entry.isFile() && entry.name.startsWith(".tmp-")) {
        await unlink(join(dir, entry.name)).catch((error: unknown) => {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        });
      }
    }
  }

  /**
   * Remove every private file of one submission. Idempotent and submission-scoped; this is the
   * lifecycle seam adapters call when a submission record is cleaned up (v2 §7.2.3). The runtime
   * itself has no production submission-record cleanup caller today.
   */
  async removeSubmission(submissionId: number): Promise<void> {
    await rm(this.submissionDir(submissionId), { recursive: true, force: true });
  }
}
