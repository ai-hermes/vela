/**
 * `publish_artifact` for the reference `pi-durable` harness (D3a, `docs/agent-artifacts.md` §3–§4).
 * The tool copies a workspace file into the private {@link ArtifactStore}, hashes the copied bytes
 * and appends one durable record to a session document keyed by submission id, so `GET` and the
 * content endpoint read the same data after a restart. Crash/replay idempotency uses two identities:
 * - the task memo `vela.artifact-id` is written before the copy and is first-writer-wins, so a
 *   rerun after a crash reuses the same artifact id;
 * - the durable record carries `invocationKey` (`conversation:task:call`), so a rerun that lost
 *   the memo still finds the already-published record instead of appending a duplicate.
 */

import { basename, isAbsolute } from "node:path";
import type { Context } from "@earendil-works/chord/context";
import {
  defineDocFamily,
  defineExtension,
  defineTool,
  LiveDoc,
  type Extension,
  type JsonObject,
  type ToolExecutionApi,
  type ToolExecutionResult,
  type ToolRegistration,
  type Tx,
} from "@earendil-works/pi-durable";
import { getOrThrow } from "@earendil-works/pi-durable/env";
import type { Harness } from "@earendil-works/pi-durable";
import {
  ARTIFACT_ID_PATTERN,
  ArtifactPublishError,
  ArtifactStore,
  artifactLimits,
  inferMediaType,
  newArtifactId,
  validateArtifactName,
  validateMediaType,
  type ArtifactPublishResult,
} from "./artifact-store.js";
import { ownerFromLive } from "./pending.js";
import { ARTIFACTS_MAX_ITEMS, type ArtifactRef } from "./protocol.js";
import { normalizeToolPathInput } from "./tool-path.js";
import { WorkspaceBoundaryError, assertWithinWorkspace } from "./workspace-boundary.js";

export const PUBLISH_ARTIFACT_TOOL_NAME = "publish_artifact";
const ARTIFACT_ID_MEMO = "vela.artifact-id";

export const PUBLISH_ARTIFACT_PARAMETERS = {
  type: "object",
  properties: {
    path: { type: "string", minLength: 1, maxLength: 4096 },
    name: { type: "string", minLength: 1, maxLength: 1024 },
    mediaType: { type: "string", minLength: 1, maxLength: 255 },
  },
  required: ["path"],
  additionalProperties: false,
} as const;

/** One durable published-artifact record (private file location is store-relative). */
export interface StoredArtifact {
  [key: string]: string | number;
  artifactId: string;
  invocationKey: string;
  name: string;
  mediaType: string;
  size: number;
  digest: string;
  file: string;
  createdAt: number;
}

/** Session document holding the published artifacts of one submission, in publish order. */
export const ArtifactDoc = defineDocFamily<JsonObject, null>({
  kind: "vela.artifacts",
  version: 1,
  scope: "session",
  family: true,
  initial: () => ({ artifacts: [] }),
  checkpointWhen: () => true,
});

type ArtifactIdMemo = { artifactId: string; invocationKey: string };

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isStoredArtifact(value: unknown): value is StoredArtifact {
  if (!isPlainObject(value)) return false;
  return typeof value.artifactId === "string" && ARTIFACT_ID_PATTERN.test(value.artifactId)
    && typeof value.invocationKey === "string"
    && typeof value.name === "string"
    && typeof value.mediaType === "string"
    && typeof value.size === "number" && Number.isSafeInteger(value.size) && value.size >= 0
    && typeof value.digest === "string"
    && typeof value.file === "string"
    && typeof value.createdAt === "number" && Number.isFinite(value.createdAt);
}

/** Parse the durable document defensively; a malformed entry is skipped rather than trusted. */
function readArtifacts(value: unknown): StoredArtifact[] {
  const raw = isPlainObject(value) ? value.artifacts : undefined;
  return Array.isArray(raw) ? raw.filter(isStoredArtifact) : [];
}

function errorResult(code: string, message: string): ToolExecutionResult {
  return {
    isError: true,
    output: [{ type: "text", text: `${code}: ${message}` }],
    diagnostics: [{ severity: "error", code, message }],
  };
}

/** Public §7.2/§4.1 reference for one stored record. */
export function publishedArtifactRef(record: StoredArtifact): ArtifactRef {
  return {
    uri: `vela-runtime-artifact:${record.artifactId}`,
    name: record.name,
    mediaType: record.mediaType,
    size: record.size,
    digest: record.digest,
  };
}

/** All artifacts published by one submission, in publish order. */
export async function listPublishedArtifacts(
  harness: Harness,
  submissionId: number,
  context: Context,
): Promise<StoredArtifact[]> {
  const doc = await harness.snapshot(ArtifactDoc, String(submissionId), context);
  return readArtifacts(doc);
}

/** One artifact of one submission, or undefined when the id is unknown. */
export async function findPublishedArtifact(
  harness: Harness,
  submissionId: number,
  artifactId: string,
  context: Context,
): Promise<StoredArtifact | undefined> {
  if (!ARTIFACT_ID_PATTERN.test(artifactId)) return undefined;
  const records = await listPublishedArtifacts(harness, submissionId, context);
  return records.find((record) => record.artifactId === artifactId);
}

function storedBytes(records: readonly StoredArtifact[]): number {
  return records.reduce((total, record) => (
    Number.isSafeInteger(record.size) && record.size >= 0 ? total + record.size : total
  ), 0);
}

/**
 * Core publish operation, exported for focused replay/limit tests. `api` is the pi-durable tool
 * execution api; the function only uses its snapshot/commit/memo/env/identity surface.
 */
export async function publishArtifact(
  store: ArtifactStore,
  limits: { maxBytes: number; maxTotalBytes: number },
  api: ToolExecutionApi,
  rawArgs: unknown,
  context: Context,
): Promise<ToolExecutionResult> {
  const args = isPlainObject(rawArgs) ? rawArgs : {};
  const path = args.path;
  if (typeof path !== "string" || path === "") {
    throw new ArtifactPublishError("invalid_path", "path must be a non-empty string");
  }
  if (isAbsolute(path)) {
    throw new ArtifactPublishError("invalid_path", "path must be relative to the workspace root");
  }
  const env = api.env;
  if (!env) throw new ArtifactPublishError("workspace_unavailable", "no workspace is available");
  const requested = getOrThrow(await env.absolutePath(normalizeToolPathInput(path), context));
  const sourcePath = await assertWithinWorkspace(env.cwd, requested);
  if (args.name !== undefined && typeof args.name !== "string") {
    throw new ArtifactPublishError("invalid_name", "name must be a string");
  }
  if (args.mediaType !== undefined && typeof args.mediaType !== "string") {
    throw new ArtifactPublishError("invalid_media_type", "mediaType must be a string");
  }
  const name = validateArtifactName(args.name ?? basename(sourcePath));
  const mediaType = validateMediaType(args.mediaType ?? inferMediaType(name));

  const live = await api.snapshot(LiveDoc, api.conversationId, context);
  const submissionId = ownerFromLive(live);
  if (submissionId === null) {
    throw new ArtifactPublishError("no_active_submission", "no active submission owns this tool call");
  }
  const docKey = String(submissionId);
  const invocationKey = `${api.conversationId}:${api.taskId}:${api.callId}`;
  const existingDoc = await api.snapshot(ArtifactDoc, docKey, context);
  const records = readArtifacts(existingDoc);
  const prior = records.find((record) => record.invocationKey === invocationKey);
  if (prior !== undefined) {
    return {
      output: [{
        type: "text",
        text: JSON.stringify({
          artifactId: prior.artifactId,
          name: prior.name,
          mediaType: prior.mediaType,
          size: prior.size,
          digest: prior.digest,
        }),
      }],
    };
  }

  // Memoize the artifact id before the copy: a replay after a crash reuses it, so the same private
  // file is overwritten instead of leaving an orphan under a second id.
  const memo = await api.memo<ArtifactIdMemo>(
    ARTIFACT_ID_MEMO,
    { artifactId: newArtifactId(), invocationKey },
    context,
  );
  let artifactId = ARTIFACT_ID_PATTERN.test(memo.artifactId) ? memo.artifactId : newArtifactId();
  const usedIds = new Set(records.map((record) => record.artifactId));
  while (usedIds.has(artifactId)) artifactId = newArtifactId();

  if (records.length >= ARTIFACTS_MAX_ITEMS) {
    throw new ArtifactPublishError(
      "too_many_artifacts",
      `a submission may publish at most ${ARTIFACTS_MAX_ITEMS} artifacts`,
    );
  }
  const existingBytes = storedBytes(records);
  if (existingBytes >= limits.maxTotalBytes) {
    throw new ArtifactPublishError(
      "artifact_total_too_large",
      `published artifacts already fill the ${limits.maxTotalBytes}-byte submission limit`,
    );
  }
  const maxBytes = Math.min(limits.maxBytes, limits.maxTotalBytes - existingBytes);
  let published: ArtifactPublishResult;
  try {
    published = await store.publish({ submissionId, artifactId, sourcePath, maxBytes });
  } catch (error) {
    if (error instanceof ArtifactPublishError
      && error.code === "artifact_too_large"
      && maxBytes < limits.maxBytes) {
      throw new ArtifactPublishError(
        "artifact_total_too_large",
        `artifact exceeds the remaining ${maxBytes}-byte submission limit`,
      );
    }
    throw error;
  }

  const record: StoredArtifact = {
    artifactId,
    invocationKey,
    name,
    mediaType,
    size: published.size,
    digest: published.digest,
    file: published.file,
    createdAt: api.now(),
  };
  let committed: StoredArtifact;
  try {
    committed = await api.commit(async (tx: Tx) => {
      const doc = await tx.doc(ArtifactDoc, docKey, null);
      const current = readArtifacts(doc);
      const winner = current.find((entry) => entry.invocationKey === invocationKey);
      if (winner !== undefined) return winner;
      if (current.length >= ARTIFACTS_MAX_ITEMS) {
        throw new ArtifactPublishError(
          "too_many_artifacts",
          `a submission may publish at most ${ARTIFACTS_MAX_ITEMS} artifacts`,
        );
      }
      if (storedBytes(current) + record.size > limits.maxTotalBytes) {
        throw new ArtifactPublishError(
          "artifact_total_too_large",
          `artifact exceeds the remaining ${limits.maxTotalBytes}-byte submission limit`,
        );
      }
      doc.artifacts = [...current, record];
      return record;
    }, context);
  } catch (error) {
    await store.remove(submissionId, artifactId).catch(() => undefined);
    throw error;
  }
  // A concurrent/replayed invocation won the durable record; drop this attempt's bytes.
  if (committed.artifactId !== artifactId) {
    await store.remove(submissionId, artifactId).catch(() => undefined);
  }
  return {
    output: [{
      type: "text",
      text: JSON.stringify({
        artifactId: committed.artifactId,
        name: committed.name,
        mediaType: committed.mediaType,
        size: committed.size,
        digest: committed.digest,
      }),
    }],
  };
}

/**
 * The `vela.artifacts` extension: one replay-safe `publish_artifact` tool. Installed before the
 * tool-audit extension so publishes appear in retained tool history like every other tool.
 */
export function createArtifactPublishExtension(): Extension {
  const store = new ArtifactStore();
  const limits = artifactLimits();
  return defineExtension({
    name: "vela.artifacts",
    tools: [defineTool({
      name: PUBLISH_ARTIFACT_TOOL_NAME,
      description:
        "Publish a file from the conversation workspace as a downloadable artifact. The file is "
        + "copied, so later workspace changes do not affect the published bytes. Returns "
        + "{artifactId, name, mediaType, size, digest}.",
      parameters: PUBLISH_ARTIFACT_PARAMETERS as unknown as object,
      replay: "safe",
      execute: async (args: unknown, api: ToolExecutionApi, context: Context) => {
        try {
          return await publishArtifact(store, limits, api, args, context);
        } catch (error) {
          if (error instanceof ArtifactPublishError) return errorResult(error.code, error.message);
          if (error instanceof WorkspaceBoundaryError) {
            return errorResult("path_outside_workspace", error.message);
          }
          throw error;
        }
      },
    } as unknown as ToolRegistration)],
  });
}
