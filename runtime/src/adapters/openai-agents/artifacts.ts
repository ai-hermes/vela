/** OpenAI Agents integration for v2 §7.2 `publish_artifact` (D3b). */

import { createHash } from "node:crypto";
import { basename, isAbsolute, resolve } from "node:path";
import { tool, type FunctionTool } from "@openai/agents";
import {
  ARTIFACT_ID_PATTERN,
  ArtifactPublishError,
  ArtifactStore,
  inferMediaType,
  validateArtifactName,
  validateMediaType,
} from "../../artifact-store.js";
import {
  ARTIFACTS_MAX_ITEMS,
  type ArtifactRef,
  type ProtocolJson,
  type ProtocolObject,
  type ToolCallRecord,
} from "../../protocol.js";
import { normalizeToolPathInput } from "../../tool-path.js";
import { assertWithinWorkspace, WorkspaceBoundaryError } from "../../workspace-boundary.js";
import type { SessionStore, StoredArtifact } from "./storage.js";
import type { CapturedToolCall, ToolCallSink } from "./types.js";

export const PUBLISH_ARTIFACT_TOOL_NAME = "publish_artifact";

const PARAMETERS = {
  type: "object",
  properties: {
    path: { type: "string", minLength: 1, maxLength: 4096 },
    name: { type: "string", minLength: 1, maxLength: 1024 },
    mediaType: { type: "string", minLength: 1, maxLength: 255 },
  },
  required: ["path"],
  additionalProperties: false,
} as const;

interface ToolOutcome {
  output: string;
  details?: ProtocolJson;
  isError?: boolean;
  error?: string;
}

function argumentsOf(input: unknown): Record<string, unknown> {
  return typeof input === "object" && input !== null && !Array.isArray(input)
    ? input as Record<string, unknown>
    : {};
}

function outputText(parts: readonly { type: string; text?: string }[]): string {
  return parts.filter((part) => part.type === "text").map((part) => part.text ?? "").join("");
}

function publicResult(record: StoredArtifact): string {
  return JSON.stringify({
    artifactId: record.artifactId,
    name: record.name,
    mediaType: record.mediaType,
    size: record.size,
    digest: record.digest,
  });
}

/** Public §7.2.2 refs. Private file locations and invocation identities never cross the wire. */
export async function publishedArtifactRefs(
  store: SessionStore,
  submissionId: number,
): Promise<ArtifactRef[]> {
  return (await store.readArtifacts(submissionId)).map((record) => ({
    uri: `vela-runtime-artifact:${record.artifactId}`,
    name: record.name,
    mediaType: record.mediaType,
    size: record.size,
    digest: record.digest,
  }));
}

/** Resolve content only through a record belonging to the requested submission. */
export async function publishedArtifactContent(
  store: SessionStore,
  artifactStore: ArtifactStore,
  submissionId: number,
  artifactId: string,
) {
  if (!ARTIFACT_ID_PATTERN.test(artifactId)) return undefined;
  const record = (await store.readArtifacts(submissionId))
    .find((entry) => entry.artifactId === artifactId);
  if (record === undefined) return undefined;
  const opened = await artifactStore.open(record.file);
  if (opened === undefined) return undefined;
  if (opened.size !== record.size) {
    opened.stream.destroy();
    throw new ArtifactPublishError("artifact_unavailable", "Artifact content is unavailable");
  }
  return {
    mediaType: record.mediaType,
    size: record.size,
    digest: record.digest,
    stream: opened.stream,
  };
}

export interface CreateArtifactPublishToolOptions {
  cwd: string;
  submissionId: number;
  sessionStore: SessionStore;
  artifactStore: ArtifactStore;
  limits: { maxBytes: number; maxTotalBytes: number };
  sink: ToolCallSink;
  lock: <T>(fn: () => Promise<T>) => Promise<T>;
  replay?: ReadonlyMap<string, ToolCallRecord>;
  now?: () => number;
}

/**
 * Build the tool. A stable invocation identity covers the crash window after the bytes are copied
 * but before the retained tool result is written: replay finds the durable metadata and returns
 * the same id without copying or appending again.
 */
export function createArtifactPublishTool(options: CreateArtifactPublishToolOptions): FunctionTool {
  const now = options.now ?? (() => Date.now());
  return tool({
    name: PUBLISH_ARTIFACT_TOOL_NAME,
    description:
      "Publish a workspace file as an immutable downloadable artifact. Later source changes do not "
      + "change the published bytes. Returns {artifactId,name,mediaType,size,digest}.",
    parameters: PARAMETERS as any,
    strict: false,
    async execute(input: unknown, _context, details) {
      // @openai/agents 0.24.0 supplies a required FunctionCallItem.callId here. A direct or
      // custom invocation without that identity cannot participate in safe replay deduplication.
      const call = details?.toolCall;
      if (!call || typeof call.callId !== "string" || call.callId === "") {
        return "invalid_tool_call_id: publish_artifact requires the SDK tool call ID";
      }
      const { callId } = call;
      const prior = options.replay?.get(callId);
      if (prior !== undefined && (prior.status === "done" || prior.status === "error")) {
        return outputText(prior.output);
      }
      const args = argumentsOf(input);
      const execution = await options.sink.start?.(call, args as ProtocolObject);
      if (execution?.result) return outputText(execution.result.output);
      const callIdentity = execution?.callIdentity ?? callId;
      const startedAt = execution?.startedAt ?? now();
      details?.signal?.throwIfAborted();
      let outcome: ToolOutcome;
      try {
        const body = () => options.lock(async () => {
          const invocationKey = `${options.submissionId}:${callIdentity}`;
          const records = await options.sessionStore.readArtifacts(options.submissionId);
          const replay = records.find((record) => record.invocationKey === invocationKey);
          if (replay !== undefined) {
            await options.artifactStore.removeTemporaryFiles(options.submissionId).catch(() => undefined);
            return { output: publicResult(replay) };
          }

          const path = args.path;
          if (typeof path !== "string" || path === "") {
            throw new ArtifactPublishError("invalid_path", "path must be a non-empty string");
          }
          if (isAbsolute(path)) {
            throw new ArtifactPublishError("invalid_path", "path must be relative to the workspace root");
          }
          if (args.name !== undefined && typeof args.name !== "string") {
            throw new ArtifactPublishError("invalid_name", "name must be a string");
          }
          if (args.mediaType !== undefined && typeof args.mediaType !== "string") {
            throw new ArtifactPublishError("invalid_media_type", "mediaType must be a string");
          }
          const sourcePath = await assertWithinWorkspace(
            options.cwd,
            resolve(options.cwd, normalizeToolPathInput(path)),
          );
          const name = validateArtifactName(args.name ?? basename(sourcePath));
          const mediaType = validateMediaType(args.mediaType ?? inferMediaType(name));
          if (records.length >= ARTIFACTS_MAX_ITEMS) {
            throw new ArtifactPublishError("too_many_artifacts", "a submission may publish at most 64 artifacts");
          }
          const existingBytes = records.reduce((total, record) => total + record.size, 0);
          if (existingBytes >= options.limits.maxTotalBytes) {
            throw new ArtifactPublishError("artifact_total_too_large", "the submission byte limit is full");
          }
          const maxBytes = Math.min(options.limits.maxBytes, options.limits.maxTotalBytes - existingBytes);
          // The stable id makes a crash-before-metadata replay overwrite the same private path.
          const artifactId = `art_${createHash("sha256").update(invocationKey).digest("hex").slice(0, 32)}`;
          if (records.some((record) => record.artifactId === artifactId)) {
            throw new ArtifactPublishError("artifact_id_conflict", "artifact id collision");
          }
          let published;
          try {
            published = await options.artifactStore.publish({
              submissionId: options.submissionId,
              artifactId,
              sourcePath,
              maxBytes,
            });
          } catch (error) {
            if (error instanceof ArtifactPublishError
              && error.code === "artifact_too_large" && maxBytes < options.limits.maxBytes) {
              throw new ArtifactPublishError(
                "artifact_total_too_large",
                `artifact exceeds the remaining ${maxBytes}-byte submission limit`,
              );
            }
            if (error instanceof ArtifactPublishError) throw error;
            throw new ArtifactPublishError("artifact_publish_failed", "unable to copy the artifact");
          }
          const record: StoredArtifact = {
            artifactId,
            invocationKey,
            name,
            mediaType,
            size: published.size,
            digest: published.digest,
            file: published.file,
            createdAt: now(),
          };
          let committed: StoredArtifact;
          try {
            committed = await options.sessionStore.appendArtifact(options.submissionId, record);
          } catch (error) {
            await options.artifactStore.remove(options.submissionId, artifactId).catch(() => undefined);
            throw error;
          }
          if (committed.artifactId !== artifactId) {
            await options.artifactStore.remove(options.submissionId, artifactId).catch(() => undefined);
          }
          await options.artifactStore.removeTemporaryFiles(options.submissionId).catch(() => undefined);
          return { output: publicResult(committed) };
        });
        outcome = await (execution?.run(body) ?? body());
      } catch (error) {
        if (error instanceof ArtifactPublishError) {
          outcome = { output: `${error.code}: ${error.message}`, isError: true, error: error.message };
        } else if (error instanceof WorkspaceBoundaryError) {
          outcome = { output: `path_outside_workspace: ${error.message}`, isError: true, error: error.message };
        } else {
          details?.signal?.throwIfAborted();
          // Match the SDK's default message while retaining the error result.
          const message = "An error occurred while running the tool.";
          outcome = { output: message, isError: true, error: message };
        }
      }
      const endedAt = now();
      await options.sink.settle({
        callId,
        name: PUBLISH_ARTIFACT_TOOL_NAME,
        arguments: args as unknown as ProtocolObject,
        status: outcome.isError === true ? "error" : "done",
        isError: outcome.isError === true,
        error: outcome.error ?? null,
        output: [{ type: "text", text: outcome.output }],
        ...(outcome.details === undefined ? {} : { details: outcome.details }),
        startedAt,
        endedAt,
        durationMs: Math.max(0, endedAt - startedAt),
      }, callIdentity);
      return outcome.output;
    },
  });
}
