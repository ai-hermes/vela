/**
 * Storage abstraction for the OpenAI Agents adapter (Phase 2).
 *
 * Phase 1 shipped a concrete local, file-backed durable directory. Phase 2 keeps that as the only
 * shipped backend but freezes the two seams a future external PostgreSQL backend slots into, so the
 * adapter never talks to `fs` directly:
 *
 * - {@link WorkspaceStore} — global identity: aggregate -> conversation, and the monotonic
 *   submission id allocator (`conversations.json`, `submissions-index.json`).
 * - {@link SessionStore} — one conversation's durable state: submissions, retained tool records,
 *   the conversation history and the serialized `RunState` checkpoints.
 *
 * The concrete file implementation lives in `store.ts` (`FileWorkspaceStore` / `FileSessionStore`,
 * exported under the legacy `WorkspaceStore` / `ConversationStore` names). A future
 * `PgWorkspaceStore` / `PgSessionStore` implements the same interfaces; the adapter is constructed
 * with a {@link StorageBackend} so the swap is a wiring change, not an adapter rewrite.
 *
 * Writes that fail must never be swallowed: callers report through
 * {@link PersistenceErrorReporter}. This is a correctness signal (history/checkpoint loss), not a
 * best-effort log line.
 */

import type { ProtocolObject, ToolCallRecord } from "../../protocol.js";
import type { RunCheckpoint } from "./pending.js";
import type { CapturedToolCall, SubmissionRecord } from "./types.js";
import type { ToolAuditSettlement } from "../../tool-audit-journal.js";

export type StoredToolAuditSettlement = ToolAuditSettlement & { identity: string };

export interface ToolExecutionStart {
  requestId: string;
  callId: string;
  agentName: string;
  name: string;
  arguments: ProtocolObject;
  originalArguments: string;
  originalArgumentsDigest: string;
  policy: "idempotent" | "retryable" | "requiresManualResolution";
  recoveryAttempts: number;
  automaticReruns: number;
}

type ToolExecutionMetadata = { startedAt: number; idempotencyKey: string | null };
export type ToolExecutionRecord = ToolExecutionStart & ToolExecutionMetadata & { callIdentity: string } & (
  | { status: "started" }
  | { status: "abandoned" }
  | { status: "done" | "error"; result: CapturedToolCall }
);

/** Private durable metadata for one OpenAI Agents `publish_artifact` invocation. */
export interface StoredArtifact {
  artifactId: string;
  invocationKey: string;
  name: string;
  mediaType: string;
  size: number;
  digest: string;
  file: string;
  createdAt: number;
}

/** Human-readable description of what was being persisted when a write failed. */
export interface PersistenceError {
  /** A stable operation name, e.g. `appendToolRecord` or `writeRunState`. */
  operation: string;
  error: Error;
  /** File path affected, when the backend has one. */
  path?: string;
}

/** Callback used to surface a persistence failure. Must not throw. */
export type PersistenceErrorReporter = (failure: PersistenceError) => void;

/**
 * One conversation's durable state. The file backend is `FileSessionStore`; an external PG backend
 * would implement the same methods over a `session_state` / `tool_records` table family.
 */
export interface SessionStore {
  /** The agent working directory for this conversation (the tools' `cwd`). */
  readonly cwd: string;
  /**
   * Opaque reference to this conversation's history. The file backend returns the JSONL path; a PG
   * backend would return a stable key it maps to its history table.
   */
  readonly sessionFile: string;
  /** Create the directories the store needs. Idempotent. */
  ensure(): Promise<void>;
  readSubmissions(): Promise<SubmissionRecord[]>;
  upsertSubmission(record: SubmissionRecord): Promise<void>;
  /**
   * Replace a stored submission. With `onlyIfActive`, the write is skipped when the stored record is
   * terminal (`done`/`error`/`unanswered`); legacy `interrupted` degradations are terminal unless
   * `allowInterrupted` is set (durable-pending resumable runs). This is the fencing primitive that
   * keeps a crashed/duplicate run from clobbering a newer finalizer.
   *
   * @returns `true` when the record was written, `false` when the compare-and-set skipped it.
   */
  updateSubmission(
    record: SubmissionRecord,
    options?: { onlyIfActive?: boolean; allowInterrupted?: boolean },
  ): Promise<boolean>;
  findByRequestId(requestId: string): Promise<SubmissionRecord | undefined>;
  findBySubmissionId(submissionId: number): Promise<SubmissionRecord | undefined>;
  /** Append one retained tool record (dedup by `callId` is the caller's concern). */
  appendToolRecord(submissionId: number, record: ToolCallRecord): Promise<void>;
  /** Read the retained tool records for one submission, oldest first. */
  readToolRecords(submissionId: number): Promise<ToolCallRecord[]>;
  readToolExecutions(submissionId: number): Promise<ToolExecutionRecord[]>;
  readToolAuditSettlements(submissionId: number): Promise<StoredToolAuditSettlement[]>;
  saveToolAuditSettlement(submissionId: number, settlement: StoredToolAuditSettlement): Promise<void>;
  /** Compare-and-set a started record before another body invocation or abandonment. */
  updateStartedExecution(submissionId: number, before: ToolExecutionRecord, after: ToolExecutionRecord): Promise<boolean>;
  /** Return or commit this invocation's record. Undefined means legacy history already settled it. */
  startToolExecution(
    submissionId: number,
    start: ToolExecutionStart,
    metadataFor: (callIdentity: string) => ToolExecutionMetadata,
    hasRetainedResult?: boolean,
  ): Promise<ToolExecutionRecord | undefined>;
  /** Commit the first result for a started execution. */
  settleToolExecution(
    submissionId: number, callIdentity: string, result: CapturedToolCall & { status: "done" | "error" },
  ): Promise<void>;
  /** Published artifacts of one submission, in publish order, outside the run checkpoint. */
  readArtifacts(submissionId: number): Promise<StoredArtifact[]>;
  /**
   * Atomically deduplicate and append one artifact. The caller holds the submission lock and
   * removes copied bytes if this operation fails.
   */
  appendArtifact(submissionId: number, artifact: StoredArtifact): Promise<StoredArtifact>;
  /** Delete artifact metadata before the retention caller removes the submission record. */
  deleteArtifacts(submissionId: number): Promise<void>;
  /** Persist the single durable checkpoint (RunState + pending + receipts) atomically. */
  writeCheckpoint(submissionId: number, checkpoint: RunCheckpoint): Promise<void>;
  /** Read the checkpoint for one submission, or `undefined` when none exists. */
  readCheckpoint(submissionId: number): Promise<RunCheckpoint | undefined>;
  /**
   * Atomic compare-and-swap on the checkpoint version. `expectedVersion` is `0` when no checkpoint
   * file exists yet. Returns `false` (without writing) when the stored version differs.
   */
  compareAndSwapCheckpoint(
    submissionId: number,
    expectedVersion: number,
    checkpoint: RunCheckpoint,
  ): Promise<boolean>;
  /** Legacy single-file RunState helpers kept for pre-checkpoint state migration/tests. */
  writeRunState(submissionId: number, serialized: string): Promise<void>;
  readRunState(submissionId: number): Promise<string | undefined>;
}

/**
 * Global (workspace-level) identity and allocation. The file backend is `FileWorkspaceStore`.
 */
export interface WorkspaceStore {
  /** Resolve (and create on first use) the conversation id for an aggregate id. */
  resolveConversation(aggregateId: string, conversationId: string): Promise<void>;
  conversationFor(aggregateId: string): Promise<string | undefined>;
  /** Allocate a globally unique submission id and bind it to its conversation. */
  allocateSubmission(conversationId: string): Promise<number>;
  conversationOfSubmission(submissionId: number): Promise<string | undefined>;
  /**
   * Every admitted submission's `{ submissionId, conversationId }`, oldest first. Used by `wake` to
   * find unfinished runs without assuming the file layout.
   */
  listSubmissionRefs(): Promise<Array<{ submissionId: number; conversationId: string }>>;
}

/**
 * The two factories the adapter needs. A PG backend supplies the same pair; the adapter never
 * assumes `fs`.
 */
export interface StorageBackend {
  workspaceStore(): WorkspaceStore;
  sessionStore(conversationId: string): SessionStore;
}
