/**
 * OpenAI Agents SDK harness adapter (spike). Public entry point.
 *
 * Two factories are exported under distinct names:
 *
 * - `createOpenAISpikeHarnessAdapter(options)` — the original spike factory
 *   (`OpenAIAdapterOptions -> OpenAIHarnessAdapter`). It is what the self-contained
 *   `server.ts` and the adapter test suite use.
 * - `createOpenAIHarnessAdapter(options)` — the framework-facing factory
 *   (`{harnessId?, env?, workspaceRoot?} -> FrameworkCompatibleAdapter`). It is the exact export
 *   name the framework's dynamic loader resolves for `VELA_HARNESS_ADAPTER=openai-agents`, and it
 *   returns the structural `HarnessAdapter` seam surface without importing the seam module.
 *
 * `createOpenAIHarnessServer` is a self-contained envelope for running/testing the spike without
 * the shared framework server.
 */

export {
  createOpenAISpikeHarnessAdapter,
  AdapterHttpError,
  BusyError,
  UnsupportedError,
  NotFoundError,
  BadRequestError,
  WAKE_NO_STATE_REASON,
  WAKE_RESTORE_FAILED_PREFIX,
  computeConfigDigest,
} from "./adapter.js";
export {
  createOpenAIHarnessAdapter,
  frameworkSubmissionView,
  type CreateFrameworkAdapterOptions,
  type FrameworkAdapterHealth,
  type FrameworkCompatibleAdapter,
  type FrameworkSubmission,
  type FrameworkSubmissionStatus,
} from "./framework-adapter.js";
export {
  resolveConfig,
  parseApi,
  applyTracingPolicy,
  ConfigError,
  DEFAULT_INSTRUCTIONS,
  isDurableStateRoot,
  parseApprovalTools,
  resolveDurablePending,
  resolveStateRoot,
  type ResolvedConfig,
} from "./config.js";
export { FileSession, createFileSession } from "./session.js";
export {
  ConversationStore,
  FileSessionStore,
  FileWorkspaceStore,
  WorkspaceStore,
  KeyedLock,
  isValidAggregateId,
  readJsonFile,
  readJsonl,
  readJsonlTolerant,
  writeJsonFile,
  serializeJsonl,
  atomicWrite,
  type JsonlReadResult,
  type StoredToolCall,
  type SubmissionIndex,
} from "./store.js";
export type {
  PersistenceError,
  PersistenceErrorReporter,
  SessionStore,
  StorageBackend,
  WorkspaceStore as WorkspaceStorePort,
} from "./storage.js";
export {
  createLocalTools,
  LOCAL_TOOL_NAMES,
  READ_MAX_LINES,
  READ_MAX_BYTES,
  BASH_MAX_LINES,
  BASH_MAX_BYTES,
  type CreateLocalToolsOptions,
  type LocalToolName,
} from "./tools.js";
export { createOpenAIHarnessServer, type OpenAIHarnessServer, type OpenAIHarnessServerOptions } from "./server.js";
export {
  inputDigest,
  pendingArgumentsLimit,
  pendingKindForTool,
  toWirePending,
  unresolvedPending,
  PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES,
  type CheckpointPhase,
  type PendingDecision,
  type PendingEntry,
  type ReceiptEntry,
  type RunCheckpoint,
} from "./pending.js";
export * from "./types.js";
