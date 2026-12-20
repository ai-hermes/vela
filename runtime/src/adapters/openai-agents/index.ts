/**
 * OpenAI Agents SDK harness adapter (spike). Public entry point.
 *
 * The framework agent should import `createOpenAIHarnessAdapter` and wire its methods into the
 * shared runtime server selected by `VELA_HARNESS_ADAPTER=openai-agents`. `createOpenAIHarnessServer`
 * is a self-contained envelope for running/testing the adapter without the shared server.
 */

export {
  createOpenAIHarnessAdapter,
  AdapterHttpError,
  BusyError,
  UnsupportedError,
  NotFoundError,
  BadRequestError,
  WAKE_UNSUPPORTED_MESSAGE,
} from "./adapter.js";
export {
  resolveConfig,
  parseApi,
  applyTracingPolicy,
  ConfigError,
  DEFAULT_INSTRUCTIONS,
  type ResolvedConfig,
} from "./config.js";
export { FileSession, createFileSession } from "./session.js";
export {
  ConversationStore,
  WorkspaceStore,
  KeyedLock,
  isValidAggregateId,
  readJsonFile,
  readJsonl,
  writeJsonFile,
  serializeJsonl,
  atomicWrite,
  type StoredToolCall,
  type SubmissionIndex,
} from "./store.js";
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
export * from "./types.js";
