/**
 * `createOpenAISpikeHarnessAdapter` — the Runtime Protocol v1 harness surface on top of the OpenAI
 * Agents SDK (`@openai/agents@0.24.0`).
 *
 * What this adapter is faithful about:
 * - one `Runner.run(..., { stream: true })` per submission, mapped to the protocol `progress` SSE
 *   snapshot (full replacement, not deltas) and to retained `ToolCallRecord`s;
 * - a durable local directory (Stage 1 of the storage plan) reached only through the
 *   `WorkspaceStore`/`SessionStore` seams in `storage.ts`, so a future PG backend is a wiring change;
 * - conversation memory managed by the adapter (not the SDK `Session`), because a session-bound
 *   `RunState` cannot be restored by the SDK — see `docs/runtime-adapter-openai-agents.md` §0.9;
 * - `RunState` checkpoints persisted at turn/tool boundaries, so `wake()` can resume an unfinished
 *   run; when no checkpoint exists or the SDK refuses to restore one, the submission is safely
 *   marked `interrupted` with a reason instead of being silently re-run;
 * - a per-submission replay guard that returns a retained tool result instead of repeating a tool
 *   side effect after a crash (`at-least-once`, never `exactly-once`);
 * - tracing is disabled and never exported (decision C①).
 *
 * What it honestly does not do (declared in `capabilities()` and the design doc): nested
 * `agent.asTool` calls, hosted tools, handoffs, approvals/HITL, images, and exactly-once tool side
 * effects. Cancel is cooperative: the run `AbortController` is aborted and finalization settles the
 * submission `unanswered` with `reason:"aborted"`.
 */

import { createHash } from "node:crypto";
import {
  Agent,
  OpenAIProvider,
  RunState,
  Runner,
  extractAllTextOutput,
  type AgentInputItem,
  type FunctionCallItem,
  type FunctionCallResultItem,
  type RunItem,
  type RunItemStreamEvent,
  type RunRawModelStreamEvent,
  type RunStreamEvent,
  type Usage,
} from "@openai/agents";
import {
  CALL_AGENT_TOOL_NAME,
  PROTOCOL_VERSION,
  WAIT_FOR_EVENT_TOOL_NAME,
  validateConfigRef,
  type ArtifactRef,
  type CancelRequest,
  type CancelState,
  type Capabilities,
  type ConfigRef,
  type InputKind,
  type InputRequest,
  type PendingInput,
  type ProtocolJson,
  type ProtocolObject,
  type ToolCallContent,
  type RunUsage,
  type ToolCallDiagnostic,
  type ToolCallPage,
  type ToolCallRecord,
} from "../../protocol.js";
import {
  callAgentArtifactsError,
  extractResultArtifacts,
  mergeArtifacts,
  validateResultInputArtifacts,
  validatedArtifacts,
} from "../../artifacts.js";
import {
  DEFAULT_TOOL_PAGE_LIMIT,
  MAX_TOOL_PAGE_LIMIT,
  MIN_TOOL_PAGE_LIMIT,
  boundToolCallRecord,
  decodeToolCursor,
  paginateByStartedAt,
} from "../../tool-audit.js";
import {
  applyTracingPolicy,
  resolveConfig,
  resolveDurablePending,
  type ResolvedConfig,
} from "./config.js";
import { createFileSession, FileSession } from "./session.js";
import { FileSessionStore, FileWorkspaceStore, isValidAggregateId } from "./store.js";
import type {
  PersistenceError,
  PersistenceErrorReporter,
  SessionStore,
  StorageBackend,
  WorkspaceStore,
} from "./storage.js";
import {
  inputDigest,
  isPlainObject,
  mergePending,
  pendingArgumentsLimit,
  pendingIdForCall,
  pendingKindForTool,
  sameStringList,
  serializedArgumentBytes,
  stableStringify,
  toWirePending,
  unresolvedPending,
  type CheckpointPhase,
  type PendingDecision,
  type PendingEntry,
  type RunCheckpoint,
} from "./pending.js";
import { createNeutralTools } from "./pending-tools.js";
import { createLocalTools, LOCAL_TOOL_NAMES } from "./tools.js";
import {
  OPENAI_HARNESS,
  type AdapterHealth,
  type CapturedToolCall,
  type OpenAIAdapterOptions,
  type OpenAIHarnessAdapter,
  type ProgressFeed,
  type ProgressListeners,
  type ProgressSnapshot,
  type ProgressTool,
  type SubmissionRecord,
  type SubmissionState,
  type SubmissionStatus,
  type SubmitResult,
} from "./types.js";

/** An HTTP-mappable adapter error. `status` is used by the self-contained server. */
export class AdapterHttpError extends Error {
  constructor(
    public readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "AdapterHttpError";
  }
}

/** 409: the adapter still has in-flight work. */
export class BusyError extends AdapterHttpError {
  constructor(message = "Work remains; no external wake scheduler is configured") {
    super(409, message);
    this.name = "BusyError";
  }
}

/** 501: the operation is not implemented. Kept for the framework error-name mapping. */
export class UnsupportedError extends AdapterHttpError {
  constructor(message: string) {
    super(501, message);
    this.name = "UnsupportedError";
  }
}

export class NotFoundError extends AdapterHttpError {
  constructor(message = "submission not found") {
    super(404, message);
    this.name = "NotFoundError";
  }
}

export class BadRequestError extends AdapterHttpError {
  constructor(message: string) {
    super(400, message);
    this.name = "BadRequestError";
  }
}

/** One in-flight (or just-finished) run, the source of live progress snapshots. */
interface LiveRun {
  submission: SubmissionRecord;
  text: string;
  thinking: string;
  tools: Map<string, ProgressTool>;
  listeners: Set<ProgressListeners>;
  ended: boolean;
  /** True only for a user-requested v2 cancel; close/shutdown must not look like cancel. */
  cancelRequested: boolean;
  shutdownRequested: boolean;
  abort: AbortController;
  sequence: number;
  signature: string;
  completion: Promise<void>;
  /** Set for runs launched by startup/wake/input recovery (not fresh submit). */
  recovered: boolean;
  /** Live provisional pending entries while the SDK is still in the current run. */
  livePending: Map<string, PendingEntry>;
  /** Final pending snapshot used for the interrupted progress frame. */
  finalPendingInputs?: PendingInput[];
  /** Call ids that already have a persisted decision (so resume does not re-register them). */
  decidedCallIds: ReadonlySet<string>;
}

function abortError(run: LiveRun): string {
  if (run.cancelRequested) return "aborted";
  if (run.shutdownRequested) return "shutdown";
  return "run aborted";
}

/**
 * The subset of `StreamedRunResult` the adapter uses. Declared structurally so the stream helpers do
 * not have to thread the SDK's generic context/agent parameters.
 */
type StreamedRun = AsyncIterable<RunStreamEvent> & {
  readonly state: {
    toString(): string;
    readonly usage: Usage;
    readonly history: AgentInputItem[];
    getInterruptions(): unknown[];
    approve(item: unknown): void;
    reject(item: unknown, options?: { message?: string }): void;
  };
  readonly newItems: RunItem[];
  readonly finalOutput: unknown;
  readonly interruptions?: readonly unknown[];
  readonly completed: Promise<void>;
};

const DEFAULT_AGGREGATE_ID = "default";
// The SDK agent is a single generic coding agent; conversation identity comes from the session file.
const AGENT_NAME = "vela";

interface ToolRuntime {
  replay?: ReadonlyMap<string, ToolCallRecord>;
  overrides?: ReadonlyMap<string, ProtocolObject>;
  injections?: ReadonlyMap<string, PendingDecision>;
  decidedCallIds?: ReadonlySet<string>;
}

function toolNamesForConfig(config: ResolvedConfig): string[] {
  return [
    ...LOCAL_TOOL_NAMES,
    ...(config.durablePending ? [CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME] : []),
  ];
}

/** Stable digest of the adapter's run configuration (used unless a §7.3 config digest is echoed). */
export function computeConfigDigest(config: ResolvedConfig): string {
  const payload = {
    agentName: AGENT_NAME,
    toolNames: toolNamesForConfig(config),
    model: config.model,
    api: config.api,
    baseURL: config.baseURL,
    instructions: config.instructions,
    approvalTools: [...config.approvalTools].sort(),
  };
  return `sha256:${createHash("sha256").update(stableStringify(payload)).digest("hex")}`;
}

function checkpointDigestFor(_record: SubmissionRecord, config: ResolvedConfig): string {
  // Always derive the digest from the actual adapter configuration. The §7.3 `config` ref on the
  // submission is only echoed back to the control plane; comparing it with itself on resume would
  // make config drift undetectable.
  return computeConfigDigest(config);
}

function isTerminalStatus(status: SubmissionRecord["status"]): boolean {
  return status === "done" || status === "error" || status === "unanswered";
}

/** Shared state rule for live runs and durable checkpoints (§4.1). */
function submissionRunState(
  pendingCount: number,
  tools: Iterable<ProgressTool>,
): ProgressSnapshot["state"] {
  if (pendingCount === 0) return "running";
  let executing = false;
  for (const tool of tools) {
    if (tool.status === "running" || tool.status === "pending") {
      executing = true;
      break;
    }
  }
  return executing ? "running" : "interrupted";
}

function outputTextOf(parts: readonly ToolCallContent[]): string {
  let text = "";
  for (const part of parts) if (part.type === "text") text += part.text;
  return text;
}

interface InterruptionInfo {
  callId: string;
  name: string;
  kind: PendingEntry["kind"];
  arguments: ProtocolObject;
}

function interruptionInfo(item: unknown): InterruptionInfo {
  const value = item as {
    rawItem?: Record<string, unknown>;
    name?: string;
    arguments?: string;
    toolName?: string;
  };
  const raw = value.rawItem ?? {};
  const name =
    typeof value.name === "string" && value.name !== ""
      ? value.name
      : typeof raw.name === "string" && raw.name !== ""
        ? raw.name
        : typeof value.toolName === "string" && value.toolName !== ""
          ? value.toolName
          : "unknown";
  const callId =
    typeof raw.callId === "string" && raw.callId !== "" ? raw.callId : `${name}:local`;
  const rawArgs = raw.arguments ?? value.arguments;
  return {
    callId,
    name,
    kind: pendingKindForTool(name),
    arguments: parseArguments(rawArgs),
  };
}

function withinPendingArgumentsLimit(info: InterruptionInfo): boolean {
  return serializedArgumentBytes(info.arguments) <= pendingArgumentsLimit(info.kind);
}

function pendingEntryFromInfo(info: InterruptionInfo, at: number): PendingEntry {
  return {
    id: pendingIdForCall(info.callId),
    kind: info.kind,
    callId: info.callId,
    name: info.name,
    arguments: info.arguments,
    createdAt: at,
    expiresAt: null,
    decision: null,
  };
}

function decisionPayloadObject(decision: PendingDecision): Record<string, unknown> {
  return isPlainObject(decision.payload) ? decision.payload : {};
}

function applyDecisionToState(
  state: { approve(item: unknown): void; reject(item: unknown, options?: { message?: string }): void },
  item: unknown,
  pending: PendingEntry,
): void {
  const decision = pending.decision;
  if (!decision) return;
  const payload = decisionPayloadObject(decision);
  if (pending.kind === "tool_approval") {
    if (decision.kind === "approve") {
      state.approve(item);
      return;
    }
    if (decision.kind === "error") {
      const code = typeof payload.code === "string" && payload.code !== "" ? payload.code : "error";
      const message = typeof payload.message === "string" ? payload.message : "";
      state.reject(item, { message: message === "" ? `${code}:` : `${code}: ${message}` });
      return;
    }
    const reason =
      decision.kind === "reject" && typeof payload.reason === "string"
        ? payload.reason
        : "Tool execution was not approved.";
    state.reject(item, { message: reason });
    return;
  }
  if (decision.kind === "result" || decision.kind === "error") {
    state.approve(item);
    return;
  }
  state.reject(item, { message: `unsupported decision ${decision.kind}` });
}

function collectDecisionTables(checkpoint: RunCheckpoint): {
  overrides: Map<string, ProtocolObject>;
  injections: Map<string, PendingDecision>;
  decidedCallIds: Set<string>;
} {
  const overrides = new Map<string, ProtocolObject>();
  const injections = new Map<string, PendingDecision>();
  const decidedCallIds = new Set<string>();
  for (const pending of checkpoint.pending) {
    if (!pending.decision) continue;
    if (pending.callId !== null) decidedCallIds.add(pending.callId);
    if (pending.callId === null) continue;
    const payload = decisionPayloadObject(pending.decision);
    if (
      pending.kind === "tool_approval" &&
      pending.decision.kind === "approve" &&
      isPlainObject(payload.arguments)
    ) {
      overrides.set(pending.callId, payload.arguments as ProtocolObject);
    }
    if (
      (pending.kind === "subagent_call" || pending.kind === "event") &&
      (pending.decision.kind === "result" || pending.decision.kind === "error")
    ) {
      injections.set(pending.callId, pending.decision);
    }
  }
  return { overrides, injections, decidedCallIds };
}

/** Degradation reason when no `RunState` checkpoint was persisted before the process stopped. */
export const WAKE_NO_STATE_REASON =
  "no resumable RunState checkpoint was persisted before the process stopped";
/** Degradation reason prefix when the SDK refuses to restore the persisted checkpoint. */
export const WAKE_RESTORE_FAILED_PREFIX = "SDK RunState restore failed: ";

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function plainObject(value: unknown): ProtocolObject | undefined {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
  try {
    return JSON.parse(JSON.stringify(value)) as ProtocolObject;
  } catch {
    return undefined;
  }
}

function parseArguments(raw: unknown): ProtocolObject {
  if (typeof raw !== "string" || raw.trim() === "") return {};
  try {
    return plainObject(JSON.parse(raw)) ?? {};
  } catch {
    return {};
  }
}

function messageText(item: RunItemStreamEvent["item"]): string {
  const content = (item as { rawItem?: { content?: unknown } }).rawItem?.content;
  if (!Array.isArray(content)) return "";
  let text = "";
  for (const part of content) {
    if (part === null || typeof part !== "object") continue;
    const record = part as Record<string, unknown>;
    if (record.type === "output_text" && typeof record.text === "string") text += record.text;
    else if (record.type === "refusal" && typeof record.refusal === "string") text += record.refusal;
  }
  return text;
}

function contentText(captured: CapturedToolCall): string {
  let text = "";
  for (const part of captured.output) {
    if (part.type === "text") text += part.text;
  }
  return text;
}

function sumTokenDetails(details: unknown, keys: readonly string[]): number | undefined {
  const entries = Array.isArray(details)
    ? details
    : details !== null && typeof details === "object"
      ? [details]
      : [];
  let total = 0;
  let found = false;
  for (const entry of entries) {
    if (entry === null || typeof entry !== "object" || Array.isArray(entry)) continue;
    const record = entry as Record<string, unknown>;
    for (const key of keys) {
      const value = record[key];
      if (typeof value === "number" && Number.isFinite(value)) {
        total += value;
        found = true;
      }
    }
  }
  return found ? total : undefined;
}

/** Best-effort actual SDK model identifier; fall back to the configured model string. */
function effectiveModelName(model: unknown, fallback: string): string {
  if (typeof model === "string" && model.trim() !== "") return model;
  if (model !== null && typeof model === "object") {
    const record = model as Record<string, unknown>;
    for (const key of ["_model", "model", "modelId"]) {
      const value = record[key];
      if (typeof value === "string" && value.trim() !== "") return value;
    }
  }
  return fallback;
}

/** §7.1: aggregate the SDK's final run usage into the per-model protocol shape. */
export function runUsageFromSdk(usage: Usage | undefined, model: string): RunUsage[] | undefined {
  if (!usage) return undefined;
  const out: RunUsage = {
    model,
    inputTokens: usage.inputTokens,
    outputTokens: usage.outputTokens,
  };
  const cached = sumTokenDetails(usage.inputTokensDetails, ["cached_tokens", "cached_input_tokens"]);
  if (cached !== undefined && cached > 0) out.cachedInputTokens = cached;
  const reasoning = sumTokenDetails(usage.outputTokensDetails, ["reasoning_tokens"]);
  if (reasoning !== undefined && reasoning > 0) out.reasoningTokens = reasoning;
  if (typeof usage.requests === "number" && Number.isFinite(usage.requests)) out.requests = usage.requests;
  return [out];
}

function finalAnswer(newItems: RunItem[], finalOutput: unknown): string {
  if (typeof finalOutput === "string") return finalOutput;
  if (finalOutput !== undefined && finalOutput !== null) {
    try {
      return JSON.stringify(finalOutput);
    } catch {
      return String(finalOutput);
    }
  }
  return extractAllTextOutput(newItems);
}

/** The user turn the adapter appends to the persisted history for a submission. */
function userMessageItem(text: string): AgentInputItem {
  return {
    type: "message",
    role: "user",
    content: [{ type: "input_text", text }],
  } as unknown as AgentInputItem;
}

function isCheckpointEvent(event: RunStreamEvent): boolean {
  if (event.type !== "run_item_stream_event") return false;
  const item = (event as RunItemStreamEvent).item;
  return item.type === "tool_call_output_item" || item.type === "message_output_item";
}

function abortable<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | undefined> {
  if (signal.aborted) return Promise.resolve(undefined);
  return new Promise((resolve, reject) => {
    const onAbort = () => resolve(undefined);
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        if (signal.aborted) resolve(undefined);
        else reject(error);
      },
    );
  });
}

/**
 * Create the adapter. The returned object is the live harness; `open()` must be called before
 * `submit()`.
 */
export function createOpenAISpikeHarnessAdapter(options: OpenAIAdapterOptions = {}): OpenAIHarnessAdapter {
  const env = options.env ?? process.env;
  const now = options.now ?? (() => Date.now());
  const harnessId = options.harnessId ?? env.VELA_HARNESS_ID ?? OPENAI_HARNESS;
  const pendingEnabled = resolveDurablePending(options.durablePending, env);
  const persistenceReporter: PersistenceErrorReporter | undefined = options.onPersistenceError;
  let state: AdapterHealth["state"] = "closed";
  let config: ResolvedConfig | undefined;
  let storage: StorageBackend | undefined;
  let workspace: WorkspaceStore | undefined;
  let provider: OpenAIProvider | undefined;
  let model: Awaited<ReturnType<OpenAIProvider["getModel"]>> | undefined;
  let runner: Runner | undefined;
  let lastPersistenceError: PersistenceError | undefined;
  let tail: Promise<unknown> = Promise.resolve();

  const live = new Map<number, LiveRun>();
  const inFlightCancels = new Map<number, Promise<CancelState>>();
  interface ResumeTaskEntry {
    abort: AbortController;
    promise: Promise<void>;
  }
  const resumeTasks = new Map<number, ResumeTaskEntry>();
  /** Index of non-terminal, non-live submissions for durable mode (avoids full history scans). */
  const activeSubmissions = new Map<number, string>();
  const submissionLocks = new Map<number, Promise<unknown>>();

  const durablePendingActive = (): boolean => config?.durablePending === true;

  /** Per-submission serialization for `/input`, cancel, and resume claim/launch critical phases. */
  const withSubmissionLock = <T>(submissionId: number, fn: () => Promise<T>): Promise<T> => {
    const previous = submissionLocks.get(submissionId) ?? Promise.resolve();
    const next = previous.then(fn, fn);
    const guard = next.then(
      () => undefined,
      () => undefined,
    );
    submissionLocks.set(submissionId, guard);
    void guard.finally(() => {
      if (submissionLocks.get(submissionId) === guard) submissionLocks.delete(submissionId);
    });
    return next;
  };

  const serial = <T>(fn: () => Promise<T>): Promise<T> => {
    const next = tail.then(fn);
    tail = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  };

  /** Surface a persistence failure; a write failure is never silent. */
  const reportPersistence = (operation: string, error: unknown): void => {
    const failure: PersistenceError = {
      operation,
      error: error instanceof Error ? error : new Error(String(error)),
    };
    lastPersistenceError = failure;
    if (persistenceReporter) {
      try {
        persistenceReporter(failure);
      } catch {
        /* a reporter must never fail a run */
      }
      return;
    }
    console.error(`[openai-agents] persistence ${operation} failed: ${failure.error.message}`);
  };

  const conversationStore = (conversationId: string): SessionStore => {
    if (!config || !storage) throw new ConfigError_unopened();
    return storage.sessionStore(conversationId);
  };

  const health = (): AdapterHealth => ({
    state,
    harness: OPENAI_HARNESS,
    harnessId,
    ...(config === undefined ? {} : { model: config.model, api: config.api, baseURL: config.baseURL }),
    ...(lastPersistenceError === undefined
      ? {}
      : {
          lastPersistenceError: {
            operation: lastPersistenceError.operation,
            message: lastPersistenceError.error.message,
          },
        }),
  });

  function buildStorage(resolved: ResolvedConfig): StorageBackend {
    if (options.storage) return options.storage;
    return {
      workspaceStore: () => new FileWorkspaceStore(resolved.adapterRoot),
      sessionStore: (conversationId) => new FileSessionStore(resolved.workspaceRoot, resolved.stateRoot, conversationId),
    };
  }

  async function openInternal(): Promise<AdapterHealth> {
    if (state === "ready") return health();
    await dispose();
    state = "opening";
    try {
      config = resolveConfig(options, env);
      applyTracingPolicy();
      storage = buildStorage(config);
      workspace = storage.workspaceStore();
      await workspace.resolveConversation(DEFAULT_AGGREGATE_ID, DEFAULT_AGGREGATE_ID).catch(() => undefined);
      provider = new OpenAIProvider({
        apiKey: config.apiKey,
        baseURL: config.baseURL,
        useResponses: config.api === "responses",
      });
      model = await provider.getModel(config.model);
      runner = new Runner({ tracingDisabled: true, traceIncludeSensitiveData: false });
      state = "ready";
      return health();
    } catch (error) {
      state = "failed";
      await dispose();
      throw error;
    }
  }

  const open = (): Promise<AdapterHealth> =>
    serial(async () => {
      if (state === "ready") return health();
      await openInternal();
      // Default (switch off) keeps the pre-4.2 startup behaviour: no checkpoint-driven recovery
      // happens in open(); legacy wake() still resumes persisted `running` submissions.
      if (durablePendingActive()) {
        try {
          await recoverFromDisk();
        } catch (error) {
          reportPersistence("recover", error);
        }
      }
      return health();
    });

  async function dispose(): Promise<void> {
    const current = provider;
    provider = undefined;
    model = undefined;
    runner = undefined;
    if (current) {
      try {
        await current.close();
      } catch {
        /* best effort */
      }
    }
  }

  function readyWorkspace(): WorkspaceStore {
    if (state !== "ready" || !workspace) {
      throw new AdapterHttpError(503, state === "failed" ? "Adapter failed to open" : "Adapter is not ready");
    }
    return workspace;
  }

  function readyConfig(): ResolvedConfig {
    if (state !== "ready" || !config || !workspace || !model || !runner) {
      throw new AdapterHttpError(503, state === "failed" ? "Adapter failed to open" : "Adapter is not ready");
    }
    return config;
  }

  async function resolveConversationId(aggregateId: string): Promise<string> {
    const store = workspace;
    if (!store) throw new AdapterHttpError(503, "Adapter is not ready");
    const existing = await store.conversationFor(aggregateId);
    if (existing !== undefined) return existing;
    // aggregateId is a filesystem-safe token and doubles as the conversation id (decision B①:
    // switching adapter creates new conversations; history is not migrated).
    await store.resolveConversation(aggregateId, aggregateId);
    return aggregateId;
  }

  function makeLiveRun(submission: SubmissionRecord): LiveRun {
    return {
      submission,
      text: "",
      thinking: "",
      tools: new Map(),
      listeners: new Set(),
      ended: false,
      cancelRequested: false,
      shutdownRequested: false,
      abort: new AbortController(),
      sequence: 0,
      signature: "",
      completion: Promise.resolve(),
      recovered: false,
      livePending: new Map(),
      decidedCallIds: new Set(),
    };
  }

  function approvalRequiredTools(): ReadonlySet<string> {
    const cfg = config;
    const names = new Set<string>(cfg?.approvalTools ?? []);
    if (cfg?.durablePending) {
      names.add(CALL_AGENT_TOOL_NAME);
      names.add(WAIT_FOR_EVENT_TOOL_NAME);
    }
    return names;
  }

  /** Build the generic coding agent for one run, wiring the run's tool sink and replay guard. */
  function buildAgent(run: LiveRun, store: SessionStore, runtime: ToolRuntime = {}): Agent {
    const cfg = config!;
    const approvalSet = new Set(cfg.approvalTools);
    const sink = { settle: (captured: CapturedToolCall) => settleToolCall(run, captured) };
    const local = createLocalTools({
      cwd: store.cwd,
      now,
      sink,
      ...(runtime.replay === undefined ? {} : { replay: runtime.replay }),
      ...(cfg.durablePending ? { approvalTools: approvalSet } : {}),
    });
    const tools = local.map((base) => {
      const isApproval = approvalSet.has(base.name);
      if (isApproval && !cfg.durablePending) {
        // §2.7 fail-closed: durable pending is disabled, so pending capabilities are not declared
        // and an approval-required tool returns an error result instead of executing.
        return {
          ...base,
          async invoke(_context: unknown, input: string, details: unknown) {
            const callId =
              (details as { toolCall?: { callId?: string } } | undefined)?.toolCall?.callId ??
              `${base.name}:local`;
            const prior = runtime.replay?.get(callId);
            if (prior && (prior.status === "done" || prior.status === "error")) {
              return outputTextOf(prior.output);
            }
            const args = parseArguments(input);
            const message = `approval required for ${base.name}, but durable pending is not enabled`;
            const text = JSON.stringify({ error: { code: "approval_required", message } });
            const at = now();
            await sink.settle({
              callId,
              name: base.name,
              arguments: args,
              status: "error",
              isError: true,
              error: message,
              output: [{ type: "text", text }],
              startedAt: at,
              endedAt: at,
              durationMs: 0,
            });
            return text;
          },
        } as typeof base;
      }
      if (isApproval && cfg.durablePending) {
        const baseInvoke = base.invoke.bind(base);
        return {
          ...base,
          async invoke(context: unknown, input: string, details: unknown) {
            const callId = (details as { toolCall?: { callId?: string } } | undefined)?.toolCall?.callId;
            const override = callId === undefined ? undefined : runtime.overrides?.get(callId);
            return baseInvoke(
              context as never,
              override === undefined ? input : JSON.stringify(override),
              details as never,
            );
          },
        } as typeof base;
      }
      return base;
    });
    if (cfg.durablePending) {
      tools.push(
        ...createNeutralTools({
          now,
          sink,
          injections: runtime.injections ?? new Map(),
          ...(runtime.replay === undefined ? {} : { replay: runtime.replay }),
        }),
      );
    }
    return new Agent({
      name: AGENT_NAME,
      instructions: cfg.instructions,
      model: model!,
      tools,
    });
  }

  /** Start one streamed run and normalise the SDK's generic return the adapter uses. */
  async function startStream(
    agent: Agent,
    input: string | AgentInputItem[] | RunState<unknown, Agent>,
    run: LiveRun,
  ): Promise<StreamedRun> {
    return (await runner!.run(agent, input as never, {
      stream: true,
      signal: run.abort.signal,
    })) as unknown as StreamedRun;
  }

  function newCheckpoint(
    record: SubmissionRecord,
    runState: string,
    phase: CheckpointPhase,
    pending: PendingEntry[] = [],
    receipts: RunCheckpoint["receipts"] = {},
  ): RunCheckpoint {
    const cfg = config!;
    return {
      version: 0,
      phase,
      submissionId: record.submissionId,
      agentName: AGENT_NAME,
      toolNames: toolNamesForConfig(cfg),
      configDigest: checkpointDigestFor(record, cfg),
      runState,
      pending,
      receipts,
    };
  }

  async function readCheckpointCompat(
    store: SessionStore,
    record: SubmissionRecord,
  ): Promise<RunCheckpoint | undefined> {
    const checkpoint = await store.readCheckpoint(record.submissionId);
    if (checkpoint) return checkpoint;
    const legacy = await store.readRunState(record.submissionId);
    if (legacy === undefined || legacy.trim() === "") return undefined;
    return newCheckpoint(record, legacy, "resuming");
  }

  async function updateCheckpoint(
    store: SessionStore,
    record: SubmissionRecord,
    mutator: (current: RunCheckpoint | undefined) => RunCheckpoint | undefined,
  ): Promise<{ written: boolean; checkpoint?: RunCheckpoint }> {
    for (let attempt = 0; attempt < 64; attempt += 1) {
      const current = await readCheckpointCompat(store, record);
      const next = mutator(current);
      if (next === undefined) return { written: false, checkpoint: current };
      const expected = current?.version ?? 0;
      const candidate: RunCheckpoint = { ...next, version: expected + 1, submissionId: record.submissionId };
      if (await store.compareAndSwapCheckpoint(record.submissionId, expected, candidate)) {
        return { written: true, checkpoint: candidate };
      }
    }
    throw new Error("checkpoint compare-and-swap did not converge");
  }

  async function closeCheckpoint(store: SessionStore, record: SubmissionRecord): Promise<void> {
    if (!durablePendingActive()) return;
    try {
      await updateCheckpoint(store, record, (current) =>
        current === undefined ? undefined : { ...current, phase: "closed" },
      );
    } catch (error) {
      reportPersistence("writeCheckpoint", error);
    }
  }

  async function persistLegacyRunState(run: LiveRun, result: StreamedRun): Promise<void> {
    try {
      await conversationStore(run.submission.conversationId).writeRunState(
        run.submission.submissionId,
        result.state.toString(),
      );
    } catch (error) {
      reportPersistence("writeRunState", error);
    }
  }

  /** Persist one active-run `RunState` checkpoint; a failed checkpoint never aborts the run. */
  async function persistActiveCheckpoint(run: LiveRun, result: StreamedRun): Promise<void> {
    if (!durablePendingActive()) {
      await persistLegacyRunState(run, result);
      return;
    }
    try {
      const store = conversationStore(run.submission.conversationId);
      await updateCheckpoint(store, run.submission, (current) => {
        const serialized = result.state.toString();
        if (current === undefined) return newCheckpoint(run.submission, serialized, "resuming");
        if (current.phase === "closed") return undefined;
        return { ...current, phase: "resuming", runState: serialized };
      });
    } catch (error) {
      reportPersistence("writeCheckpoint", error);
    }
  }

  async function writeWaitingCheckpoint(
    run: LiveRun,
    result: StreamedRun,
    entries: PendingEntry[],
  ): Promise<RunCheckpoint | undefined> {
    if (!durablePendingActive()) {
      await persistLegacyRunState(run, result);
      return undefined;
    }
    const store = conversationStore(run.submission.conversationId);
    try {
      const written = await updateCheckpoint(store, run.submission, (current) => {
        if (run.cancelRequested || run.abort.signal.aborted) return undefined;
        const serialized = result.state.toString();
        if (current === undefined) {
          return newCheckpoint(run.submission, serialized, "waiting", entries);
        }
        if (current.phase === "closed") return undefined;
        return {
          ...current,
          phase: "waiting",
          runState: serialized,
          pending: mergePending(current.pending, entries),
        };
      });
      return written.checkpoint;
    } catch (error) {
      reportPersistence("writeCheckpoint", error);
      return undefined;
    }
  }

  /** Persist the full conversation history so the next run sees this one. */
  async function persistHistory(session: FileSession, result: StreamedRun): Promise<void> {
    try {
      await session.replaceAll(result.state.history);
    } catch (error) {
      reportPersistence("replaceAll(session history)", error);
    }
  }

  /** Iterate the run events, folding them into the live snapshot and checkpointing at boundaries. */
  async function consumeRun(run: LiveRun, result: StreamedRun): Promise<void> {
    for await (const event of result) {
      handleEvent(run, event);
      if (isCheckpointEvent(event)) await persistActiveCheckpoint(run, result);
    }
    await result.completed;
  }

  /** Apply the terminal status with a compare-and-set so a stale run cannot clobber a newer one. */
  async function finalizeRun(
    run: LiveRun,
    fields: {
      status: SubmissionState;
      answer: string | null;
      error: string | null;
      usage?: RunUsage[];
      artifacts?: ArtifactRef[];
    },
    result?: StreamedRun,
  ): Promise<void> {
    const submissionId = run.submission.submissionId;
    if (!durablePendingActive()) {
      if (result) await persistLegacyRunState(run, result);
    } else {
      try {
        const store = conversationStore(run.submission.conversationId);
        await updateCheckpoint(store, run.submission, (current) => {
          if (current === undefined && result === undefined) return undefined;
          if (current === undefined) {
            return newCheckpoint(run.submission, result!.state.toString(), "closed");
          }
          return {
            ...current,
            phase: "closed",
            ...(result === undefined ? {} : { runState: result.state.toString() }),
          };
        });
      } catch (error) {
        reportPersistence("writeCheckpoint", error);
      }
    }
    const mergedArtifacts = mergeArtifacts(run.submission.artifacts, fields.artifacts);
    const updated: SubmissionRecord = {
      ...run.submission,
      status: fields.status,
      answer: fields.answer,
      error: fields.error,
      ...(fields.usage === undefined ? {} : { usage: fields.usage }),
      ...(mergedArtifacts.length === 0 ? {} : { artifacts: mergedArtifacts }),
      updatedAt: now(),
    };
    try {
      const written = await conversationStore(run.submission.conversationId).updateSubmission(updated, {
        onlyIfActive: true,
        allowInterrupted: durablePendingActive(),
      });
      run.submission = written
        ? updated
        : ((await conversationStore(run.submission.conversationId).findBySubmissionId(submissionId)) ?? updated);
    } catch (error) {
      reportPersistence("updateSubmission", error);
      run.submission = updated; // keep the in-memory record authoritative for this process
    }
    run.finalPendingInputs = [];
    activeSubmissions.delete(submissionId);
    if (live.get(submissionId) === run) live.delete(submissionId);
    endRun(run);
  }

  async function finalizeInterrupted(run: LiveRun, result: StreamedRun): Promise<void> {
    const submissionId = run.submission.submissionId;
    if (run.cancelRequested || run.abort.signal.aborted) {
      await finalizeRun(
        run,
        { status: "unanswered", answer: null, error: abortError(run) },
        result,
      );
      return;
    }
    // Remove the live run before awaiting the record write so an `/input` arriving as soon as the
    // waiting checkpoint lands does not see a stale live run and skip scheduling the resume.
    if (live.get(submissionId) === run) live.delete(submissionId);
    endRun(run);
    const updated: SubmissionRecord = {
      ...run.submission,
      status: "interrupted",
      answer: null,
      error: null,
      updatedAt: now(),
    };
    try {
      const store = conversationStore(run.submission.conversationId);
      const written = await store.updateSubmission(updated, {
        onlyIfActive: true,
        allowInterrupted: durablePendingActive(),
      });
      run.submission = written ? updated : ((await store.findBySubmissionId(submissionId)) ?? updated);
    } catch (error) {
      reportPersistence("updateSubmission", error);
      run.submission = updated;
    }
    if (run.cancelRequested || run.abort.signal.aborted) {
      await finalizeRun(
        run,
        { status: "unanswered", answer: null, error: abortError(run) },
        result,
      );
      return;
    }
    if (durablePendingActive()) activeSubmissions.set(submissionId, run.submission.conversationId);
  }

  /** Mark an unfinished submission as a degradation: `unanswered` in durable mode, legacy `interrupted` otherwise. */
  async function degradeSubmission(
    store: SessionStore,
    record: SubmissionRecord,
    reason: string,
  ): Promise<void> {
    const durable = durablePendingActive();
    if (durable) await closeCheckpoint(store, record);
    activeSubmissions.delete(record.submissionId);
    const degraded: SubmissionRecord = {
      ...record,
      status: durable ? "unanswered" : "interrupted",
      ...(durable ? { answer: null } : {}),
      error: reason,
      updatedAt: now(),
    };
    try {
      await store.updateSubmission(degraded, { onlyIfActive: true, allowInterrupted: durable });
    } catch (error) {
      reportPersistence("updateSubmission", error);
    }
  }

  async function markInterruptedRecord(
    store: SessionStore,
    record: SubmissionRecord,
  ): Promise<void> {
    const latest = (await store.findBySubmissionId(record.submissionId)) ?? record;
    if (isTerminalStatus(latest.status)) return;
    const updated: SubmissionRecord = {
      ...latest,
      status: "interrupted",
      answer: null,
      error: null,
      updatedAt: now(),
    };
    try {
      await store.updateSubmission(updated, { onlyIfActive: true, allowInterrupted: durablePendingActive() });
    } catch (error) {
      reportPersistence("updateSubmission", error);
    }
  }

  /** Persist one settled tool call and fold it into the live snapshot. Errors are reported, not swallowed. */
  async function settleToolCall(run: LiveRun, captured: CapturedToolCall): Promise<void> {
    run.livePending.delete(captured.callId);
    const record = boundToolCallRecord({
      callId: captured.callId,
      name: captured.name,
      kind: "model",
      parentCallId: null,
      status: captured.status,
      isError: captured.isError,
      error: captured.error,
      arguments: captured.arguments,
      output: captured.output,
      ...(captured.details === undefined ? {} : { details: captured.details }),
      ...(captured.structuredOutput === undefined ? {} : { structuredOutput: captured.structuredOutput }),
      diagnostics: [] as ToolCallDiagnostic[],
      startedAt: captured.startedAt,
      endedAt: captured.endedAt,
      durationMs: captured.durationMs,
      truncated: false,
      adapter: { harness: OPENAI_HARNESS },
    });
    const store = conversationStore(run.submission.conversationId);
    try {
      await store.appendToolRecord(run.submission.submissionId, record);
    } catch (error) {
      // The retained history must never fail a run, but the failure is surfaced (not silent).
      reportPersistence("appendToolRecord", error);
    }
    run.tools.set(record.callId, {
      callId: record.callId,
      name: record.name,
      status: record.status,
      output: contentText(captured),
      elapsedMs: record.durationMs ?? undefined,
      arguments: record.arguments,
      ...(record.details === undefined ? {} : { details: record.details }),
    });
    emit(run, true);
  }

  async function settleSyntheticError(
    run: LiveRun,
    callId: string,
    name: string,
    args: ProtocolObject,
    code: string,
    message: string,
  ): Promise<void> {
    const at = now();
    const text = JSON.stringify({ error: { code, message } });
    await settleToolCall(run, {
      callId,
      name,
      arguments: args,
      status: "error",
      isError: true,
      error: message,
      output: [{ type: "text", text }],
      startedAt: at,
      endedAt: at,
      durationMs: 0,
    });
  }

  function emit(run: LiveRun, force = false): void {
    if (run.listeners.size === 0) return;
    const pendingInputs = run.finalPendingInputs ?? [...run.livePending.values()].map(toWirePending);
    const tools = [...run.tools.values()];
    const snapshotState = submissionRunState(pendingInputs.length, tools);
    const signature = JSON.stringify({
      text: run.text,
      thinking: run.thinking,
      tools,
      state: snapshotState,
      pendingInputs,
    });
    if (!force && signature === run.signature) return;
    run.signature = signature;
    run.sequence += 1;
    const snapshot: ProgressSnapshot = {
      seq: run.sequence,
      submissionId: run.submission.submissionId,
      state: snapshotState,
      thinking: run.thinking,
      text: run.text,
      tools,
      ...(pendingInputs.length === 0 ? {} : { pendingInputs }),
      updatedAt: new Date(now()).toISOString(),
    };
    for (const listener of run.listeners) listener.onSnapshot(snapshot);
  }

  function emitInterrupted(run: LiveRun, pendingInputs: PendingInput[], entries: PendingEntry[]): void {
    run.finalPendingInputs = pendingInputs;
    for (const entry of entries) {
      if (entry.callId === null) continue;
      const existing = run.tools.get(entry.callId);
      run.tools.set(entry.callId, {
        callId: entry.callId,
        name: entry.name,
        status: "interrupted",
        arguments: existing?.arguments ?? entry.arguments,
        ...(existing?.output === undefined ? {} : { output: existing.output }),
        ...(existing?.elapsedMs === undefined ? {} : { elapsedMs: existing.elapsedMs }),
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    }
    emit(run, true);
  }

  function endRun(run: LiveRun): void {
    if (run.ended) return;
    run.ended = true;
    for (const listener of run.listeners) listener.onEnd();
    run.listeners.clear();
  }

  function handleEvent(run: LiveRun, event: RunStreamEvent): void {
    if (event.type === "raw_model_stream_event") {
      const data = (event as RunRawModelStreamEvent).data as unknown as Record<string, unknown>;
      if (typeof data?.delta === "string") {
        if (data.type === "output_text_delta") run.text += data.delta;
        else if (data.type === "response.reasoning_summary_text.delta") run.thinking += data.delta;
      }
      emit(run);
      return;
    }
    if (event.type !== "run_item_stream_event") return;
    const streamEvent = event as RunItemStreamEvent;
    const item = streamEvent.item as unknown as {
      type: string;
      rawItem?: Record<string, unknown>;
      content?: Array<{ type?: string; text?: string }>;
      output?: unknown;
      name?: string;
      arguments?: string;
    };
    if (item.type === "tool_call_item") {
      const raw = item.rawItem as unknown as FunctionCallItem;
      const existing = run.tools.get(raw.callId);
      const args = parseArguments(raw.arguments);
      const info: InterruptionInfo = {
        callId: raw.callId,
        name: raw.name,
        kind: pendingKindForTool(raw.name),
        arguments: args,
      };
      const needsApproval =
        config?.durablePending === true &&
        approvalRequiredTools().has(raw.name) &&
        !run.decidedCallIds.has(raw.callId);
      const provisional =
        needsApproval && withinPendingArgumentsLimit(info) ? pendingEntryFromInfo(info, now()) : undefined;
      if (provisional && !run.livePending.has(raw.callId)) {
        run.livePending.set(raw.callId, provisional);
      }
      run.tools.set(raw.callId, {
        callId: raw.callId,
        name: raw.name,
        // Oversized arguments are rejected at the interruption before pending is published.
        status: provisional ? "interrupted" : "running",
        arguments: args,
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    } else if (item.type === "tool_approval_item") {
      const info = interruptionInfo(item);
      if (
        config?.durablePending === true &&
        !run.decidedCallIds.has(info.callId) &&
        !run.livePending.has(info.callId) &&
        withinPendingArgumentsLimit(info)
      ) {
        run.livePending.set(info.callId, pendingEntryFromInfo(info, now()));
      }
      const existing = run.tools.get(info.callId);
      run.tools.set(info.callId, {
        callId: info.callId,
        name: info.name,
        status: run.livePending.has(info.callId) ? "interrupted" : "running",
        ...(existing?.arguments === undefined ? { arguments: info.arguments } : { arguments: existing.arguments }),
        ...(existing?.output === undefined ? {} : { output: existing.output }),
        ...(existing?.elapsedMs === undefined ? {} : { elapsedMs: existing.elapsedMs }),
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    } else if (item.type === "tool_call_output_item") {
      const raw = item.rawItem as unknown as FunctionCallResultItem;
      run.livePending.delete(raw.callId);
      const existing = run.tools.get(raw.callId);
      // The sink settles our local tools before this event; only fill in if it did not.
      if (existing === undefined || (existing.status !== "done" && existing.status !== "error")) {
        const output =
          typeof item.output === "string"
            ? item.output
            : typeof raw.output === "string"
              ? raw.output
              : "";
        run.tools.set(raw.callId, {
          callId: raw.callId,
          name: raw.name,
          status: existing?.status === "error" ? "error" : "done",
          ...(existing?.arguments === undefined ? {} : { arguments: existing.arguments }),
          ...(existing?.details === undefined ? {} : { details: existing.details }),
          ...(existing?.output !== undefined ? { output: existing.output } : output !== "" ? { output } : {}),
          ...(existing?.elapsedMs === undefined ? {} : { elapsedMs: existing.elapsedMs }),
        });
      }
    } else if (item.type === "message_output_item") {
      run.text = messageText(item as never);
    } else if (item.type === "reasoning_item") {
      for (const part of item.content ?? []) {
        if (part?.type === "input_text" && typeof part.text === "string") run.thinking += part.text;
      }
    }
    emit(run);
  }

  async function driveRun(
    run: LiveRun,
    agent: Agent,
    session: FileSession,
    initial: StreamedRun,
  ): Promise<void> {
    let result = initial;
    for (let cycle = 0; cycle < 100; cycle += 1) {
      await consumeRun(run, result);
      if (run.cancelRequested || run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        return;
      }
      let interruptions: unknown[];
      try {
        interruptions = result.state.getInterruptions();
      } catch {
        interruptions = [...(result.interruptions ?? [])];
      }
      if (interruptions.length === 0) {
        const answer = finalAnswer(result.newItems, result.finalOutput);
        const usage = runUsageFromSdk(result.state.usage, effectiveModelName(model, run.submission.model));
        const outputArtifacts = extractResultArtifacts(result.finalOutput);
        await persistHistory(session, result);
        await finalizeRun(
          run,
          {
            status: "done",
            answer,
            error: null,
            ...(usage === undefined ? {} : { usage }),
            ...(outputArtifacts === undefined ? {} : { artifacts: outputArtifacts }),
          },
          result,
        );
        return;
      }
      const withInfo = interruptions.map((item) => ({ item, info: interruptionInfo(item) }));
      const badArtifacts = withInfo.filter(({ info }) =>
        info.name === CALL_AGENT_TOOL_NAME && callAgentArtifactsError(info.arguments) !== undefined,
      );
      if (badArtifacts.length > 0) {
        for (const { item, info } of badArtifacts) {
          const message = callAgentArtifactsError(info.arguments) ?? "invalid call_agent artifacts";
          await settleSyntheticError(run, info.callId, info.name, info.arguments, "invalid_artifacts", message);
          result.state.reject(item, { message: JSON.stringify({ error: { code: "invalid_artifacts", message } }) });
        }
        result = await startStream(agent, result.state as unknown as RunState<unknown, Agent>, run);
        continue;
      }
      const oversized = withInfo.filter(
        ({ info }) => serializedArgumentBytes(info.arguments) > pendingArgumentsLimit(info.kind),
      );
      if (oversized.length > 0) {
        for (const { item, info } of oversized) {
          const message = `${info.name} arguments exceed ${pendingArgumentsLimit(info.kind)} bytes`;
          await settleSyntheticError(run, info.callId, info.name, info.arguments, "arguments_too_large", message);
          result.state.reject(item, { message: JSON.stringify({ error: { code: "arguments_too_large", message } }) });
        }
        result = await startStream(agent, result.state as unknown as RunState<unknown, Agent>, run);
        continue;
      }
      if (run.cancelRequested || run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        return;
      }
      const at = now();
      const entries = withInfo.map(({ info }) => pendingEntryFromInfo(info, at));
      await persistHistory(session, result);
      if (run.cancelRequested || run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        return;
      }
      if (options.beforeWaitingWrite) {
        await abortable(
          Promise.resolve(options.beforeWaitingWrite(run.submission.submissionId)),
          run.abort.signal,
        );
        if (run.cancelRequested || run.abort.signal.aborted) {
          await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
          return;
        }
      }
      const checkpoint = await writeWaitingCheckpoint(run, result, entries);
      if (
        run.cancelRequested ||
        run.abort.signal.aborted ||
        checkpoint?.phase === "closed"
      ) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        return;
      }
      const pendingInputs = entries
        .filter((entry) => {
          const stored = checkpoint?.pending.find((candidate) => candidate.id === entry.id);
          return stored === undefined || stored.decision === null;
        })
        .map(toWirePending);
      emitInterrupted(run, pendingInputs, entries);
      await finalizeInterrupted(run, result);
      return;
    }
    await finalizeRun(run, { status: "error", answer: null, error: "too many interruption cycles" }, result);
  }

  /** Run a fresh submission: history + prompt in, checkpoints and history persisted out. */
  async function executeRun(run: LiveRun): Promise<void> {
    const submission = run.submission;
    const store = conversationStore(submission.conversationId);
    await store.ensure();
    const session = createFileSession(store.sessionFile, submission.conversationId);
    const agent = buildAgent(run, store);
    let result: StreamedRun | undefined;
    try {
      const history = await session.getItems();
      const input = [...history, userMessageItem(submission.prompt)];
      result = await startStream(agent, input, run);
      await persistActiveCheckpoint(run, result);
      await driveRun(run, agent, session, result);
    } catch (error) {
      if (result) await persistHistory(session, result);
      if (run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
      } else {
        await finalizeRun(run, { status: "error", answer: null, error: messageOf(error) }, result);
      }
    }
  }

  async function claimResumeCheckpoint(
    store: SessionStore,
    record: SubmissionRecord,
    allowed: readonly CheckpointPhase[],
  ): Promise<RunCheckpoint | undefined> {
    const result = await updateCheckpoint(store, record, (current) => {
      if (current === undefined) return undefined;
      if (!allowed.includes(current.phase)) return undefined;
      return { ...current, phase: "resuming" };
    });
    return result.written ? result.checkpoint : undefined;
  }

  function startResumeTask(
    submissionId: number,
    taskFn: (signal: AbortSignal) => Promise<void>,
    useGate: boolean,
  ): Promise<void> {
    const existing = resumeTasks.get(submissionId);
    if (existing) return existing.promise;
    const abort = new AbortController();
    const entry: ResumeTaskEntry = { abort, promise: Promise.resolve() };
    resumeTasks.set(submissionId, entry);
    const task = (async () => {
      try {
        if (useGate && options.beforeResume) {
          await abortable(Promise.resolve(options.beforeResume(submissionId)), abort.signal);
        }
        if (abort.signal.aborted) return;
        await taskFn(abort.signal);
      } catch (error) {
        if (!abort.signal.aborted) reportPersistence("resume", error);
      } finally {
        if (resumeTasks.get(submissionId) === entry) resumeTasks.delete(submissionId);
      }
    })();
    entry.promise = task;
    return task;
  }

  async function claimResumeForTask(
    submissionId: number,
    conversationId: string,
    allowed: readonly CheckpointPhase[],
    signal: AbortSignal,
  ): Promise<{ store: SessionStore; record: SubmissionRecord; checkpoint: RunCheckpoint } | undefined> {
    return withSubmissionLock(submissionId, async () => {
      if (signal.aborted || state !== "ready") return undefined;
      const store = conversationStore(conversationId);
      const record = await store.findBySubmissionId(submissionId);
      if (!record || isTerminalStatus(record.status) || signal.aborted) return undefined;
      const checkpoint = await claimResumeCheckpoint(store, record, allowed);
      if (!checkpoint) return undefined;
      return { store, record, checkpoint };
    });
  }

  /** Restore a checkpoint, apply decisions, and continue the run in the background. */
  async function launchResume(
    record: SubmissionRecord,
    checkpoint: RunCheckpoint,
    conversationId: string,
    signal: AbortSignal,
  ): Promise<void> {
    if (signal.aborted || state !== "ready") return;
    const store = conversationStore(conversationId);
    await store.ensure();
    if (signal.aborted || state !== "ready") return;
    const cfg = config!;
    const drift = await withSubmissionLock(record.submissionId, async () => {
      if (signal.aborted || state !== "ready") return "abort";
      const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
      if (isTerminalStatus(freshRecord.status)) return "abort";
      const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
      if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return "abort";
      if (
        checkpoint.agentName !== AGENT_NAME ||
        !sameStringList(checkpoint.toolNames, toolNamesForConfig(cfg)) ||
        checkpoint.configDigest !== checkpointDigestFor(freshRecord, cfg)
      ) {
        await degradeSubmission(store, freshRecord, "config_drift");
        return "handled";
      }
      return "ok";
    });
    if (drift !== "ok") return;
    const session = createFileSession(store.sessionFile, conversationId);
    const replay = new Map<string, ToolCallRecord>();
    for (const toolRecord of await store.readToolRecords(record.submissionId)) {
      replay.set(toolRecord.callId, toolRecord);
    }
    if (signal.aborted || state !== "ready") return;
    const tables = collectDecisionTables(checkpoint);
    const run = makeLiveRun(record);
    run.recovered = true;
    run.decidedCallIds = tables.decidedCallIds;
    const abortRun = () => run.abort.abort();
    signal.addEventListener("abort", abortRun, { once: true });
    if (signal.aborted) {
      abortRun();
      return;
    }
    const agent = buildAgent(run, store, {
      replay,
      overrides: tables.overrides,
      injections: tables.injections,
      decidedCallIds: tables.decidedCallIds,
    });
    let restored: RunState<unknown, Agent>;
    try {
      restored = await RunState.fromString(agent, checkpoint.runState);
    } catch (error) {
      if (signal.aborted || state !== "ready") return;
      await withSubmissionLock(record.submissionId, async () => {
        if (signal.aborted || state !== "ready") return;
        const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
        if (isTerminalStatus(freshRecord.status)) return;
        const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
        if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return;
        await degradeSubmission(store, freshRecord, `${WAKE_RESTORE_FAILED_PREFIX}${messageOf(error)}`);
      });
      return;
    }
    if (signal.aborted || state !== "ready") return;
    const interruptions = restored.getInterruptions() as unknown[];
    const added: PendingEntry[] = [];
    let unresolved = 0;
    for (const item of interruptions) {
      const info = interruptionInfo(item);
      let pending =
        checkpoint.pending.find((entry) => entry.callId === info.callId) ??
        checkpoint.pending.find((entry) => entry.id === pendingIdForCall(info.callId));
      if (pending === undefined) {
        pending = pendingEntryFromInfo(info, now());
        added.push(pending);
      }
      if (pending.decision === null) {
        unresolved += 1;
        continue;
      }
      applyDecisionToState(restored, item, pending);
    }
    if (signal.aborted || state !== "ready") return;
    if (added.length > 0 || unresolved > 0) {
      await withSubmissionLock(record.submissionId, async () => {
        if (signal.aborted || state !== "ready") return;
        const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
        if (isTerminalStatus(freshRecord.status)) return;
        const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
        if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return;
        const written = await updateCheckpoint(store, freshRecord, (current) => {
          if (!current || current.phase !== "resuming") return undefined;
          return {
            ...current,
            phase: "waiting",
            runState: restored.toString(),
            pending: mergePending(current.pending, added),
          };
        });
        if (!written.written) return;
        await markInterruptedRecord(store, freshRecord);
      });
      return;
    }
    // Phase A: update the record to running (and confirm the resume still owns the checkpoint).
    const prepared = await withSubmissionLock(record.submissionId, async () => {
      if (signal.aborted || state !== "ready") return undefined;
      const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
      if (isTerminalStatus(freshRecord.status)) return undefined;
      const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
      if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return undefined;
      if (freshRecord.status === "running") return freshRecord;
      const running: SubmissionRecord = {
        ...freshRecord,
        status: "running",
        answer: null,
        error: null,
        updatedAt: now(),
      };
      try {
        const written = await store.updateSubmission(running, {
          onlyIfActive: true,
          allowInterrupted: true,
        });
        return written ? running : undefined;
      } catch (error) {
        reportPersistence("updateSubmission", error);
        return undefined;
      }
    });
    if (!prepared || signal.aborted || state !== "ready") return;
    if (options.beforeResumeRun) {
      await abortable(Promise.resolve(options.beforeResumeRun(record.submissionId)), signal);
      if (signal.aborted || state !== "ready") return;
    }
    // Phase C: final lock-protected re-check immediately before registering the live run.
    const started = await withSubmissionLock(record.submissionId, async () => {
      if (signal.aborted || state !== "ready") return false;
      const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? prepared;
      if (isTerminalStatus(freshRecord.status)) return false;
      const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
      if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return false;
      run.submission = freshRecord;
      live.set(record.submissionId, run);
      run.completion = (async () => {
        let result: StreamedRun | undefined;
        try {
          if (signal.aborted) {
            await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) });
            return;
          }
          result = await startStream(agent, restored, run);
          if (signal.aborted) {
            run.abort.abort();
            await finalizeRun(
              run,
              { status: "unanswered", answer: null, error: abortError(run) },
              result,
            );
            return;
          }
          await persistActiveCheckpoint(run, result);
          await driveRun(run, agent, session, result);
        } catch (error) {
          if (result) await persistHistory(session, result);
          if (run.abort.signal.aborted || signal.aborted) {
            await finalizeRun(
              run,
              { status: "unanswered", answer: null, error: abortError(run) },
              result,
            );
          } else {
            await finalizeRun(
              run,
              { status: "error", answer: null, error: messageOf(error) },
              result,
            );
          }
        }
      })();
      return true;
    });
    void started;
  }

  /** Legacy pre-4.2 resume path used when `VELA_DURABLE_PENDING` is off (default). */
  async function resumeSubmissionLegacy(record: SubmissionRecord, serialized: string): Promise<void> {
    const store = conversationStore(record.conversationId);
    await store.ensure();
    const session = createFileSession(store.sessionFile, record.conversationId);
    const replay = new Map<string, ToolCallRecord>();
    for (const toolRecord of await store.readToolRecords(record.submissionId)) {
      replay.set(toolRecord.callId, toolRecord);
    }
    const run = makeLiveRun(record);
    const agent = buildAgent(run, store, { replay });
    let result: StreamedRun;
    try {
      const restored = await RunState.fromString(agent, serialized);
      result = await startStream(agent, restored, run);
    } catch (error) {
      await degradeSubmission(store, record, `${WAKE_RESTORE_FAILED_PREFIX}${messageOf(error)}`);
      return;
    }
    live.set(record.submissionId, run);
    run.completion = (async () => {
      try {
        await persistActiveCheckpoint(run, result);
        await driveRun(run, agent, session, result);
      } catch (error) {
        if (result) await persistHistory(session, result);
        if (run.abort.signal.aborted) {
          await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        } else {
          await finalizeRun(run, { status: "error", answer: null, error: messageOf(error) }, result);
        }
      }
    })();
  }

  async function resumeUnfinishedLegacy(): Promise<void> {
    const workspaceStore = workspace;
    if (!workspaceStore) return;
    const refs = await workspaceStore.listSubmissionRefs();
    const byConversation = new Map<string, number[]>();
    for (const ref of refs) {
      const ids = byConversation.get(ref.conversationId) ?? [];
      ids.push(ref.submissionId);
      byConversation.set(ref.conversationId, ids);
    }
    for (const [conversationId, submissionIds] of byConversation) {
      const store = conversationStore(conversationId);
      for (const submissionId of submissionIds) {
        const record = await store.findBySubmissionId(submissionId);
        if (!record || record.status !== "running") continue;
        const serialized = await store.readRunState(submissionId);
        if (serialized === undefined || serialized.trim() === "") {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
          continue;
        }
        await resumeSubmissionLegacy(record, serialized);
      }
    }
  }

  /**
   * Startup / wake / open recovery (durable switch on): resume `running` submissions,
   * `ready_to_resume` and crashed `resuming` checkpoints; pure `waiting` stays parked until `/input`.
   */
  async function recoverFromDisk(): Promise<void> {
    const workspaceStore = workspace;
    if (!workspaceStore) return;
    const refs = await workspaceStore.listSubmissionRefs();
    const tasks: Promise<void>[] = [];
    for (const ref of refs) {
      const store = conversationStore(ref.conversationId);
      const record = await store.findBySubmissionId(ref.submissionId);
      if (!record || isTerminalStatus(record.status)) {
        activeSubmissions.delete(ref.submissionId);
        continue;
      }
      activeSubmissions.set(ref.submissionId, ref.conversationId);
      const existingLive = live.get(ref.submissionId);
      if ((existingLive && !existingLive.ended) || resumeTasks.has(ref.submissionId)) continue;
      let checkpoint: RunCheckpoint | undefined;
      try {
        checkpoint = await readCheckpointCompat(store, record);
      } catch (error) {
        await degradeSubmission(store, record, `${WAKE_RESTORE_FAILED_PREFIX}${messageOf(error)}`);
        continue;
      }
      if (record.status === "running") {
        if (!checkpoint || checkpoint.runState.trim() === "") {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
          continue;
        }
        if (checkpoint.phase === "waiting" && checkpoint.pending.some((entry) => entry.decision === null)) {
          await markInterruptedRecord(store, record);
          continue;
        }
        if (checkpoint.phase === "closed") {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
          continue;
        }
        tasks.push(
          startResumeTask(
            ref.submissionId,
            async (signal) => {
              const claimed = await claimResumeForTask(
                ref.submissionId,
                ref.conversationId,
                ["resuming", "ready_to_resume", "waiting"],
                signal,
              );
              if (!claimed) return;
              await launchResume(claimed.record, claimed.checkpoint, ref.conversationId, signal);
            },
            false,
          ),
        );
      } else if (record.status === "interrupted") {
        if (!checkpoint) {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
          continue;
        }
        if (checkpoint.phase === "closed") {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
          continue;
        }
        if (checkpoint.phase === "ready_to_resume" || checkpoint.phase === "resuming") {
          tasks.push(
            startResumeTask(
              ref.submissionId,
              async (signal) => {
                const claimed = await claimResumeForTask(
                  ref.submissionId,
                  ref.conversationId,
                  ["ready_to_resume", "resuming"],
                  signal,
                );
                if (!claimed) return;
                await launchResume(claimed.record, claimed.checkpoint, ref.conversationId, signal);
              },
              false,
            ),
          );
        }
      }
    }
    await Promise.allSettled(tasks);
  }

  function scheduleResumeAfterDecision(submissionId: number, conversationId: string): void {
    if (resumeTasks.has(submissionId)) return;
    void startResumeTask(
      submissionId,
      async (signal) => {
        if (signal.aborted) return;
        const active = live.get(submissionId);
        if (active && !active.ended) {
          await abortable(active.completion.catch(() => undefined), signal);
          if (signal.aborted) return;
        }
        const claimed = await claimResumeForTask(
          submissionId,
          conversationId,
          ["ready_to_resume"],
          signal,
        );
        if (!claimed) return;
        await launchResume(claimed.record, claimed.checkpoint, conversationId, signal);
      },
      true,
    );
  }

  function validateDecisionKind(pending: PendingEntry, request: InputRequest): void {
    const kind: InputKind = request.kind;
    if (kind === "message") throw new BadRequestError("message input is not supported");
    if (kind === "custom") throw new BadRequestError("custom input is not supported");
    if (kind === "approve" || kind === "reject") {
      if (pending.kind !== "tool_approval") {
        throw new BadRequestError("input kind does not match pending kind");
      }
      return;
    }
    if (kind === "result") {
      if (pending.kind !== "subagent_call" && pending.kind !== "event") {
        throw new BadRequestError("input kind does not match pending kind");
      }
      return;
    }
    if (kind === "error") {
      if (
        pending.kind !== "tool_approval" &&
        pending.kind !== "subagent_call" &&
        pending.kind !== "event"
      ) {
        throw new BadRequestError("input kind does not match pending kind");
      }
      return;
    }
    throw new BadRequestError("unsupported input kind");
  }

  async function handleInput(
    submissionId: number,
    request: InputRequest,
  ): Promise<{ inputId: string }> {
    // Share the lifecycle serial queue with prepareSleep/open/wake so a decision cannot land
    // after prepareSleep observed a pure waiting checkpoint, and take the per-submission lock so
    // the decision + schedule registration are atomic with cancel/resume claim.
    return serial(async () => {
      readyConfig();
      return withSubmissionLock(submissionId, async () => {
        const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
        if (conversationId === undefined) throw new NotFoundError();
        const store = conversationStore(conversationId);
        const record = await store.findBySubmissionId(submissionId);
        if (!record) throw new NotFoundError();
        let resultArtifacts: ArtifactRef[] | undefined;
        if (request.kind === "result") {
          const checked = validateResultInputArtifacts(request.payload);
          if (checked.error !== undefined) throw new BadRequestError(checked.error);
          resultArtifacts = checked.artifacts;
        }
        const rawTarget = (request as { target?: unknown }).target;
        const target = typeof rawTarget === "string" && rawTarget !== "" ? rawTarget : undefined;
        const digest = inputDigest(target, request.kind, request.payload);
        if (options.beforeInputCommit) await options.beforeInputCommit(submissionId);
        for (let attempt = 0; attempt < 64; attempt += 1) {
          const current = await readCheckpointCompat(store, record);
          if (
            current !== undefined &&
            Object.prototype.hasOwnProperty.call(current.receipts, request.idempotencyKey)
          ) {
            const receipt = current.receipts[request.idempotencyKey]!;
            if (receipt.digest === digest) return { inputId: receipt.inputId };
            throw new AdapterHttpError(409, "idempotency key conflict");
          }
          if (request.kind === "message" && target === undefined) {
            throw new BadRequestError("message input is not supported");
          }
          if (target === undefined) throw new BadRequestError("target is required");
          if (current === undefined) throw new NotFoundError("pending input not found");
          const pending = current.pending.find((entry) => entry.id === target);
          if (pending === undefined) throw new NotFoundError("pending input not found");
          validateDecisionKind(pending, request);
          if (current.phase === "closed") {
            throw new AdapterHttpError(
              409,
              pending.decision === null ? "submission is closed" : "input already resolved",
            );
          }
          if (pending.decision !== null) {
            throw new AdapterHttpError(409, "input already resolved");
          }
          const at = now();
          const decision: PendingDecision = {
            kind: request.kind,
            payload: request.payload as ProtocolJson,
            idempotencyKey: request.idempotencyKey,
            digest,
            at,
          };
          const inputId = `in_${pending.id}`;
          const nextPending = current.pending.map((entry) =>
            entry.id === pending.id ? { ...entry, decision } : entry,
          );
          const allDecided = nextPending.every((entry) => entry.decision !== null);
          const nextPhase: CheckpointPhase =
            current.phase === "waiting" ? (allDecided ? "ready_to_resume" : "waiting") : current.phase;
          const receiptEntry = {
            pendingId: pending.id,
            kind: request.kind,
            idempotencyKey: request.idempotencyKey,
            digest,
            inputId,
            outcome: "accepted",
            at,
          };
          const nextReceipts = Object.fromEntries([
            ...Object.entries(current.receipts),
            [request.idempotencyKey, receiptEntry] as [string, typeof receiptEntry],
          ]) as RunCheckpoint["receipts"];
          const next: RunCheckpoint = {
            ...current,
            phase: nextPhase,
            pending: nextPending,
            receipts: nextReceipts,
          };
          const expected = current.version;
          const candidate: RunCheckpoint = {
            ...next,
            version: expected + 1,
            submissionId,
          };
          if (await store.compareAndSwapCheckpoint(submissionId, expected, candidate)) {
            if (resultArtifacts !== undefined && resultArtifacts.length > 0) {
              const latest = (await store.findBySubmissionId(submissionId)) ?? record;
              const mergedArtifacts = mergeArtifacts(latest.artifacts, resultArtifacts);
              const updated: SubmissionRecord = {
                ...latest,
                artifacts: mergedArtifacts,
                updatedAt: now(),
              };
              try {
                await store.updateSubmission(updated, {
                  onlyIfActive: true,
                  allowInterrupted: durablePendingActive(),
                });
              } catch (error) {
                reportPersistence("updateSubmission", error);
              }
            }
            if (candidate.phase === "ready_to_resume") {
              // Registers resumeTasks synchronously before the lock is released.
              scheduleResumeAfterDecision(submissionId, conversationId);
            }
            return { inputId };
          }
        }
        throw new AdapterHttpError(503, "input decision compare-and-swap did not converge");
      });
    });
  }

  return {
    capabilities(): Capabilities {
      return {
        protocolVersion: PROTOCOL_VERSION,
        harness: OPENAI_HARNESS,
        features: {
          toolCallArguments: "live+history",
          toolCallDetails: "live+history",
          toolCallOutput: "live+history",
          nestedToolCalls: false,
          toolCallHistory: true,
          toolCallPagination: true,
          toolCallFullOutput: "path-only",
          thinking: "live",
          images: false,
          usage: true,
          cancel: "cooperative",
          suspend: true,
          // A persisted RunState checkpoint can be restored and the run continued (best effort: only
          // for runs checkpointed at a turn/tool boundary; otherwise `wake` degrades). Tool side
          // effects remain at-least-once.
          durableResume: true,
          runUsage: "final",
          configRevision: "echo",
          ...(pendingEnabled
            ? { approvals: "live+decisions" as const, subagentCalls: true, eventWaits: true, artifacts: true }
            : {}),
        },
      };
    },

    open,

    async close(): Promise<void> {
      return serial(async () => {
        const runs = [...live.values()];
        for (const run of runs) {
          if (!run.cancelRequested) run.shutdownRequested = true;
          run.abort.abort();
        }
        // Wait for runs to settle so their final persistence cannot race a caller cleaning up.
        await Promise.allSettled(runs.map((run) => run.completion));
        for (const run of runs) endRun(run);
        live.clear();
        state = "quiescing";
        await dispose();
        state = "closed";
      });
    },

    health,

    ready: () => state === "ready",

    input: handleInput,

    async submit(
      requestId: string,
      prompt: string,
      aggregateId = DEFAULT_AGGREGATE_ID,
      configRef?: ConfigRef,
    ): Promise<SubmitResult> {
      return serial(async () => {
        readyConfig();
        if (typeof requestId !== "string" || requestId.trim() === "" || requestId.length > 200) {
          throw new BadRequestError("requestId must be 1-200 characters");
        }
        if (typeof prompt !== "string" || prompt.trim() === "") {
          throw new BadRequestError("prompt is required");
        }
        if (!isValidAggregateId(aggregateId)) throw new BadRequestError("invalid aggregateId");
        if (configRef !== undefined) {
          const checked = validateConfigRef(configRef);
          if (checked.error !== undefined) throw new BadRequestError(checked.error);
        }

        const conversationId = await resolveConversationId(aggregateId);
        const store = conversationStore(conversationId);
        await store.ensure();
        // Idempotent admission: the same (conversation, requestId) returns the original submission,
        // including after a process restart (the index lives in submissions.json).
        const existing = await store.findByRequestId(requestId);
        if (existing) return { submissionId: existing.submissionId, requestId };

        const submissionId = await readyWorkspace().allocateSubmission(conversationId);
        const record: SubmissionRecord = {
          submissionId,
          requestId,
          conversationId,
          aggregateId,
          prompt,
          type: "input",
          status: "running",
          answer: null,
          error: null,
          ...(configRef === undefined ? {} : { config: configRef }),
          model: config!.model,
          api: config!.api,
          createdAt: now(),
          updatedAt: now(),
        };
        await store.upsertSubmission(record);
        if (durablePendingActive()) activeSubmissions.set(submissionId, conversationId);

        const run = makeLiveRun(record);
        live.set(submissionId, run);
        // Start the run without blocking admission; the model call may take a while.
        run.completion = executeRun(run).catch(() => undefined);
        return { submissionId, requestId };
      });
    },

    async cancel(submissionId: number, _options?: CancelRequest): Promise<{ state: CancelState }> {
      const existing = inFlightCancels.get(submissionId);
      if (existing) return { state: await existing };
      const pending = (async (): Promise<CancelState> => {
        type CancelPhase1 = { result?: CancelState; store?: SessionStore; waits: Promise<unknown>[] };
        // Phase 1: quick state transition/abort inside the serial + per-submission locks.
        const phase1 = await serial(async (): Promise<CancelPhase1> => {
          const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
          if (conversationId === undefined) throw new NotFoundError();
          const store = conversationStore(conversationId);
          return withSubmissionLock(submissionId, async (): Promise<CancelPhase1> => {
            // Re-read under the per-submission lock so a resume task scheduled before we acquired
            // the lock is observed and aborted, and a racing decision cannot slip in behind us.
            const record = await store.findBySubmissionId(submissionId);
            if (!record) throw new NotFoundError();
            if (isTerminalStatus(record.status)) return { result: "settled", waits: [] };
            if (!durablePendingActive() && record.status !== "running") {
              return { result: "settled", waits: [] };
            }
            const run = live.get(submissionId);
            const resumeEntry = resumeTasks.get(submissionId);
            const waits: Promise<unknown>[] = [];
            if (run && !run.ended) {
              run.cancelRequested = true;
              run.abort.abort();
              if (resumeEntry) resumeEntry.abort.abort();
              // Stop any future resume from winning the checkpoint race, then wait outside locks.
              await closeCheckpoint(store, record);
              waits.push(run.completion);
              if (resumeEntry) waits.push(resumeEntry.promise);
              return { store, waits };
            }
            if (resumeEntry) {
              // Background resume claimed/restored but has not registered a live run yet: stop it
              // before it can execute an approved tool, close the checkpoint, mark terminal, then
              // wait for the task outside the locks so launchResume can observe the abort.
              resumeEntry.abort.abort();
              await closeCheckpoint(store, record);
              const updated: SubmissionRecord = {
                ...record,
                status: "unanswered",
                answer: null,
                error: "aborted",
                updatedAt: now(),
              };
              await store.updateSubmission(updated, {
                onlyIfActive: true,
                allowInterrupted: durablePendingActive(),
              });
              activeSubmissions.delete(submissionId);
              waits.push(resumeEntry.promise);
              return { store, waits };
            }
            await closeCheckpoint(store, record);
            activeSubmissions.delete(submissionId);
            const updated: SubmissionRecord = {
              ...record,
              status: "unanswered",
              answer: null,
              error: "aborted",
              updatedAt: now(),
            };
            const written = await store.updateSubmission(updated, {
              onlyIfActive: true,
              allowInterrupted: durablePendingActive(),
            });
            return { result: written ? "aborted" : "settled", waits: [] };
          });
        });
        if (phase1.result !== undefined) return phase1.result;
        // Phase 2: wait for the aborted run/resume task without holding the adapter locks.
        await Promise.allSettled(phase1.waits);
        // Phase 3: quick finalization under the locks; handles a cancel that raced a waiting
        // checkpoint/finalizeInterrupted write and leaves terminal state durable before returning.
        return serial(async () => {
          return withSubmissionLock(submissionId, async () => {
            const store = phase1.store!;
            let latest = await store.findBySubmissionId(submissionId);
            if (!latest) throw new NotFoundError();
            if (latest.status === "unanswered" && latest.error === "aborted") {
              activeSubmissions.delete(submissionId);
              return "aborted";
            }
            if (isTerminalStatus(latest.status)) {
              activeSubmissions.delete(submissionId);
              return "settled";
            }
            const raced = live.get(submissionId);
            if (raced && !raced.ended) {
              // Should not happen after Phase 2, but never leave an aborted run live.
              raced.cancelRequested = true;
              raced.abort.abort();
            }
            await closeCheckpoint(store, latest);
            const updated: SubmissionRecord = {
              ...latest,
              status: "unanswered",
              answer: null,
              error: "aborted",
              updatedAt: now(),
            };
            const written = await store.updateSubmission(updated, {
              onlyIfActive: true,
              allowInterrupted: durablePendingActive(),
            });
            activeSubmissions.delete(submissionId);
            if (written) return "aborted";
            latest = await store.findBySubmissionId(submissionId);
            if (latest?.status === "unanswered" && latest.error === "aborted") return "aborted";
            return "settled";
          });
        });
      })();
      inFlightCancels.set(submissionId, pending);
      try {
        return { state: await pending };
      } finally {
        inFlightCancels.delete(submissionId);
      }
    },

    async status(submissionId: number): Promise<SubmissionStatus> {
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) throw new NotFoundError();
      const store = conversationStore(conversationId);
      const record = await store.findBySubmissionId(submissionId);
      if (!record) throw new NotFoundError();
      const statusRecord: SubmissionStatus = { ...record };
      if (Object.hasOwn(statusRecord, "artifacts")) {
        const artifacts = validatedArtifacts(statusRecord.artifacts);
        if (artifacts === undefined) delete statusRecord.artifacts;
        else statusRecord.artifacts = artifacts;
      }
      if (isTerminalStatus(record.status)) return statusRecord;
      let unresolved: ReturnType<typeof unresolvedPending> = [];
      if (durablePendingActive()) {
        try {
          const checkpoint = await readCheckpointCompat(store, record);
          unresolved = unresolvedPending(checkpoint);
          if (unresolved.length > 0) statusRecord.pendingInputs = unresolved.map(toWirePending);
        } catch (error) {
          reportPersistence("readCheckpoint", error);
        }
      }
      const run = live.get(submissionId);
      if (run && !run.ended) {
        statusRecord.state = unresolved.length > 0
          ? submissionRunState(unresolved.length, run.tools.values())
          : "running";
        return statusRecord;
      }
      if (durablePendingActive()) {
        // Matches DurableProgressFeed: unresolved pending is interrupted, else active/resuming.
        statusRecord.state = unresolved.length > 0 ? "interrupted" : "running";
      } else {
        // Matches TerminalProgressFeed for a non-terminal submission with no live run.
        statusRecord.state = "waiting";
      }
      return statusRecord;
    },

    async progress(submissionId: number): Promise<ProgressFeed> {
      const run = live.get(submissionId);
      if (run && !run.ended) return new LiveProgressFeed(run);
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) throw new NotFoundError();
      const store = conversationStore(conversationId);
      const record = await store.findBySubmissionId(submissionId);
      if (!record) throw new NotFoundError();
      if (isTerminalStatus(record.status) || !durablePendingActive()) {
        return new TerminalProgressFeed(record);
      }
      let checkpoint: RunCheckpoint | undefined;
      try {
        checkpoint = await readCheckpointCompat(store, record);
      } catch (error) {
        reportPersistence("readCheckpoint", error);
      }
      const unresolved = unresolvedPending(checkpoint);
      if (unresolved.length > 0) {
        return new DurableProgressFeed(record, unresolved.map(toWirePending), unresolved);
      }
      return new DurableProgressFeed(record, [], [], "running");
    },

    async toolCalls(submissionId: number, limit: number, cursor?: string): Promise<ToolCallPage> {
      if (!Number.isInteger(limit) || limit < MIN_TOOL_PAGE_LIMIT || limit > MAX_TOOL_PAGE_LIMIT) {
        throw new BadRequestError(
          `limit must be an integer between ${MIN_TOOL_PAGE_LIMIT} and ${MAX_TOOL_PAGE_LIMIT}`,
        );
      }
      if (cursor !== undefined && decodeToolCursor(cursor) === undefined) {
        throw new BadRequestError("invalid cursor");
      }
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) throw new NotFoundError();
      const store = conversationStore(conversationId);
      const exists = await store.findBySubmissionId(submissionId);
      if (!exists) throw new NotFoundError();
      const records = await store.readToolRecords(submissionId);
      const items = records.map((record) => ({ startedAt: record.startedAt, taskId: record.callId, record }));
      const { page, nextCursor } = paginateByStartedAt(items, limit, cursor);
      return { tools: page.map((item) => item.record), nextCursor };
    },

    async prepareSleep(): Promise<AdapterHealth> {
      return serial(async () => {
        readyConfig();
        const assertSleepable = async (): Promise<void> => {
          // Park only when idle or purely waiting on pending inputs. Active runs, resume work and
          // ready_to_resume/resuming checkpoints keep the process alive and return 409.
          const active = [...live.values()].filter((run) => !run.ended);
          if (active.length > 0) throw new BusyError();
          if (resumeTasks.size > 0) throw new BusyError();
          if (durablePendingActive()) {
            // Only inspect candidates we know are non-terminal (populated by submit/recovery), not
            // every historical submission in the durable store.
            for (const [submissionId, conversationId] of [...activeSubmissions]) {
              const store = conversationStore(conversationId);
              const record = await store.findBySubmissionId(submissionId);
              if (!record || isTerminalStatus(record.status)) {
                activeSubmissions.delete(submissionId);
                continue;
              }
              if (record.status === "running") throw new BusyError();
              let checkpoint: RunCheckpoint | undefined;
              try {
                checkpoint = await readCheckpointCompat(store, record);
              } catch {
                throw new BusyError();
              }
              if (!checkpoint || checkpoint.phase !== "waiting") throw new BusyError();
            }
          }
        };
        await assertSleepable();
        state = "sleeping";
        await dispose();
        return health();
      });
    },

    async wake(): Promise<AdapterHealth> {
      return serial(async () => {
        // Waking is for a restarted process. Fresh in-flight runs refuse; recovery runs already
        // launched by open() are fine and are not restarted.
        const active = [...live.values()].filter((run) => !run.ended);
        if (active.some((run) => !run.recovered)) {
          throw new BusyError("cannot wake while a run is in flight in this process");
        }
        // A sleeping adapter has a resolved config but disposed provider/model/runner; re-open either way.
        await openInternal();
        if (durablePendingActive()) await recoverFromDisk();
        else await resumeUnfinishedLegacy();
        return health();
      });
    },
  };
}

/**
 * Backwards-compatible alias for {@link createOpenAISpikeHarnessAdapter}, kept so the self-contained
 * `server.ts` and the standalone adapter tests that import this module directly keep working. The
 * framework-facing `createOpenAIHarnessAdapter` (structural `HarnessAdapter` seam) lives in
 * `./framework-adapter.js` and is what `./index.js` exports under that name.
 */
export const createOpenAIHarnessAdapter = createOpenAISpikeHarnessAdapter;

// A tiny helper so `conversationStore` can throw before config is built without importing ConfigError.
class ConfigError_unopened extends AdapterHttpError {
  constructor() {
    super(503, "Adapter is not ready");
  }
}

// ---------------------------------------------------------------------------------------------
// Progress feeds
// ---------------------------------------------------------------------------------------------

class LiveProgressFeed implements ProgressFeed {
  private started = false;
  private listeners?: ProgressListeners;

  constructor(private readonly run: LiveRun) {}

  start(listeners: ProgressListeners): void {
    if (this.started) return;
    this.started = true;
    this.listeners = listeners;
    this.run.listeners.add(listeners);
    const pendingInputs = this.run.finalPendingInputs ?? [...this.run.livePending.values()].map(toWirePending);
    const tools = [...this.run.tools.values()];
    const snapshot: ProgressSnapshot = {
      seq: this.run.sequence,
      submissionId: this.run.submission.submissionId,
      state: submissionRunState(pendingInputs.length, tools),
      thinking: this.run.thinking,
      text: this.run.text,
      tools,
      ...(pendingInputs.length === 0 ? {} : { pendingInputs }),
      updatedAt: new Date().toISOString(),
    };
    listeners.onSnapshot(snapshot);
    if (this.run.ended) listeners.onEnd();
  }

  async stop(): Promise<void> {
    if (this.listeners) this.run.listeners.delete(this.listeners);
  }
}

class TerminalProgressFeed implements ProgressFeed {
  constructor(private readonly record: SubmissionRecord) {}

  start(listeners: ProgressListeners): void {
    listeners.onSnapshot({
      seq: 1,
      submissionId: this.record.submissionId,
      state: "waiting",
      thinking: "",
      text: this.record.answer ?? "",
      tools: [],
      updatedAt: new Date(this.record.updatedAt).toISOString(),
    });
    listeners.onEnd();
  }

  async stop(): Promise<void> {
    /* nothing to detach */
  }
}

class DurableProgressFeed implements ProgressFeed {
  constructor(
    private readonly record: SubmissionRecord,
    private readonly pendingInputs: PendingInput[],
    private readonly pendingEntries: PendingEntry[],
    private readonly state: ProgressSnapshot["state"] = "interrupted",
  ) {}

  start(listeners: ProgressListeners): void {
    const tools: ProgressTool[] = this.pendingEntries.map((entry) => ({
      callId: entry.callId ?? entry.id,
      name: entry.name,
      status: "interrupted",
      arguments: entry.arguments,
    }));
    listeners.onSnapshot({
      seq: 1,
      submissionId: this.record.submissionId,
      state: this.state,
      thinking: "",
      text: "",
      tools,
      ...(this.pendingInputs.length === 0 ? {} : { pendingInputs: this.pendingInputs }),
      updatedAt: new Date(this.record.updatedAt).toISOString(),
    });
    listeners.onEnd();
  }

  async stop(): Promise<void> {
    /* nothing to detach */
  }
}

/** Re-exported for the server and tests: the agent input item type used by the file history store. */
export type { AgentInputItem };
