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
  PROTOCOL_VERSION,
  validateConfigRef,
  type CancelRequest,
  type CancelState,
  type Capabilities,
  type ConfigRef,
  type ProtocolObject,
  type RunUsage,
  type ToolCallDiagnostic,
  type ToolCallPage,
  type ToolCallRecord,
} from "../../protocol.js";
import {
  DEFAULT_TOOL_PAGE_LIMIT,
  MAX_TOOL_PAGE_LIMIT,
  MIN_TOOL_PAGE_LIMIT,
  boundToolCallRecord,
  decodeToolCursor,
  paginateByStartedAt,
} from "../../tool-audit.js";
import { applyTracingPolicy, resolveConfig, type ResolvedConfig } from "./config.js";
import { createFileSession, FileSession } from "./session.js";
import { FileSessionStore, FileWorkspaceStore, isValidAggregateId } from "./store.js";
import type {
  PersistenceError,
  PersistenceErrorReporter,
  SessionStore,
  StorageBackend,
  WorkspaceStore,
} from "./storage.js";
import { createLocalTools } from "./tools.js";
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
  readonly state: { toString(): string; readonly usage: Usage; readonly history: AgentInputItem[] };
  readonly newItems: RunItem[];
  readonly finalOutput: unknown;
  readonly interruptions?: readonly unknown[];
  readonly completed: Promise<void>;
};

const DEFAULT_AGGREGATE_ID = "default";
// The SDK agent is a single generic coding agent; conversation identity comes from the session file.
const AGENT_NAME = "vela";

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

/**
 * Create the adapter. The returned object is the live harness; `open()` must be called before
 * `submit()`.
 */
export function createOpenAISpikeHarnessAdapter(options: OpenAIAdapterOptions = {}): OpenAIHarnessAdapter {
  const env = options.env ?? process.env;
  const now = options.now ?? (() => Date.now());
  const harnessId = options.harnessId ?? env.VELA_HARNESS_ID ?? OPENAI_HARNESS;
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

  const open = (): Promise<AdapterHealth> => serial(openInternal);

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
    };
  }

  /** Build the generic coding agent for one run, wiring the run's tool sink and replay guard. */
  function buildAgent(run: LiveRun, store: SessionStore, replay?: ReadonlyMap<string, ToolCallRecord>): Agent {
    const tools = createLocalTools({
      cwd: store.cwd,
      now,
      sink: { settle: (captured) => settleToolCall(run, captured) },
      ...(replay === undefined ? {} : { replay }),
    });
    return new Agent({
      name: AGENT_NAME,
      instructions: config?.instructions ?? "",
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

  /** Persist one `RunState` checkpoint; a failed checkpoint never aborts the run. */
  async function persistRunState(run: LiveRun, result: StreamedRun): Promise<void> {
    try {
      await conversationStore(run.submission.conversationId).writeRunState(
        run.submission.submissionId,
        result.state.toString(),
      );
    } catch (error) {
      reportPersistence("writeRunState", error);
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
      if (isCheckpointEvent(event)) await persistRunState(run, result);
    }
    await result.completed;
  }

  /** Apply the terminal status with a compare-and-set so a stale run cannot clobber a newer one. */
  async function finalizeRun(
    run: LiveRun,
    fields: { status: SubmissionState; answer: string | null; error: string | null; usage?: RunUsage[] },
  ): Promise<void> {
    const submissionId = run.submission.submissionId;
    const updated: SubmissionRecord = {
      ...run.submission,
      status: fields.status,
      answer: fields.answer,
      error: fields.error,
      ...(fields.usage === undefined ? {} : { usage: fields.usage }),
      updatedAt: now(),
    };
    try {
      const written = await conversationStore(run.submission.conversationId).updateSubmission(updated, {
        onlyIfActive: true,
      });
      run.submission = written
        ? updated
        : ((await conversationStore(run.submission.conversationId).findBySubmissionId(submissionId)) ?? updated);
    } catch (error) {
      reportPersistence("updateSubmission", error);
      run.submission = updated; // keep the in-memory record authoritative for this process
    }
    live.delete(submissionId);
    endRun(run);
  }

  /** Mark an unfinished submission as interrupted with a reason, without re-running it. */
  async function degradeSubmission(
    store: SessionStore,
    record: SubmissionRecord,
    reason: string,
  ): Promise<void> {
    const degraded: SubmissionRecord = {
      ...record,
      status: "interrupted",
      error: reason,
      updatedAt: now(),
    };
    try {
      await store.updateSubmission(degraded, { onlyIfActive: true });
    } catch (error) {
      reportPersistence("updateSubmission", error);
    }
  }

  /** Persist one settled tool call and fold it into the live snapshot. Errors are reported, not swallowed. */
  async function settleToolCall(run: LiveRun, captured: CapturedToolCall): Promise<void> {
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

  function emit(run: LiveRun, force = false): void {
    if (run.listeners.size === 0) return;
    const signature = JSON.stringify({ text: run.text, thinking: run.thinking, tools: [...run.tools.values()] });
    if (!force && signature === run.signature) return;
    run.signature = signature;
    run.sequence += 1;
    const snapshot: ProgressSnapshot = {
      seq: run.sequence,
      submissionId: run.submission.submissionId,
      state: "running",
      thinking: run.thinking,
      text: run.text,
      tools: [...run.tools.values()],
      updatedAt: new Date(now()).toISOString(),
    };
    for (const listener of run.listeners) listener.onSnapshot(snapshot);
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
    const item = streamEvent.item;
    if (item.type === "tool_call_item") {
      const raw = item.rawItem as FunctionCallItem;
      const existing = run.tools.get(raw.callId);
      run.tools.set(raw.callId, {
        callId: raw.callId,
        name: raw.name,
        status: "running",
        arguments: parseArguments(raw.arguments),
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    } else if (item.type === "tool_call_output_item") {
      const raw = item.rawItem as FunctionCallResultItem;
      const existing = run.tools.get(raw.callId);
      // The sink settles our local tools before this event; only fill in if it did not.
      if (existing === undefined || (existing.status !== "done" && existing.status !== "error")) {
        const output =
          typeof (item as { output?: unknown }).output === "string"
            ? ((item as { output: string }).output)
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
      run.text = messageText(item);
    } else if (item.type === "reasoning_item") {
      const raw = item.rawItem as { content?: Array<{ type?: string; text?: string }> };
      for (const part of raw.content ?? []) {
        if (part?.type === "input_text" && typeof part.text === "string") run.thinking += part.text;
      }
    }
    emit(run);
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
      await persistRunState(run, result);
      await consumeRun(run, result);
      const interruptions = result.interruptions ?? [];
      const answer = finalAnswer(result.newItems, result.finalOutput);
      const usage = runUsageFromSdk(result.state.usage, effectiveModelName(model, run.submission.model));
      await persistHistory(session, result);
      await persistRunState(run, result);
      await finalizeRun(run, {
        status: interruptions.length > 0 ? "interrupted" : "done",
        answer,
        error: null,
        ...(usage === undefined ? {} : { usage }),
      });
    } catch (error) {
      if (result) await persistHistory(session, result);
      if (run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) });
      } else {
        await finalizeRun(run, { status: "error", answer: null, error: messageOf(error) });
      }
    }
  }

  /**
   * Resume one persisted `running` submission from its `RunState` checkpoint. A restore failure is a
   * safe degradation (mark interrupted + reason), never a silent re-run.
   */
  async function resumeSubmission(record: SubmissionRecord, serialized: string): Promise<void> {
    const store = conversationStore(record.conversationId);
    await store.ensure();
    const session = createFileSession(store.sessionFile, record.conversationId);
    const replay = new Map<string, ToolCallRecord>();
    for (const toolRecord of await store.readToolRecords(record.submissionId)) {
      replay.set(toolRecord.callId, toolRecord);
    }
    const run = makeLiveRun(record);
    const agent = buildAgent(run, store, replay);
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
        await consumeRun(run, result);
        const interruptions = result.interruptions ?? [];
        const answer = finalAnswer(result.newItems, result.finalOutput);
        const usage = runUsageFromSdk(result.state.usage, effectiveModelName(model, record.model));
        await persistHistory(session, result);
        await persistRunState(run, result);
        await finalizeRun(run, {
          status: interruptions.length > 0 ? "interrupted" : "done",
          answer,
          error: null,
          ...(usage === undefined ? {} : { usage }),
        });
      } catch (error) {
        if (run.abort.signal.aborted) {
          await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) });
        } else {
          await finalizeRun(run, { status: "error", answer: null, error: messageOf(error) });
        }
      }
    })();
  }

  /**
   * Resume every persisted `running` submission. Checkpoints are attempted with the SDK; a missing
   * or unrestorable checkpoint degrades that submission rather than throwing.
   */
  async function resumeUnfinished(): Promise<void> {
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
        await resumeSubmission(record, serialized);
      }
    }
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
        const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
        if (conversationId === undefined) throw new NotFoundError();
        const store = conversationStore(conversationId);
        const record = await store.findBySubmissionId(submissionId);
        if (!record) throw new NotFoundError();
        if (record.status !== "running") return "settled";
        const run = live.get(submissionId);
        if (run && !run.ended) {
          run.cancelRequested = true;
          run.abort.abort();
          await run.completion;
          // A run that finished normally just before the abort landed is settled, not aborted.
          const latest = await store.findBySubmissionId(submissionId);
          if (latest?.status === "unanswered" && latest.error === "aborted") return "aborted";
          return "settled";
        }
        const updated: SubmissionRecord = {
          ...record,
          status: "unanswered",
          answer: null,
          error: "aborted",
          updatedAt: now(),
        };
        return (await store.updateSubmission(updated, { onlyIfActive: true })) ? "aborted" : "settled";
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
      const record = await conversationStore(conversationId).findBySubmissionId(submissionId);
      if (!record) throw new NotFoundError();
      return record;
    },

    async progress(submissionId: number): Promise<ProgressFeed> {
      const run = live.get(submissionId);
      if (run && !run.ended) return new LiveProgressFeed(run);
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) throw new NotFoundError();
      const record = await conversationStore(conversationId).findBySubmissionId(submissionId);
      if (!record) throw new NotFoundError();
      return new TerminalProgressFeed(record);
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
        // Park only when idle; an in-flight run keeps the process alive and returns 409 so the
        // supervisor retries later. Because every write is awaited before this point, parking cannot
        // drop the session/submission/tool indexes.
        const active = [...live.values()].filter((run) => !run.ended);
        if (active.length > 0) throw new BusyError();
        state = "sleeping";
        await dispose();
        return health();
      });
    },

    async wake(): Promise<AdapterHealth> {
      return serial(async () => {
        // Waking is for a restarted process. Resuming alongside live runs in this process would let
        // two runs write the same submission; refuse instead.
        if ([...live.values()].some((run) => !run.ended)) {
          throw new BusyError("cannot wake while a run is in flight in this process");
        }
        // A sleeping adapter has a resolved config but disposed provider/model/runner; re-open either way.
        await openInternal();
        await resumeUnfinished();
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
    const snapshot: ProgressSnapshot = {
      seq: this.run.sequence,
      submissionId: this.run.submission.submissionId,
      state: "running",
      thinking: this.run.thinking,
      text: this.run.text,
      tools: [...this.run.tools.values()],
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

/** Re-exported for the server and tests: the agent input item type used by the file history store. */
export type { AgentInputItem };
