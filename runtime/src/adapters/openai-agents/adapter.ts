/**
 * `createOpenAISpikeHarnessAdapter` — the spike implementation of the Runtime Protocol v1 harness
 * surface on top of the OpenAI Agents SDK (`@openai/agents@0.24.0`).
 *
 * What this adapter is faithful about:
 * - one `Runner.run(..., { stream: true })` per submission, mapped to the protocol `progress` SSE
 *   snapshot (full replacement, not deltas) and to retained `ToolCallRecord`s;
 * - a local file `Session` and local durable directory state (no hosted OpenAI session);
 * - tracing is disabled and never exported (decision C①);
 * - `prepareSleep` refuses while a run is in flight; `wake` refuses to resume an unfinished run.
 *
 * What it honestly does not do (declared in `capabilities()` and the design doc): nested
 * `agent.asTool` calls, hosted tools, handoffs, approvals/HITL, images, cancel, and durable
 * resume of an interrupted run. `wake` throws `UnsupportedError` when a persisted run is still
 * marked running.
 */

import {
  Agent,
  OpenAIProvider,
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
import { PROTOCOL_VERSION, type Capabilities, type ProtocolObject, type ToolCallDiagnostic, type ToolCallPage } from "../../protocol.js";
import {
  DEFAULT_TOOL_PAGE_LIMIT,
  MAX_TOOL_PAGE_LIMIT,
  MIN_TOOL_PAGE_LIMIT,
  boundToolCallRecord,
  decodeToolCursor,
  paginateByStartedAt,
} from "../../tool-audit.js";
import { applyTracingPolicy, resolveConfig, type ResolvedConfig } from "./config.js";
import { createFileSession } from "./session.js";
import { ConversationStore, WorkspaceStore, isValidAggregateId, readJsonFile, type SubmissionIndex } from "./store.js";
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

/** 501: the operation is not implemented in this spike. */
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
  abort: AbortController;
  sequence: number;
  signature: string;
  completion: Promise<void>;
}

const DEFAULT_AGGREGATE_ID = "default";
// The SDK agent is a single generic coding agent; conversation identity comes from the session.
const AGENT_NAME = "vela";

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

function normalizeUsage(usage: Usage | undefined): ProtocolObject | undefined {
  if (!usage) return undefined;
  const out: ProtocolObject = {
    requests: usage.requests,
    inputTokens: usage.inputTokens,
    outputTokens: usage.outputTokens,
    totalTokens: usage.totalTokens,
  };
  return out;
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

/**
 * Create the spike adapter. The returned object is the live harness; `open()` must be called before
 * `submit()`.
 */
export function createOpenAISpikeHarnessAdapter(options: OpenAIAdapterOptions = {}): OpenAIHarnessAdapter {
  const env = options.env ?? process.env;
  const now = options.now ?? (() => Date.now());
  const harnessId = options.harnessId ?? env.VELA_HARNESS_ID ?? OPENAI_HARNESS;
  let state: AdapterHealth["state"] = "closed";
  let config: ResolvedConfig | undefined;
  let workspace: WorkspaceStore | undefined;
  let provider: OpenAIProvider | undefined;
  let model: Awaited<ReturnType<OpenAIProvider["getModel"]>> | undefined;
  let runner: Runner | undefined;
  let tail: Promise<unknown> = Promise.resolve();

  const live = new Map<number, LiveRun>();

  const serial = <T>(fn: () => Promise<T>): Promise<T> => {
    const next = tail.then(fn);
    tail = next.then(
      () => undefined,
      () => undefined,
    );
    return next;
  };

  const conversationStore = (conversationId: string): ConversationStore => {
    if (!config) throw new ConfigError_unopened();
    return new ConversationStore(config.workspaceRoot, conversationId);
  };

  const health = (): AdapterHealth => ({
    state,
    harness: OPENAI_HARNESS,
    harnessId,
    ...(config === undefined ? {} : { model: config.model, api: config.api, baseURL: config.baseURL }),
  });

  async function openInternal(): Promise<AdapterHealth> {
    if (state === "ready") return health();
    await dispose();
    state = "opening";
    try {
      config = resolveConfig(options, env);
      applyTracingPolicy();
      workspace = new WorkspaceStore(config.adapterRoot);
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

  /** Persist one settled tool call and fold it into the live snapshot. Errors never fail the tool. */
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
    } catch {
      // The retained history must never fail a run; the live snapshot still carries the call.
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

  async function executeRun(run: LiveRun): Promise<void> {
    const submission = run.submission;
    const store = conversationStore(submission.conversationId);
    await store.ensure();
    const session = createFileSession(store.sessionFile, submission.conversationId);
    const tools = createLocalTools({
      cwd: store.cwd,
      now,
      sink: { settle: (captured) => settleToolCall(run, captured) },
    });
    const agent = new Agent({
      name: AGENT_NAME,
      instructions: config?.instructions ?? "",
      model: model!,
      tools,
    });

    let status: SubmissionRecord["status"] = "done";
    let answer: string | null = null;
    let errorText: string | null = null;
    let usage: ProtocolObject | undefined;
    try {
      const result = await runner!.run(agent, submission.prompt, {
        stream: true,
        session,
        signal: run.abort.signal,
      });
      for await (const event of result) handleEvent(run, event);
      await result.completed;
      const interruptions = result.interruptions ?? [];
      if (interruptions.length > 0) status = "interrupted";
      answer = finalAnswer(result.newItems, result.finalOutput);
      usage = normalizeUsage(result.state.usage);
      try {
        await store.writeRunState(submission.submissionId, result.state.toString());
      } catch {
        /* best effort; the spike never resumes this state */
      }
    } catch (error) {
      if (run.abort.signal.aborted) {
        status = "unanswered";
        errorText = "run aborted";
      } else {
        status = "error";
        errorText = error instanceof Error ? error.message : String(error);
      }
    }

    run.text = answer ?? run.text;
    emit(run, true);
    const updated: SubmissionRecord = {
      ...submission,
      status,
      answer,
      error: errorText,
      ...(usage === undefined ? {} : { usage }),
      updatedAt: now(),
    };
    try {
      await conversationStore(submission.conversationId).upsertSubmission(updated);
    } catch {
      /* keep the in-memory record authoritative for this process */
    }
    run.submission = updated;
    live.delete(submission.submissionId);
    endRun(run);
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
          cancel: false,
          suspend: true,
          durableResume: false,
        },
      };
    },

    open,

    async close(): Promise<void> {
      return serial(async () => {
        const runs = [...live.values()];
        for (const run of runs) run.abort.abort();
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

    async submit(requestId: string, prompt: string, aggregateId = DEFAULT_AGGREGATE_ID): Promise<SubmitResult> {
      return serial(async () => {
        readyConfig();
        if (typeof requestId !== "string" || requestId.trim() === "" || requestId.length > 200) {
          throw new BadRequestError("requestId must be 1-200 characters");
        }
        if (typeof prompt !== "string" || prompt.trim() === "") {
          throw new BadRequestError("prompt is required");
        }
        if (!isValidAggregateId(aggregateId)) throw new BadRequestError("invalid aggregateId");

        const conversationId = await resolveConversationId(aggregateId);
        const store = conversationStore(conversationId);
        await store.ensure();
        // Idempotent admission: the same (conversation, requestId) returns the original submission.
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
          model: config!.model,
          api: config!.api,
          createdAt: now(),
          updatedAt: now(),
        };
        await store.upsertSubmission(record);

        const run: LiveRun = {
          submission: record,
          text: "",
          thinking: "",
          tools: new Map(),
          listeners: new Set(),
          ended: false,
          abort: new AbortController(),
          sequence: 0,
          signature: "",
          completion: Promise.resolve(),
        };
        live.set(submissionId, run);
        // Start the run without blocking admission; the model call may take a while.
        run.completion = executeRun(run).catch(() => undefined);
        return { submissionId, requestId };
      });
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
        const active = [...live.values()].filter((run) => !run.ended);
        if (active.length > 0) throw new BusyError();
        state = "sleeping";
        await dispose();
        return health();
      });
    },

    async wake(): Promise<AdapterHealth> {
      return serial(async () => {
        if (config === undefined) {
          // Never opened: waking resolves configuration for the first time.
          return openInternal();
        }
        const workspaceStore = workspace ?? new WorkspaceStore(config.adapterRoot);
        const index = await readJsonFile<SubmissionIndex>(workspaceStore.submissionsIndexFile);
        const conversationIds = new Set(Object.values(index?.entries ?? {}));
        for (const conversationId of conversationIds) {
          const records = await conversationStore(conversationId).readSubmissions();
          const unfinished = records.filter((record) => record.status === "running");
          if (unfinished.length > 0) {
            throw new UnsupportedError(WAKE_UNSUPPORTED_MESSAGE);
          }
        }
        return openInternal();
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

/** The default resumed-run error message, reused by tests. */
export const WAKE_UNSUPPORTED_MESSAGE =
  "cannot resume an unfinished run in this spike: RunState restore of an in-flight run is not implemented";

// A tiny helper so `readyConfig` can throw before config is built without importing ConfigError.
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

/** Re-exported for the server and tests: the agent input item type used by the file session. */
export type { AgentInputItem };
