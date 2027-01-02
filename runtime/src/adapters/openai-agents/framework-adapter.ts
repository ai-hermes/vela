/**
 * Framework-compatible shim: adapts the OpenAI Agents spike adapter to the frozen `HarnessAdapter`
 * seam that the framework owns at `runtime/src/harness/adapter.ts`.
 *
 * `index.ts` exports the factory under the name the framework's dynamic loader looks for
 * (`createOpenAIHarnessAdapter`), so the compiled module can be loaded by
 * `VELA_HARNESS_ADAPTER=openai-agents`.
 *
 * Error compatibility: the framework envelope maps adapter errors by `error.name`. Every error
 * raised by the spike is therefore translated to a fresh `Error` carrying the seam's exact name and
 * — for `HttpError` — its `status`, instead of importing the seam's error classes.
 */

import type { Readable } from "node:stream";
import type { AdapterSubmitRequest } from "../../harness/adapter.js";
import type {
  CancelRequest,
  CancelState,
  Capabilities,
  InputRequest,
  ModelRef,
  PendingInput,
  ToolCallPage,
} from "../../protocol.js";
import {
  AdapterHttpError,
  BusyError,
  NotFoundError,
  UnsupportedError,
  createOpenAIHarnessAdapter as createOpenAISpikeHarnessAdapter,
} from "./adapter.js";
import { resolveDurablePending } from "./config.js";
import {
  OPENAI_HARNESS,
  type AdapterHealth,
  type OpenAIAdapterOptions,
  type ProgressFeed,
  type SubmissionRecord,
  type SubmissionStatus,
} from "./types.js";

/** Neutral harness health; mirrors the seam's `AdapterHealth` (`epoch` is unused by this adapter). */
export interface FrameworkAdapterHealth {
  state: string;
  harnessId: string;
  epoch?: number;
  [key: string]: unknown;
}

/** Neutral submission status; mirrors the seam's `AdapterSubmissionStatus`. */
export type FrameworkSubmissionStatus = "queued" | "placed" | "done" | "unanswered";

export interface FrameworkArtifactContent {
  mediaType: string;
  size: number;
  digest: string;
  stream: Readable;
}

/** Neutral submission view; mirrors the seam's `AdapterSubmission` (opaque `answer`/extra fields). */
export interface FrameworkSubmission {
  submissionId: number;
  status: FrameworkSubmissionStatus;
  answer?: unknown;
  reason?: string;
  /** v2 §4.1: present only for non-terminal submissions; omitted once terminal. */
  state?: "running" | "waiting" | "interrupted";
  [key: string]: unknown;
}

/** The structural `HarnessAdapter` surface this shim implements. */
export interface FrameworkCompatibleAdapter {
  syncToolAudit(submissionId: number): Promise<void>;
  /** Stable harness identity; never changes across a process restart. */
  readonly harnessId: string;
  readonly deferToolCallPolicyValidation: true;
  capabilities(): Capabilities;
  open(): Promise<AdapterHealth>;
  close(): Promise<void>;
  health(): AdapterHealth;
  ready(): Promise<void>;
  submit(input: AdapterSubmitRequest): Promise<FrameworkSubmission>;
  submitWithRawConfig(input: AdapterSubmitRequest, config: unknown): Promise<FrameworkSubmission>;
  cancel(submissionId: number, options?: CancelRequest): Promise<{ state: CancelState }>;
  status(submissionId: number): Promise<FrameworkSubmission | undefined>;
  progress(submissionId: number, signal: AbortSignal, emit: (snapshot: unknown) => void): Promise<void>;
  toolCalls(submissionId: number, options: { limit: number; cursor?: string }): Promise<ToolCallPage>;
  artifactContent(
    submissionId: number,
    artifactId: string,
  ): Promise<FrameworkArtifactContent | undefined>;
  cleanupArtifacts(submissionId: number): Promise<void>;
  prepareSleep(): Promise<void>;
  wake(): Promise<void>;
  input?(submissionId: number, request: InputRequest): Promise<{ inputId: string }>;
}

/** Factory options the framework's loader passes; `connection` is ignored by this adapter. */
export interface CreateFrameworkAdapterOptions {
  toolAudit?: OpenAIAdapterOptions["toolAudit"];
  harnessId?: string;
  env?: NodeJS.ProcessEnv;
  workspaceRoot?: string;
  localTools?: OpenAIAdapterOptions["localTools"];
}

/** §7.6: effective wire model for a submission; legacy records fall back to the harness label. */
function submissionModelRef(record: SubmissionRecord): ModelRef {
  return record.modelRef ?? { provider: OPENAI_HARNESS, id: record.model };
}

function namedError(name: string, message: string, status?: number): Error {
  const error = new Error(message);
  error.name = name;
  if (status !== undefined) (error as Error & { status?: number }).status = status;
  return error;
}

/**
 * Translate a spike error into the seam error name the framework envelope maps by. `BusyError` /
 * `UnsupportedError` / `NotFoundError` extend `AdapterHttpError`, so the subclasses are tested first.
 */
function translate(error: unknown): never {
  if (error instanceof BusyError) throw namedError("AdapterBusyError", error.message);
  if (error instanceof UnsupportedError) throw namedError("AdapterUnsupportedError", error.message);
  if (error instanceof NotFoundError) throw namedError("AdapterNotFoundError", error.message);
  if (error instanceof AdapterHttpError) throw namedError("HttpError", error.message, error.status);
  // Not a spike adapter error (e.g. a ConfigError from open()); keep it so the envelope reports it.
  throw error;
}

/**
 * Map one spike submission record to the neutral view. `running` becomes `placed` (admitted, not
 * terminal); `done` produces the `answerEntry` the control plane already parses; everything else is
 * `unanswered` with the error text as `reason`.
 */
export function frameworkSubmissionView(
  record: SubmissionStatus,
  durablePending = false,
): FrameworkSubmission {
  const config = record.config === undefined ? {} : { config: record.config };
  const usage = record.usage === undefined ? {} : { usage: record.usage };
  const artifacts = record.artifacts === undefined ? {} : { artifacts: record.artifacts };
  const budgetCharge = (record as SubmissionRecord & { budgetCharge?: Record<string, number | boolean> }).budgetCharge;
  const budget = budgetCharge === undefined ? {} : { budgetCharge };
  const pendingInputs = (record as SubmissionRecord & { pendingInputs?: PendingInput[] }).pendingInputs;
  const pending = pendingInputs === undefined || pendingInputs.length === 0 ? {} : { pendingInputs };
  const recordState = (record as SubmissionRecord & { state?: "running" | "waiting" | "interrupted" }).state;
  const state = recordState === undefined ? {} : { state: recordState };
  const modelRef = submissionModelRef(record);
  if (record.status === "done") {
    return {
      submissionId: record.submissionId,
      status: "done",
      model: modelRef,
      answerEntry: {
        model: [
          {
            provider: modelRef.provider,
            model: modelRef.id,
            content: [{ type: "text", text: record.answer ?? "" }],
          },
        ],
      },
      ...config,
      ...artifacts,
      ...usage,
      ...budget,
    };
  }
  if (record.status === "running" || (record.status === "interrupted" && durablePending)) {
    return {
      submissionId: record.submissionId,
      status: "placed",
      model: modelRef,
      ...config,
      ...artifacts,
      ...state,
      ...pending,
    };
  }
  return {
    submissionId: record.submissionId,
    status: "unanswered",
    model: modelRef,
    ...(record.error === null ? {} : { reason: record.error }),
    ...config,
    ...artifacts,
    ...usage,
    ...budget,
  };
}

/**
 * Create the framework-compatible adapter. The factory is side-effect free: it resolves the harness
 * id and constructs the spike adapter, but does not read credentials, open a connection or call the
 * model until `open()`/`ready()`.
 */
export function createOpenAIHarnessAdapter(
  options: CreateFrameworkAdapterOptions = {},
): FrameworkCompatibleAdapter {
  const env = options.env ?? process.env;
  const harnessId = options.harnessId?.trim() || env.VELA_HARNESS_ID?.trim() || OPENAI_HARNESS;
  const spikeOptions: OpenAIAdapterOptions = {
    harnessId,
    toolAudit: options.toolAudit,
    ...(options.env === undefined ? {} : { env: options.env }),
    ...(options.workspaceRoot === undefined ? {} : { workspaceRoot: options.workspaceRoot }),
    ...(options.localTools === undefined ? {} : { localTools: options.localTools }),
  };
  const spike = createOpenAISpikeHarnessAdapter(spikeOptions);
  const pendingEnabled = resolveDurablePending(undefined, env);

  async function submitWithRawConfig(input: AdapterSubmitRequest, rawConfig: unknown): Promise<FrameworkSubmission> {
    try {
      const result = await spike.submit(
        input.requestId ?? "",
        input.prompt,
        input.aggregateId,
        rawConfig,
        { tenantId: input.tenantId, agentId: input.agentId },
        input.runBudget,
        input.toolCallPolicy,
        input.model,
      );
      return { submissionId: result.submissionId, status: "placed" };
    } catch (error) {
      translate(error);
    }
  }

  const adapter: FrameworkCompatibleAdapter = {
    harnessId,
    deferToolCallPolicyValidation: true,

    capabilities: () => spike.capabilities(),
    syncToolAudit: (submissionId) => spike.syncToolAudit(submissionId),

    open: () => spike.open(),

    close: () => spike.close(),

    health: () => spike.health(),

    async ready(): Promise<void> {
      if (spike.ready()) return;
      throw namedError("HttpError", "Adapter is not ready", 503);
    },

    submit(input): Promise<FrameworkSubmission> {
      return submitWithRawConfig(input, input.config);
    },

    submitWithRawConfig,

    async cancel(
      submissionId: number,
      cancelOptions?: CancelRequest,
    ): Promise<{ state: CancelState }> {
      try {
        return await spike.cancel(submissionId, cancelOptions);
      } catch (error) {
        translate(error);
      }
    },

    async status(submissionId: number): Promise<FrameworkSubmission | undefined> {
      try {
        return frameworkSubmissionView(await spike.status(submissionId), pendingEnabled);
      } catch (error) {
        // The seam returns `undefined` for an unknown submission; the envelope answers 404.
        if (error instanceof NotFoundError) return undefined;
        translate(error);
      }
    },

    async progress(
      submissionId: number,
      signal: AbortSignal,
      emit: (snapshot: unknown) => void,
    ): Promise<void> {
      let feed: ProgressFeed;
      try {
        // Resolve before emitting so an unknown id throws (AdapterNotFoundError) before any frame.
        feed = await spike.progress(submissionId);
      } catch (error) {
        translate(error);
      }
      await new Promise<void>((resolve) => {
        let finished = false;
        const finish = () => {
          if (finished) return;
          finished = true;
          resolve();
        };
        const abort = () => {
          void feed.stop().then(finish, finish);
        };
        if (signal.aborted) {
          abort();
          return;
        }
        signal.addEventListener("abort", abort, { once: true });
        feed.start({ onSnapshot: emit, onEnd: finish });
      });
    },

    async artifactContent(submissionId: number, artifactId: string) {
      try {
        return await spike.artifactContent(submissionId, artifactId);
      } catch (error) {
        translate(error);
      }
    },

    async cleanupArtifacts(submissionId: number): Promise<void> {
      try {
        await spike.cleanupArtifacts(submissionId);
      } catch (error) {
        translate(error);
      }
    },

    async toolCalls(
      submissionId: number,
      toolOptions: { limit: number; cursor?: string },
    ): Promise<ToolCallPage> {
      try {
        return await spike.toolCalls(submissionId, toolOptions.limit, toolOptions.cursor);
      } catch (error) {
        translate(error);
      }
    },

    async prepareSleep(): Promise<void> {
      try {
        await spike.prepareSleep();
      } catch (error) {
        translate(error);
      }
    },

    async wake(): Promise<void> {
      try {
        await spike.wake();
      } catch (error) {
        translate(error);
      }
    },
  };
  if (pendingEnabled) {
    adapter.input = async (submissionId: number, request: InputRequest) => {
      try {
        return await spike.input(submissionId, request);
      } catch (error) {
        translate(error);
      }
    };
  }
  return adapter;
}
