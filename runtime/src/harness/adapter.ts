/**
 * `HarnessAdapter` — the frozen seam between the runtime's HTTP envelope (`server.ts`) and one
 * concrete durable-agent harness.
 *
 * `server.ts` owns authentication, routing, request validation, JSON/SSE encoding and error
 * mapping. An adapter owns the harness behind those routes: lifecycle (`open`/`close`/`health`),
 * readiness, admission (`submit`), status, the progress feed, retained tool history, and the
 * `prepare-sleep`/`wake` pair. Nothing in this module references a pi-durable internal type; the
 * wire shapes it produces are the harness-neutral `ProtocolCapabilities` / `ToolCallPage` from
 * `protocol.ts`. The prose contract is `docs/runtime-protocol.md` (v1, frozen).
 *
 * ## Selecting an adapter
 *
 * `VELA_HARNESS_ADAPTER` chooses the implementation at process start and defaults to
 * `pi-durable`:
 *
 * - `pi-durable` — loads `../adapters/pi-durable/adapter.js`, which wraps the existing
 *   `AgentRuntime`.
 * - `openai-agents` — dynamically imports the module below and calls
 *   `createOpenAIHarnessAdapter(options)`. This module is **not** a compile-time dependency: if
 *   it is missing (or exports no factory), startup fails with a clear error instead of a build
 *   failure. `VELA_OPENAI_ADAPTER_MODULE` overrides the module specifier; tests may also inject
 *   `importModule`.
 * - Any other value is rejected at startup.
 *
 * ## OpenAI Agents factory contract
 *
 * The factory is called with:
 *
 * ```ts
 * createOpenAIHarnessAdapter({
 *   harnessId,        // required: the stable harness identity for this process
 *   connection?,      // optional pg PoolConfig the envelope may share; undefined = derive from env
 *   workspaceRoot?,   // optional per-conversation workspace root; envelope passes workspaceRoot()
 *   env?,             // process environment; defaults to process.env
 * }): HarnessAdapter | Promise<HarnessAdapter>
 * ```
 *
 * A factory must be **side-effect free**: constructing it may not require credentials, network
 * access or a database connection. Anything that needs egress belongs in `ready()`/`open()`, so a
 * static `/capabilities` and a Substrate `golden` actor can be served without waking a runtime.
 */

import type { PoolConfig } from "pg";
import type { Readable } from "node:stream";
import type {
  CancelRequest,
  CancelState,
  ConfigRef,
  InputRequest,
  ProtocolCapabilities,
  SubmissionIdentityFields,
  SubmissionRunBudgetFields,
  SubmissionV2Fields,
  ToolCallPage,
} from "../protocol.js";
import { workspaceRoot } from "../config.js";

/** Neutral harness health; `epoch` is the storage fencing generation when the harness has one. */
export type AdapterHealth = { state: string; harnessId: string; epoch?: number };

export type AdapterSubmissionStatus = "queued" | "placed" | "done" | "unanswered";

/**
 * Neutral submission view. `answer` is opaque: the shape is adapter-defined and the envelope
 * only passes it through. Adapters may attach further harness-specific fields (for example a
 * pi-durable `answerEntry`); consumers ignore fields they do not know.
 */
export type AdapterSubmission = {
  submissionId: number;
  status: AdapterSubmissionStatus;
  answer?: unknown;
  reason?: string;
} & SubmissionV2Fields & { [key: string]: unknown };

/**
 * Streaming content of one published artifact (v2 §4.2 / `docs/agent-artifacts.md` §4.2). The
 * stream is consumed by the envelope and closed with the response.
 */
export type AdapterArtifactContent = {
  mediaType: string;
  size: number;
  /** `sha256:<64 lowercase hex>`, the same value carried on the §7.2 reference. */
  digest: string;
  stream: Readable;
};

/** Result of {@link HarnessAdapter.cancel}; `settled` means the submission was already terminal. */
export type AdapterCancelResult = { state: CancelState };

/** Result of {@link HarnessAdapter.input}; repeating an idempotency key returns the same result. */
export type AdapterInputResult = { inputId: string; createdSubmissionId?: number };

export type AdapterSubmitRequest = SubmissionIdentityFields & SubmissionRunBudgetFields & {
  requestId?: string;
  aggregateId: string;
  prompt: string;
  config?: ConfigRef;
  /** Raw wire value for adapters that validate after durable receipt lookup. */
  toolCallPolicy?: unknown;
  /**
   * Raw v2 §7.6 `model` wire value (`{provider,id}`). Passed through unvalidated so an adapter
   * that declares `features.modelSelection: true` can deduplicate by requestId first and then
   * validate shape/availability on new admission, persist it with the submission, and echo the
   * effective model in its status view. Adapters without the capability must not receive it
   * (the envelope rejects it) and must not declare it.
   */
  model?: unknown;
};

/** One harness implementation behind the HTTP envelope. */
export interface HarnessAdapter {
  /** Stable identity of this harness; never changes across a process restart. */
  readonly harnessId: string;
  /** Static, harness-level capabilities. Must not open the harness. */
  capabilities(): ProtocolCapabilities;
  /** Replay durable tool settlements before serving an audit page. */
  syncToolAudit?(submissionId: number): Promise<void>;
  /** Acquire the harness and return its initial health. */
  open(): Promise<AdapterHealth>;
  /** Release the harness. Never throws for already-closed state. */
  close(): Promise<void>;
  /** Current health (synchronous, side-effect free). */
  health(): AdapterHealth;
  /** `/readyz` semantics: validate env/model and make the harness ready. */
  ready(): Promise<void>;
  /**
   * Durable admission of one request; resolves without waiting for the model. `config` (v2 §7.3)
   * is optional; adapters that do not declare `features.configRevision` ignore it.
   * Adapters implementing §7.5 validate identity after their durable dedup lookup.
   */
  submit(input: AdapterSubmitRequest): Promise<AdapterSubmission>;
  /** The adapter checks toolCallPolicy during admission, after receipt lookup. */
  readonly deferToolCallPolicyValidation?: boolean;
  /** Opt into validating the wire config inside admission, after the durable dedup lookup. */
  submitWithRawConfig?(input: AdapterSubmitRequest, config: unknown): Promise<AdapterSubmission>;
  /** Durable status of a submission, or `undefined` when it is unknown. */
  status(submissionId: number): Promise<AdapterSubmission | undefined>;
  /**
   * Progress event stream for one submission (the envelope encodes SSE). The adapter resolves the
   * submission first and throws {@link AdapterNotFoundError} for an unknown id before emitting a
   * frame, so the envelope can still answer `404` as JSON. Resolves when the stream ends or
   * `signal` aborts.
   */
  progress(
    submissionId: number,
    signal: AbortSignal,
    emit: (snapshot: unknown) => void,
  ): Promise<void>;
  /** Retained tool history for one submission. Throws {@link AdapterNotFoundError} if unknown. */
  toolCalls(submissionId: number, options: { limit: number; cursor?: string }): Promise<ToolCallPage>;
  /** `POST /prepare-sleep`: throws {@link AdapterBusyError} (409) while work remains. */
  prepareSleep(): Promise<void>;
  /** `POST /wake`: wake/resume. Throws {@link AdapterUnsupportedError} when unsupported. */
  wake(): Promise<void>;

  // v2 RC optional methods (`docs/runtime-protocol-v2.md` §10.1). An adapter that omits one makes
  // the envelope answer `501`; it must also not declare the matching capability.

  /**
   * v2 §3 `POST /submissions/:id/cancel`: cooperative, idempotent cancel. Throws
   * {@link AdapterNotFoundError} for an unknown submission. Requires `features.cancel`.
   */
  cancel?(submissionId: number, options?: CancelRequest): Promise<AdapterCancelResult>;
  /**
   * v2 §4.2/§6 `POST /submissions/:id/input`: resolve a pending input or inject a message.
   * Throws {@link AdapterNotFoundError} for an unknown submission or target, and
   * {@link HttpError} `400`/`409` for kind mismatch / idempotency conflicts.
   */
  input?(submissionId: number, request: InputRequest): Promise<AdapterInputResult>;

  /**
   * v2 §4.2 `GET /submissions/:id/artifacts/:artifactId/content`: stream one artifact published
   * by this submission, or `undefined` when the submission or artifact id is unknown. Requires
   * `features.artifacts`.
   */
  artifactContent?(
    submissionId: number,
    artifactId: string,
  ): Promise<AdapterArtifactContent | undefined>;
  /**
   * Idempotently remove locally published artifact bytes while retaining metadata and history.
   * No HTTP deletion route is defined.
   */
  cleanupArtifacts?(submissionId: number): Promise<void>;
}

/** A neutral, status-carrying error the envelope renders as `{ error }` with `status`. */
export class HttpError extends Error {
  constructor(public status: number, message: string) {
    super(message);
    this.name = "HttpError";
  }
}

/** `prepare-sleep` refused because work remains; the envelope maps this to `409`. */
export class AdapterBusyError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AdapterBusyError";
  }
}

/** A submission the adapter does not know; the envelope maps this to `404`. */
export class AdapterNotFoundError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AdapterNotFoundError";
  }
}

/** An operation this adapter cannot serve; the envelope maps this to `501`. */
export class AdapterUnsupportedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AdapterUnsupportedError";
  }
}

/**
 * The envelope's verdict for one thrown value: the status/message to render plus whether the
 * error was recognised at all (unknown errors stay `503` and are logged).
 */
export type AdapterErrorResponse = { status: number; message: string; known: boolean };

const FALLBACK_ERROR_MESSAGE = "Runtime unavailable; retry safely with the same requestId";
/** Name-marked errors an adapter may throw instead of (or in addition to) a shared subclass. */
const COMPAT_STATUS_BY_NAME: Record<string, number> = {
  AdapterBusyError: 409,
  AdapterNotFoundError: 404,
  AdapterUnsupportedError: 501,
  HttpError: 400,
};
/** Numeric `status` values the envelope is willing to surface; anything else stays `503`. */
const COMPAT_ALLOWED_STATUSES = new Set([400, 401, 403, 404, 409, 501]);

/**
 * Map a thrown value to the envelope's JSON error response. Keeps the `instanceof` branches for
 * errors raised by this process, then falls back to a tolerant, name/`status`-based mapping for
 * errors crossing an adapter boundary (the `openai-agents` adapter may attach a compatibility shim
 * that rethrows name-marked errors such as `AdapterBusyError`/`status: 409`).
 *
 * A numeric `status` in {@link COMPAT_ALLOWED_STATUSES} wins; otherwise a recognised `name`
 * (`AdapterBusyError`/`AdapterNotFoundError`/`AdapterUnsupportedError`/`HttpError`) is used.
 * Anything else returns the `503` fallback with `known: false` so the caller can keep logging it.
 */
export function mapAdapterError(error: unknown): AdapterErrorResponse {
  if (error instanceof HttpError) return { status: error.status, message: error.message, known: true };
  if (error instanceof AdapterBusyError) return { status: 409, message: error.message, known: true };
  if (error instanceof AdapterNotFoundError) return { status: 404, message: error.message, known: true };
  if (error instanceof AdapterUnsupportedError) return { status: 501, message: error.message, known: true };

  const candidate = (typeof error === "object" && error !== null) || typeof error === "function"
    ? (error as { name?: unknown; status?: unknown; message?: unknown })
    : undefined;
  if (candidate) {
    const name = typeof candidate.name === "string" ? candidate.name : undefined;
    const status = typeof candidate.status === "number" && Number.isInteger(candidate.status)
      ? candidate.status
      : undefined;
    const message = typeof candidate.message === "string" && candidate.message
      ? candidate.message
      : FALLBACK_ERROR_MESSAGE;
    if (status !== undefined && COMPAT_ALLOWED_STATUSES.has(status)) {
      return { status, message, known: true };
    }
    if (name !== undefined && COMPAT_STATUS_BY_NAME[name] !== undefined) {
      return { status: COMPAT_STATUS_BY_NAME[name], message, known: true };
    }
  }
  return { status: 503, message: FALLBACK_ERROR_MESSAGE, known: false };
}

export type HarnessAdapterKind = "pi-durable" | "openai-agents";

export const DEFAULT_HARNESS_ADAPTER: HarnessAdapterKind = "pi-durable";
export const OPENAI_ADAPTER_MODULE_ENV = "VELA_OPENAI_ADAPTER_MODULE";
export const DEFAULT_OPENAI_ADAPTER_MODULE = "../adapters/openai-agents/index.js";

/** Options passed to every adapter factory. */
export interface AdapterFactoryOptions {
  /** Stable harness identity computed by the envelope. */
  harnessId: string;
  /** Process environment; defaults to `process.env`. */
  env?: NodeJS.ProcessEnv;
  /** Root for per-conversation workspaces; defaults to `workspaceRoot()`. */
  workspaceRoot?: string;
  /** Optional database connection the envelope owns; `undefined` means derive from env. */
  connection?: PoolConfig;
  toolAudit?: import("../tool-audit-journal.js").ToolAuditJournal;
}

/** Test/injection seam for the dynamic import used by the `openai-agents` adapter. */
export type ImportModule = (specifier: string) => Promise<Record<string, unknown>>;

/** The `createOpenAIHarnessAdapter` factory shape this module calls. */
export type OpenAIAdapterFactory = (
  options: AdapterFactoryOptions,
) => HarnessAdapter | Promise<HarnessAdapter>;

/** Methods every structurally-compatible adapter must expose as functions. */
const REQUIRED_ADAPTER_METHODS = [
  "capabilities", "open", "close", "health", "ready",
  "submit", "status", "progress", "toolCalls", "prepareSleep", "wake",
] as const;

/** v2 optional methods: may be absent, but when present must be functions. */
const OPTIONAL_ADAPTER_METHODS = ["cancel", "input", "artifactContent"] as const;

/**
 * Runtime (not compile-time) validation of an adapter returned by a dynamically imported factory.
 * The `openai-agents` module is not a build dependency, so its return value must be checked
 * structurally: a non-empty `harnessId` string plus every required method as a function. Missing
 * pieces fail startup with a clear error instead of a later `TypeError` on first request.
 */
export function assertHarnessAdapter(
  candidate: unknown,
  specifier: string,
): asserts candidate is HarnessAdapter {
  const context = `VELA_HARNESS_ADAPTER=openai-agents: factory from ${JSON.stringify(specifier)}`;
  if (candidate === null || typeof candidate !== "object") {
    throw new Error(`${context} returned ${typeof candidate}, expected a HarnessAdapter object`);
  }
  const adapter = candidate as Record<string, unknown>;
  if (typeof adapter.harnessId !== "string" || adapter.harnessId.trim() === "") {
    throw new Error(`${context} does not expose a non-empty string harnessId`);
  }
  const missing = REQUIRED_ADAPTER_METHODS.filter((name) => typeof adapter[name] !== "function");
  if (missing.length > 0) {
    throw new Error(`${context} is missing required method(s): ${missing.join(", ")}`);
  }
  const invalid = OPTIONAL_ADAPTER_METHODS.filter(
    (name) => adapter[name] !== undefined && typeof adapter[name] !== "function",
  );
  if (invalid.length > 0) {
    throw new Error(`${context} exposes non-function optional method(s): ${invalid.join(", ")}`);
  }
}

export interface CreateAdapterOptions extends Partial<AdapterFactoryOptions> {
  /** Override the dynamic importer; used by tests to simulate missing modules/factories. */
  importModule?: ImportModule;
}

/** Read and validate `VELA_HARNESS_ADAPTER`; unknown values fail at startup. */
export function resolveHarnessAdapterKind(env: NodeJS.ProcessEnv = process.env): HarnessAdapterKind {
  const raw = env.VELA_HARNESS_ADAPTER?.trim();
  if (raw === undefined || raw === "") return DEFAULT_HARNESS_ADAPTER;
  if (raw === "pi-durable" || raw === "openai-agents") return raw;
  throw new Error(
    `VELA_HARNESS_ADAPTER must be "pi-durable" or "openai-agents", got ${JSON.stringify(raw)}`,
  );
}

/**
 * Build the adapter selected by `VELA_HARNESS_ADAPTER`. `harnessId` comes from the caller
 * (Substrate actor mode derives it from Actor metadata; static mode uses `VELA_HARNESS_ID`) and
 * falls back to `VELA_HARNESS_ID` in the environment.
 */
export async function createAdapterFromEnv(
  options: CreateAdapterOptions = {},
): Promise<HarnessAdapter> {
  const env = options.env ?? process.env;
  const kind = resolveHarnessAdapterKind(env);
  const harnessId = options.harnessId?.trim() || env.VELA_HARNESS_ID?.trim() || "";
  if (!harnessId) {
    throw new Error(
      "A non-empty harness id is required: pass { harnessId } or set VELA_HARNESS_ID",
    );
  }
  const factoryOptions: AdapterFactoryOptions = {
    harnessId,
    env,
    workspaceRoot: options.workspaceRoot ?? workspaceRoot(),
    ...(options.connection === undefined ? {} : { connection: options.connection }),
    ...(options.toolAudit === undefined ? {} : { toolAudit: options.toolAudit }),
  };

  if (kind === "pi-durable") {
    const { createPiDurableHarnessAdapter } = await import("../adapters/pi-durable/adapter.js");
    return createPiDurableHarnessAdapter(factoryOptions);
  }

  const specifier = env[OPENAI_ADAPTER_MODULE_ENV]?.trim() || DEFAULT_OPENAI_ADAPTER_MODULE;
  const importer: ImportModule = options.importModule
    ?? ((target) => import(target) as Promise<Record<string, unknown>>);
  let loaded: Record<string, unknown>;
  try {
    loaded = await importer(specifier);
  } catch (error) {
    throw new Error(
      `VELA_HARNESS_ADAPTER=openai-agents: cannot load adapter module ${JSON.stringify(specifier)}; `
      + `ensure the OpenAI Agents adapter is built and present, or set ${OPENAI_ADAPTER_MODULE_ENV}. `
      + `Cause: ${(error as Error).message}`,
    );
  }
  const factory = loaded.createOpenAIHarnessAdapter;
  if (typeof factory !== "function") {
    throw new Error(
      `VELA_HARNESS_ADAPTER=openai-agents: module ${JSON.stringify(specifier)} does not export `
      + `createOpenAIHarnessAdapter(options)`,
    );
  }
  const created: unknown = await (factory as (options: AdapterFactoryOptions) => unknown)(factoryOptions);
  assertHarnessAdapter(created, specifier);
  return created;
}
