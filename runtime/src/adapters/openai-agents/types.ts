/**
 * Public types for the OpenAI Agents SDK harness adapter (spike).
 *
 * The shapes here are deliberately a *local* declaration of the framework agent's future
 * `HarnessAdapter`: the method names (`capabilities/open/close/health/ready/submit/status/
 * progress/toolCalls/prepareSleep/wake`) are chosen to line up with it, but this spike does not
 * import the shared harness types so it stays decoupled while the adapter framework is built in
 * parallel. When the framework lands, `OpenAIHarnessAdapter` should `implements HarnessAdapter`
 * (only the `capabilities()` contract is frozen).
 *
 * Everything that crosses the wire is described by `runtime/src/protocol.ts` (Runtime Protocol
 * v1) and must not be redefined here.
 */

import type { Readable } from "node:stream";
import type { FunctionTool } from "@openai/agents";
import type {
  AgentIdentity,
  CancelRequest,
  CancelState,
  Capabilities,
  ConfigRef,
  InputRequest,
  ModelRef,
  PendingInput,
  ProtocolObject,
  RunUsage,
  ToolCallDiagnostic,
  SubmissionIdentity,
  SubmissionIdentityFields,
  SubmissionRunState,
  ToolCallKind,
  ToolCallRecord,
  ToolCallContent,
  ToolCallPage,
  ToolCallStatus,
} from "../../protocol.js";
import type { PricingRef, PricingTable } from "../../run-budget-pricing.js";
import type { ToolCallPolicy } from "../../tool-call-policy.js";
import type { PersistenceError, StorageBackend } from "./storage.js";
import type { ToolIdentity, ToolPolicySnapshot } from "./tool-policy.js";

/** The harness label this adapter reports on `/capabilities`. */
export const OPENAI_HARNESS = "openai-agents";

export type OpenAIAdapterApi = "responses" | "chat_completions";

/** A client-side function registered by the adapter host for a specific Agent. */
export interface OpenAILocalToolRegistration extends ToolIdentity {
  description: string;
  parameters: FunctionTool["parameters"];
  execute(args: ProtocolObject, signal?: AbortSignal): Promise<string>;
}

/** Options accepted by {@link createOpenAISpikeHarnessAdapter}. Every field falls back to a Vela env var. */
export interface OpenAIAdapterOptions {
  toolAudit?: import("../../tool-audit-journal.js").ToolAuditJournal;
  /** `VELA_LLM_BASE_URL`: an OpenAI-compatible base URL (AgentGateway or a local lab endpoint). */
  baseURL?: string;
  /** `VELA_LLM_API_KEY`: the API key sent to the base URL. Required. */
  apiKey?: string;
  /** `VELA_LLM_MODEL`: the default model id passed to the provider. Required. */
  model?: string;
  /** `VELA_LLM_PROVIDER`: provider label used in wire `ModelRef`s (default `openai-compatible`). */
  provider?: string;
  /** `VELA_LLM_AVAILABLE_MODELS`: extra selectable model ids on the configured provider. */
  availableModels?: readonly string[];
  /**
   * `VELA_LLM_API`: which OpenAI capability surface to use. Defaults to `responses` (the full
   * surface); `chat_completions` is an explicit, documented downgrade for endpoints that only
   * speak Chat Completions.
   */
  api?: OpenAIAdapterApi;
  /** `VELA_WORKSPACE_ROOT`: root that holds one working directory per conversation. */
  workspaceRoot?: string;
  /**
   * `VELA_STATE_DIR`: root that holds durable adapter metadata (session/submissions/tools/RunState),
   * separate from the agent workspace. Defaults to `$HOME/.vela-state`. Point it at a durable
   * volume; the agent's file tools are confined to its workspace and cannot read this directory.
   */
  stateRoot?: string;
  /** `VELA_HARNESS_ID`: the harness id reported in `health()`. Defaults to `openai-agents`. */
  harnessId?: string;
  /** System instructions for the single spike agent. */
  instructions?: string;
  /**
   * Environment to resolve `VELA_*` values from. Defaults to `process.env`; the framework shim
   * passes its `env` here so a process can inject configuration without mutating global state.
   */
  env?: NodeJS.ProcessEnv;
  /** `VELA_APPROVAL_TOOLS`: local tools that require approval (defaults to env). */
  approvalTools?: readonly string[];
  localTools?: Readonly<Record<string, readonly OpenAILocalToolRegistration[]>>;
  /** Durable pending switch (env `VELA_DURABLE_PENDING`; defaults to off, explicit enable supported). */
  durablePending?: boolean;
  /**
   * Explicit opt-in for the built-in multi-agent handoff demo topology (env `VELA_HANDOFF_DEMO`).
   * Default off: single agent using configured instructions, no injected agents, and
   * `handoff`/`agentIdentity` are not declared.
   */
  handoffDemo?: boolean;
  /**
   * Test/fault-injection seam awaited before an `/input`-scheduled resume claims the checkpoint.
   * @internal
   */
  beforeResume?: (submissionId: number) => Promise<void> | void;
  /**
   * Test/fault-injection seam awaited after resume restore/decision apply and before Runner.run.
   * @internal
   */
  beforeResumeRun?: (submissionId: number) => Promise<void> | void;
  /**
   * Test/fault-injection seam awaited while `/input` holds the submission lock before committing.
   * @internal
   */
  beforeInputCommit?: (submissionId: number) => Promise<void> | void;
  /**
   * Test/fault-injection seam awaited right before a waiting checkpoint is written.
   * @internal
   */
  beforeWaitingWrite?: (submissionId: number) => Promise<void> | void;
  /**
   * Clock injection for deterministic tests.
   * @internal
   */
  now?: () => number;
  /**
   * Called whenever a durable write fails. Defaults to logging on stderr; a failed history/checkpoint
   * write is never silent. Injected by tests and by a deployment that wants to alert on it.
   */
  onPersistenceError?: (failure: PersistenceError) => void;
  /**
   * Storage backend override (Phase 2 seam). Defaults to the local file backend rooted at
   * `VELA_STATE_DIR` and `VELA_WORKSPACE_ROOT`; a future PG backend implements the same
   * `WorkspaceStore`/`SessionStore` interfaces without changing the adapter.
   */
  storage?: StorageBackend;
}

/** Health snapshot. `state` mirrors the pi adapter lifecycle states. */
export interface AdapterHealth {
  state: "closed" | "opening" | "ready" | "quiescing" | "sleeping" | "failed";
  harness: string;
  harnessId: string;
  model?: string;
  api?: OpenAIAdapterApi;
  baseURL?: string;
  /** Last persistence failure, if any; present so a failed durable write is observable, not silent. */
  lastPersistenceError?: { operation: string; message: string };
}

export interface SubmitResult {
  submissionId: number;
  requestId: string;
}

/** Streamed content of one artifact published by this submission (v2 §7.2.3). */
export interface OpenAIArtifactContent {
  mediaType: string;
  size: number;
  digest: string;
  stream: Readable;
}

export type SubmissionState = "running" | "done" | "error" | "interrupted" | "unanswered";

/** One admitted submission. Persisted in `submissions.json`. */
export interface SubmissionRecord extends Partial<SubmissionIdentity> {
  submissionId: number;
  requestId: string;
  conversationId: string;
  aggregateId: string;
  prompt: string;
  type: "input";
  status: SubmissionState;
  answer: string | null;
  error: string | null;
  usage?: RunUsage[];
  config?: ConfigRef;
  /** Exact verified config.json bytes, private to the adapter. Echo records omit this. */
  configBytesBase64?: string;
  configApplicationVersion?: number;
  toolPolicy?: ToolPolicySnapshot;
  toolCallPolicy?: ToolCallPolicy;
  pricingSnapshot?: PricingRef & { bytesBase64: string };
  runBudget?: import("../../run-budget.js").RunBudgetConfig & PricingRef;
  budgetSnapshot?: string;
  /** Effective model id (also the deployment default for legacy records). */
  model: string;
  /** §7.6 effective model reference persisted at admission; absent on legacy records. */
  modelRef?: ModelRef;
  api: OpenAIAdapterApi;
  createdAt: number;
  updatedAt: number;
}

/** What `GET /submissions/:id` returns. `answer` is text (the spike does not emit entry ids). */
export type SubmissionStatus = Omit<
  SubmissionRecord,
  keyof SubmissionIdentity | "configBytesBase64" | "configApplicationVersion" | "pricingSnapshot" | "toolPolicy" | "toolCallPolicy" | "runBudget" | "budgetSnapshot"
> & {
  pendingInputs?: PendingInput[];
  artifacts?: import("../../protocol.js").ArtifactRef[];
  /** v2 §4.1 state for non-terminal submissions; omitted once terminal. */
  state?: SubmissionRunState;
  budgetCharge?: Record<string, number | boolean>;
};

/** One live tool slot in a progress snapshot. Mirrors the pi adapter's `ProgressTool`. */
export interface ProgressTool {
  callId: string;
  name: string;
  kind?: ToolCallKind;
  parentCallId?: string | null;
  agent?: AgentIdentity;
  status: ToolCallStatus;
  isError?: true;
  output?: string;
  elapsedMs?: number;
  arguments?: ProtocolObject;
  details?: import("../../protocol.js").ProtocolJson;
  diagnostics?: import("../../protocol.js").ToolCallDiagnostic[];
}

/** One complete progress snapshot (full replacement, not a delta). Mirrors `ProgressSnapshot`. */
export interface ProgressSnapshot {
  seq: number;
  submissionId: number;
  state: "running" | "waiting" | "interrupted";
  thinking: string;
  text: string;
  tools: ProgressTool[];
  pendingInputs?: PendingInput[];
  reason?: string;
  updatedAt: string;
}

export interface ProgressListeners {
  onSnapshot(snapshot: ProgressSnapshot): void;
  onEnd(): void;
}

/** A progress subscription for one submission. `start` is idempotent; `stop` detaches. */
export interface ProgressFeed {
  start(listeners: ProgressListeners): void;
  stop(): Promise<void>;
}

/**
 * The adapter surface. `capabilities` is the frozen v1 contract; the rest is the lifecycle,
 * admission, progress and history surface the future framework wires HTTP to.
 */
export interface OpenAIHarnessAdapter {
  syncToolAudit(submissionId: number): Promise<void>;
  capabilities(): Capabilities;
  open(): Promise<AdapterHealth>;
  close(): Promise<void>;
  health(): AdapterHealth;
  ready(): boolean;
  submit(
    requestId: string,
    prompt: string,
    aggregateId?: string,
    config?: unknown,
    identity?: SubmissionIdentityFields,
    runBudget?: unknown,
    toolCallPolicy?: unknown,
    model?: unknown,
  ): Promise<SubmitResult>;
  /** Pricing persisted at admission. Older and unbudgeted submissions have no snapshot. */
  pricingTable(submissionId: number): Promise<PricingTable | undefined>;
  cancel(submissionId: number, options?: CancelRequest): Promise<{ state: CancelState }>;
  input(submissionId: number, request: InputRequest): Promise<{ inputId: string }>;
  status(submissionId: number): Promise<SubmissionStatus>;
  progress(submissionId: number): Promise<ProgressFeed>;
  toolCalls(submissionId: number, limit: number, cursor?: string): Promise<ToolCallPage>;
  artifactContent(submissionId: number, artifactId: string): Promise<OpenAIArtifactContent | undefined>;
  /** Idempotent local-file cleanup; published metadata and submission history remain. */
  cleanupArtifacts(submissionId: number): Promise<void>;
  prepareSleep(): Promise<AdapterHealth>;
  wake(): Promise<AdapterHealth>;
}

/** A tool result captured by {@link ToolCallSink} before it is bounded and persisted. */
export interface CapturedToolCall {
  auditStatus?: import("../../protocol.js").ToolCallStatus;
  callId: string;
  name: string;
  /** Optional producing agent override; normally supplied by the per-agent tool sink. */
  agent?: AgentIdentity;
  arguments: ProtocolObject;
  status: ToolCallStatus;
  isError: boolean;
  error: string | null;
  output: ToolCallContent[];
  details?: import("../../protocol.js").ProtocolJson;
  structuredOutput?: import("../../protocol.js").ProtocolJson;
  diagnostics?: ToolCallDiagnostic[];
  startedAt: number;
  endedAt: number;
  durationMs: number;
  /** Set when the adapter wrote the tool call to its retained history. */
  record?: ToolCallRecord;
}

export interface ToolCallSink {
  start?(
    call: import("@openai/agents").FunctionCallItem,
    args: ProtocolObject,
  ): Promise<{
    callIdentity: string;
    startedAt?: number;
    result?: Pick<CapturedToolCall, "output">;
    run<T>(body: () => T): T;
  }>;
  settle(captured: CapturedToolCall, callIdentity?: string): void | Promise<void>;
}
