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

import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import {
  Agent,
  OpenAIProvider,
  RunState,
  Runner,
  extractAllTextOutput,
  handoff,
  type AgentInputItem,
  type FunctionCallItem,
  type FunctionCallResultItem,
  type FunctionTool,
  type Model,
  type ModelRequest,
  type ModelResponse,
  type RunItem,
  type RunItemStreamEvent,
  type RunRawModelStreamEvent,
  type RunStreamEvent,
  type Usage,
} from "@openai/agents";
import {
  CALL_AGENT_TOOL_NAME,
  MODEL_SELECTION_ERROR_INVALID,
  MODEL_SELECTION_ERROR_UNAVAILABLE,
  PROTOCOL_VERSION,
  WAIT_FOR_EVENT_TOOL_NAME,
  validateConfigRef,
  validateModelRef,
  validateRunBudgetPricing,
  validateSubmissionIdentity,
  type CancelRequest,
  type CancelState,
  type AgentIdentity,
  type Capabilities,
  type InputKind,
  type InputRequest,
  type ModelRef,
  type PendingInput,
  type ProtocolJson,
  type ProtocolObject,
  type SubmissionIdentityFields,
  type ToolCallContent,
  type RunUsage,
  type ToolCallDiagnostic,
  type ToolCallPage,
  type ToolCallRecord,
} from "../../protocol.js";
import { ArtifactStore, artifactLimits, artifactRoot } from "../../artifact-store.js";
import { artifactExpired, artifactRetentionDays, scheduleArtifactRetention } from "../../artifact-retention.js";
import {
  normalizeCallAgentArguments,
  validateResultInputArtifacts,
} from "../../artifacts.js";
import { loadPricingSnapshot, type PricingRef, type PricingTable } from "../../run-budget-pricing.js";
import { OpenAIAgentsRunBudget } from "../../openai-agents-run-budget.js";
import { parseRunBudgetConfig, type RunBudgetConfig, type RunBudgetLimits } from "../../run-budget.js";
import {
  DEFAULT_TOOL_PAGE_LIMIT,
  MAX_TOOL_PAGE_LIMIT,
  MIN_TOOL_PAGE_LIMIT,
  boundToolCallRecord,
  decodeToolCursor,
  paginateByStartedAt,
} from "../../tool-audit.js";
import { deriveToolContext, hasToolRuntimeIdentity, withStoredToolContext, withToolContext, type ToolRuntimeIdentity } from "../../tool-context.js";
import { CONFIG_APPLICATION_VERSION, CONFIG_DIGEST, configSystemText, loadConfigBytes } from "../../submission-config.js";
import { matchesToolCallPolicy, parseToolCallPolicy, TOOL_CALL_POLICY_UNSUPPORTED } from "../../tool-call-policy.js";
import {
  applyTracingPolicy,
  ConfigError,
  resolveConfig,
  resolveDurablePending,
  resolveHandoffDemo,
  type ResolvedConfig,
} from "./config.js";
import { canonicalName, pinToolPolicy, toolDecision, validToolIdentity, type ToolIdentity } from "./tool-policy.js";
import { agentIdentitiesFor, agentTopologyFor } from "./handoff.js";
import { createFileSession, FileSession } from "./session.js";
import { FileSessionStore, FileWorkspaceStore, KeyedLock, isValidAggregateId } from "./store.js";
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
  nextApprovalStage,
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
import {
  digestOriginalArguments, executionFingerprint, interrupted, invocationFingerprint, recoveryErrorResult, recoveryOutput,
  retainedResult, scanRecovery, sdkResult, toolPolicy, type RecoveryAction,
} from "./recovery.js";
import { createLocalTools, LOCAL_TOOL_NAMES } from "./tools.js";
import type { ToolAuditSettlement } from "../../tool-audit-journal.js";
import {
  createArtifactPublishTool,
  PUBLISH_ARTIFACT_TOOL_NAME,
  publishedArtifactContent,
  publishedArtifactRefs,
} from "./artifacts.js";
import {
  OPENAI_HARNESS,
  type AdapterHealth,
  type CapturedToolCall,
  type ToolCallSink,
  type OpenAIAdapterOptions,
  type OpenAIArtifactContent,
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

class BudgetPendingSignal extends Error {
  constructor(public readonly pending: {
    id: string; current: RunBudgetLimits; ceiling: RunBudgetLimits; minimum: RunBudgetLimits;
  }) {
    super("budget_pending");
    this.name = "BudgetPendingSignal";
  }
}

class BudgetExhaustedSignal extends Error {
  constructor(public readonly reason: string) {
    super(reason);
    this.name = "BudgetExhaustedSignal";
  }
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).filter((key) => record[key] !== undefined).sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

const MAX_BUDGET_RETRY_ATTEMPTS = 2;

function isConnectionLoss(error: unknown): boolean {
  const seen = new Set<unknown>();
  let current: unknown = error;
  while (current !== undefined && current !== null && !seen.has(current)) {
    seen.add(current);
    const name = current instanceof Error ? current.name : "";
    const message = current instanceof Error ? current.message : String(current);
    if (["APIConnectionError", "APIConnectionTimeoutError", "APITimeoutError",
      "ConnectionError", "TimeoutError", "FetchError", "TypeError"].includes(name)
      && /fetch failed|connection|socket|terminated|timeout|ECONN|ETIMEDOUT|ENOTFOUND/i.test(message)) {
      return true;
    }
    if (/fetch failed|connection (?:error|refused|reset|closed)|socket|ECONNREFUSED|ECONNRESET|ETIMEDOUT|ENOTFOUND|UND_ERR_|terminated|socket hang up|server disconnected|disconnected without sending/i
      .test(message)) {
      return true;
    }
    current = (current as { cause?: unknown }).cause;
  }
  return false;
}

type ChatConverter = {
  itemsToMessages(input: unknown, options?: unknown): Array<Record<string, unknown>>;
  toolToOpenAI(tool: unknown): Record<string, unknown>;
  convertHandoffTool(handoff: unknown): Record<string, unknown>;
};
let chatConverterPromise: Promise<ChatConverter> | undefined;
function chatConverter(): Promise<ChatConverter> {
  if (!chatConverterPromise) {
    const require = createRequire(import.meta.url);
    const entry = require.resolve("@openai/agents-openai");
    const file = join(dirname(entry), "openaiChatCompletionsConverter.js");
    chatConverterPromise = import(pathToFileURL(file).href) as Promise<ChatConverter>;
  }
  return chatConverterPromise;
}
/** One in-flight (or just-finished) run, the source of live progress snapshots. */
interface LiveRun {
  submission: SubmissionRecord;
  toolIdentity: ToolRuntimeIdentity;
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
  /** Current framework agent name (root initially; updated from handoff/agent-updated events). */
  currentAgent: string;
  /** Neutral agent identities for this run's topology, keyed by framework agent name. */
  agentIdentities: Map<string, AgentIdentity>;
  /** Latest handoff callId in this submission (handoff records chain to it). */
  lastHandoffCallId: string | null;
  /** Handoff callId that brought control to each agent (tools use it as `parentCallId`). */
  agentParentCallId: Map<string, string | null>;
  /** In-flight handoff call metadata by callId until the output item settles it. */
  handoffCalls: Map<string, { startedAt: number; name: string; arguments: ProtocolObject; source: string; target: string }>;
  /** SDK handoff tool name -> target agent name. */
  handoffToolTargets: Map<string, string>;
  /** Agent name per tool callId observed from stream items (sink fallback). */
  toolAgents: Map<string, string>;
  toolRestrictions: Map<string, Map<string, ToolRestriction>>;
  restrictedCalls: Map<string, ToolRestriction>;
  hookRejections: Map<string, ToolRestriction>;
  budgetGate?: OpenAIAgentsRunBudget;
}

type ToolRestriction = { name: string; code: "tool_denied" | "approval_required"; message: string };
const TOOL_DENIED_MESSAGE = "Tool call denied by policy.";
const restrictionOutput = ({ code, message }: ToolRestriction) => recoveryOutput({ code, message });

function hookRejection(pending: PendingEntry): ToolRestriction | undefined {
  if (pending.kind !== "approval" || !pending.decision || pending.decision.kind === "approve") return;
  return { name: pending.name, code: "tool_denied", message: TOOL_DENIED_MESSAGE };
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
    readonly _currentTurn: number;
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
// Root agent name of the fixed in-submission handoff topology (`handoff.ts`).
const AGENT_NAME = "vela";

interface ToolRuntime {
  replay?: ReadonlyMap<string, ToolCallRecord>;
  history?: readonly ToolCallRecord[];
  recovery?: Map<string, RecoveryAction>;
  blocked?: Set<string>;
  overrides?: ReadonlyMap<string, ProtocolObject>;
  injections?: ReadonlyMap<string, PendingDecision>;
}

function toolNamesForConfig(config: ResolvedConfig): string[] {
  const topology = agentTopologyFor(config.instructions, config.handoffDemo);
  return [
    ...LOCAL_TOOL_NAMES,
    PUBLISH_ARTIFACT_TOOL_NAME,
    ...topology.agents.flatMap((spec) => spec.handoffs.map((target) => `transfer_to_${target}`)),
    ...(config.durablePending ? [CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME] : []),
  ];
}

/** Stable digest of the adapter's run configuration (used unless a §7.3 config digest is echoed). */
export function computeConfigDigest(config: ResolvedConfig): string {
  const topology = agentTopologyFor(config.instructions, config.handoffDemo);
  const payload = {
    agentName: config.handoffDemo ? topology.rootName : AGENT_NAME,
    // Keep the default single-agent digest byte-for-byte compatible with pre-handoff
    // checkpoints so enabling durable pending does not turn existing saved runs into
    // config_drift after upgrade; the topology field is only part of the demo switch.
    ...(config.handoffDemo
      ? {
          agents: topology.agents.map((spec) => ({
            name: spec.name,
            instructions: spec.instructions,
            handoffs: spec.handoffs,
          })),
        }
      : {}),
    // Keep the default digest compatible with pre-D3b checkpoints. Resume still compares the
    // complete tool list explicitly, so a checkpoint missing publish_artifact ends config_drift.
    toolNames: toolNamesForConfig(config).filter((name) => name !== PUBLISH_ARTIFACT_TOOL_NAME),
    model: config.model,
    api: config.api,
    baseURL: config.baseURL,
    instructions: config.instructions,
    approvalTools: [...config.approvalTools].sort(),
  };
  return `sha256:${createHash("sha256").update(stableStringify(payload)).digest("hex")}`;
}

function checkpointDigestFor(record: SubmissionRecord, config: ResolvedConfig): string {
  const pin = record.toolPolicy;
  if (pin === undefined) return computeConfigDigest(config);
  return computeConfigDigest({ ...config, approvalTools: "invalid" in pin ? [] : pin.environmentApproval });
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

function progressToolFromRecord(record: ToolCallRecord): ProgressTool {
  return {
    callId: record.callId,
    name: record.name,
    kind: record.kind,
    parentCallId: record.parentCallId,
    ...(record.agent === undefined ? {} : { agent: record.agent }),
    status: record.status,
    ...(record.isError ? { isError: true as const } : {}),
    ...(record.output.length === 0 ? {} : { output: outputTextOf(record.output) }),
    ...(record.durationMs === null ? {} : { elapsedMs: record.durationMs }),
    arguments: record.arguments,
    ...(record.details === undefined ? {} : { details: record.details }),
    ...(record.diagnostics.length === 0 ? {} : { diagnostics: record.diagnostics }),
  };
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
    arguments: normalizeCallAgentToolArguments(name, parseArguments(rawArgs)),
  };
}

function normalizeCallAgentToolArguments(name: string, args: ProtocolObject): ProtocolObject {
  if (name !== CALL_AGENT_TOOL_NAME) return args;
  return normalizeCallAgentArguments(args).normalizedArguments ?? args;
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
  if (pending.kind === "approval") {
    const rejection = hookRejection(pending);
    if (rejection) state.reject(item, { message: restrictionOutput(rejection) });
    else state.approve(item);
    return;
  }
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
    if (!pending.decision || pending.kind === "tool_recovery") continue;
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

/** §7.6: effective wire model for a submission; legacy records predate `modelRef`. */
function submissionModelRef(record: Pick<SubmissionRecord, "model" | "modelRef">, fallbackProvider: string): ModelRef {
  return record.modelRef ?? { provider: fallbackProvider, id: record.model };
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
  return item.type === "tool_call_output_item" || item.type === "message_output_item" || item.type === "handoff_output_item";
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
  const { VELA_TENANT_ID: envTenantId, VELA_AGENT_ID: envAgentId } = env;
  const envIdentity = envTenantId !== undefined && envAgentId !== undefined &&
    /\P{White_Space}/u.test(envTenantId) && /\P{White_Space}/u.test(envAgentId)
    ? { tenantId: envTenantId, agentId: envAgentId }
    : undefined;
  let warnedIdentityMismatch = false;
  const now = options.now ?? (() => Date.now());
  const harnessId = options.harnessId ?? env.VELA_HARNESS_ID ?? OPENAI_HARNESS;
  const pendingEnabled = resolveDurablePending(options.durablePending, env);
  const handoffDemo = resolveHandoffDemo(options.handoffDemo, env);
  const configMode = env.VELA_OPENAI_CONFIG_REVISION ?? "echo";
  if (configMode !== "echo" && configMode !== "verify") {
    throw new ConfigError('VELA_OPENAI_CONFIG_REVISION must be "echo" or "verify"');
  }
  const testHookAdmission = env.VELA_TEST_TOOL_CALL_POLICY === "1" && pendingEnabled && configMode === "verify";
  const testRunBudget = env.VELA_TEST_RUN_BUDGET === "1" && env.VELA_RUN_BUDGET_PRICING === "1" && pendingEnabled;
  const runBudgetUnenforceable = env.VELA_TEST_RUN_BUDGET_UNENFORCEABLE === "1";
  const runBudgetMaxOutputTokens = Number(env.VELA_TEST_RUN_BUDGET_MAX_OUTPUT_TOKENS ?? 4096);
  if (!Number.isSafeInteger(runBudgetMaxOutputTokens) || runBudgetMaxOutputTokens <= 0) {
    throw new ConfigError("VELA_TEST_RUN_BUDGET_MAX_OUTPUT_TOKENS must be a positive integer");
  }
  const configDir = env.VELA_CONFIG_DIR || "/run/vela/config";
  const registered = new Map(Object.entries(options.localTools ?? {}).map(([agent, tools]) =>
    [agent, tools.map((tool) => ({ ...tool, mcp: tool.mcp && { ...tool.mcp } }))] as const));
  const registrations = [...registered].flatMap(([agent, tools]) => tools.map((identity) =>
    JSON.stringify([agent, identity.name, canonicalName(identity)]))).sort();
  const checkpointToolNames = (cfg: ResolvedConfig) => [...toolNamesForConfig(cfg), ...registrations];
  const persistenceReporter: PersistenceErrorReporter | undefined = options.onPersistenceError;
  let state: AdapterHealth["state"] = "closed";
  let config: ResolvedConfig | undefined;
  let storage: StorageBackend | undefined;
  let workspace: WorkspaceStore | undefined;
  let provider: OpenAIProvider | undefined;
  let model: Awaited<ReturnType<OpenAIProvider["getModel"]>> | undefined;
  /** §7.6: one SDK model wrapper per available model id (populated at open). */
  let models = new Map<string, Model>();
  let runner: Runner | undefined;
  let artifactStore: ArtifactStore | undefined;
  let artifactLimitsConfig: ReturnType<typeof artifactLimits> | undefined;
  const retentionDays = artifactRetentionDays(env);
  let stopArtifactRetention: (() => void) | undefined;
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
  const toolExecutionLocks = new KeyedLock();
  const auditReplays = new KeyedLock();
  const toolAudit = options.toolAudit;
  const auditNames = new Set<string>(LOCAL_TOOL_NAMES);

  function auditSettlement(captured: CapturedToolCall): ToolAuditSettlement {
    return {
      name: captured.name, status: captured.auditStatus ?? captured.status,
      isError: captured.isError, endedAt: captured.endedAt,
    };
  }

  async function syncToolAudit(submissionId: number): Promise<void> {
    if (!toolAudit) return;
    await auditReplays.run(String(submissionId), async () => {
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) return;
      const store = conversationStore(conversationId);
      const record = await store.findBySubmissionId(submissionId);
      if (!record) return;
      const terminal = isTerminalStatus(record.status) || (record.status === "interrupted" && !durablePendingActive());
      const settlements = new Map((await store.readToolAuditSettlements(submissionId)).map((item) => [item.identity, item]));
      let history: ToolCallRecord[] | undefined;
      for (const execution of await store.readToolExecutions(submissionId)) {
        if (!auditNames.has(execution.name) || settlements.has(execution.callIdentity)) continue;
        if (execution.status === "done" || execution.status === "error") {
          settlements.set(execution.callIdentity, { ...auditSettlement(execution.result), identity: execution.callIdentity });
          continue;
        }
        if (terminal) {
          history ??= await store.readToolRecords(submissionId);
          const prior = retainedResult(history, execution.agentName, execution.callId, execution.name,
            execution.arguments, execution.startedAt);
          settlements.set(execution.callIdentity, {
            identity: execution.callIdentity, name: execution.name,
            status: prior?.status ?? "interrupted", isError: prior?.isError ?? true, endedAt: prior?.endedAt ?? null,
          });
        }
      }
      for (const item of [...settlements.values()].sort((a, b) => (a.endedAt ?? Infinity) - (b.endedAt ?? Infinity))) {
        await toolAudit.replay(submissionId, item.identity, item, true);
      }
      if (terminal) await toolAudit.finalize(submissionId);
    });
  }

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

  async function prepareBudgetGate(run: LiveRun): Promise<OpenAIAgentsRunBudget | undefined> {
    if (!testRunBudget || run.submission.budgetSnapshot === undefined) return undefined;
    if (run.budgetGate) return run.budgetGate;
    const store = conversationStore(run.submission.conversationId);
    const save = async (snapshot: string): Promise<void> => {
      run.submission.budgetSnapshot = snapshot;
      const latest = (await store.findBySubmissionId(run.submission.submissionId)) ?? run.submission;
      const updated: SubmissionRecord = { ...latest, budgetSnapshot: snapshot, updatedAt: now() };
      await store.updateSubmission(updated);
    };
    run.budgetGate = await OpenAIAgentsRunBudget.restore(run.submission.budgetSnapshot, save);
    return run.budgetGate;
  }

  async function gateForRecord(record: SubmissionRecord): Promise<OpenAIAgentsRunBudget | undefined> {
    if (!testRunBudget || record.budgetSnapshot === undefined) return undefined;
    const store = conversationStore(record.conversationId);
    const save = async (snapshot: string): Promise<void> => {
      const latest = (await store.findBySubmissionId(record.submissionId)) ?? record;
      const updated: SubmissionRecord = { ...latest, budgetSnapshot: snapshot, updatedAt: now() };
      await store.updateSubmission(updated);
      record.budgetSnapshot = snapshot;
    };
    return OpenAIAgentsRunBudget.restore(record.budgetSnapshot, save);
  }

  function usageOutcome(usage: unknown, finishReason?: string) {
    if (usage === null || typeof usage !== "object") return { kind: "unknown" as const };
    const record = usage as Record<string, unknown>;
    const input = record.inputTokens ?? record.input_tokens;
    const output = record.outputTokens ?? record.output_tokens;
    if (typeof input !== "number" || typeof output !== "number"
      || !Number.isSafeInteger(input) || !Number.isSafeInteger(output)) {
      return { kind: "unknown" as const };
    }
    const cached = sumTokenDetails(record.inputTokensDetails ?? record.input_tokens_details,
      ["cached_tokens", "cached_input_tokens"]) ?? 0;
    const reasoning = sumTokenDetails(record.outputTokensDetails ?? record.output_tokens_details,
      ["reasoning_tokens"]) ?? 0;
    return {
      kind: "usage" as const,
      usage: {
        inputTokens: input, outputTokens: output,
        ...(cached > 0 ? { cachedInputTokens: cached } : {}),
        ...(reasoning > 0 ? { reasoningTokens: reasoning } : {}),
      },
      ...(finishReason === undefined ? {} : { finishReason }),
    };
  }

  async function prepareBudgetRequest(
    run: LiveRun, gate: OpenAIAgentsRunBudget, request: ModelRequest,
  ): Promise<{ callId: string; request: ModelRequest }> {
    const converter = await chatConverter();
    const messages = converter.itemsToMessages(request.input, { strictFeatureValidation: false });
    if (request.systemInstructions) {
      messages.unshift({ content: request.systemInstructions, role: "system" });
    }
    const tools: Array<Record<string, unknown>> = [];
    for (const tool of request.tools ?? []) tools.push(converter.toolToOpenAI(tool));
    for (const handoffTool of request.handoffs ?? []) tools.push(converter.convertHandoffTool(handoffTool));
    const callId = randomUUID();
    const view = gate.view;
    const bounds = runBudgetUnenforceable ? undefined : {
      messageFramingTokens: 4,
      toolSchemaOverheadTokens: tools.length > 0 ? 2 : 0,
      maxOutputTokens: runBudgetMaxOutputTokens,
    };
    const effectiveModel = submissionModelRef(run.submission, config!.provider);
    const prepared = await gate.prepare(request, {
      callId,
      pendingId: `budget-${view.generation}`,
      provider: effectiveModel.provider,
      model: effectiveModel.id,
      messages: messages.map(canonicalJson),
      toolSchemas: tools.map(canonicalJson),
      ...(bounds === undefined ? {} : { bounds }),
    });
    if (prepared.status === "allowed") {
      if (prepared.missingPriceWarning) {
        console.warn(JSON.stringify({
          event: "run_budget_pricing_unavailable",
          provider: effectiveModel.provider, model: effectiveModel.id,
        }));
      }
      return { callId, request: prepared.request };
    }
    if (prepared.status === "budget_pending") throw new BudgetPendingSignal(prepared.pending);
    if (prepared.status === "failed" || prepared.status === "unanswered") {
      throw new BudgetExhaustedSignal(
        prepared.reason === "pricing_unavailable" ? "pricing_unavailable" : "budget_exhausted",
      );
    }
    throw new BudgetExhaustedSignal("budget_exhausted");
  }

  function budgetModelFor(run: LiveRun, base: Model): Model {
    if (!run.budgetGate) return base;
    const gate = run.budgetGate;
    return {
      getResponse: async (request: ModelRequest): Promise<ModelResponse> => {
        const prepared = await prepareBudgetRequest(run, gate, request);
        let response: ModelResponse;
        try {
          response = await base.getResponse(prepared.request);
        } catch (error) {
          await gate.settle(prepared.callId, { kind: "unknown" });
          throw error;
        }
        const settled = await gate.settle(prepared.callId, usageOutcome(response.usage));
        if (settled.status === "budget_exhausted") throw new BudgetExhaustedSignal("budget_exhausted");
        return response;
      },
      getStreamedResponse: (request: ModelRequest) => (async function* () {
        const prepared = await prepareBudgetRequest(run, gate, request);
        let length = false;
        let settled = false;
        try {
          for await (const event of base.getStreamedResponse(prepared.request)) {
            const record = event as unknown as Record<string, unknown>;
            if (record.type === "model") {
              const inner = record.event as { choices?: Array<{ finish_reason?: unknown }> } | undefined;
              if (inner?.choices?.[0]?.finish_reason === "length") length = true;
            }
            if (record.type === "response_done") {
              const response = record.response as { usage?: unknown } | undefined;
              const result = await gate.settle(
                prepared.callId, usageOutcome(response?.usage, length ? "length" : "stop"),
              );
              settled = true;
              if (result.status === "budget_exhausted") throw new BudgetExhaustedSignal("budget_exhausted");
            }
            yield event;
          }
          if (!settled) await gate.settle(prepared.callId, { kind: "unknown" });
        } catch (error) {
          if (error instanceof BudgetExhaustedSignal) throw error;
          if (!settled) await gate.settle(prepared.callId, { kind: "unknown" });
          throw error;
        }
      })(),
    };
  }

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
      const topology = agentTopologyFor(config.instructions, config.handoffDemo);
      for (const [agent, tools] of registered) {
        const spec = topology.agents.find(({ name }) => name === agent);
        if (!spec) throw new ConfigError("Unknown agent for local tool registration");
        const names = new Set([
          ...LOCAL_TOOL_NAMES, PUBLISH_ARTIFACT_TOOL_NAME, CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME,
          ...spec.handoffs.map((target) => `transfer_to_${target}`),
        ]);
        for (const identity of tools) {
          const canonical = canonicalName(identity);
          if (typeof identity.execute !== "function" ||
            !validToolIdentity(identity) || names.has(identity.name) || names.has(canonical)) {
            throw new ConfigError("Invalid or ambiguous local tool registration");
          }
          names.add(identity.name);
          names.add(canonical);
        }
      }
      applyTracingPolicy();
      storage = buildStorage(config);
      artifactStore = new ArtifactStore(artifactRoot(config.workspaceRoot, env));
      artifactLimitsConfig = artifactLimits(env);
      workspace = storage.workspaceStore();
      await workspace.resolveConversation(DEFAULT_AGGREGATE_ID, DEFAULT_AGGREGATE_ID).catch(() => undefined);
      provider = new OpenAIProvider({
        apiKey: config.apiKey,
        baseURL: config.baseURL,
        useResponses: config.api === "responses",
      });
      models = new Map();
      for (const id of new Set([config.model, ...config.availableModels])) {
        models.set(id, await provider.getModel(id));
      }
      model = models.get(config.model);
      if (model === undefined) throw new ConfigError("Default model wrapper was not created");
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
      startArtifactRetention();
      return health();
    });

  async function dispose(): Promise<void> {
    stopArtifactRetention?.();
    stopArtifactRetention = undefined;
    const current = provider;
    provider = undefined;
    model = undefined;
    models = new Map();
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

  async function cleanupArtifacts(submissionId: number): Promise<void> {
    const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
    if (conversationId === undefined) return;
    await withSubmissionLock(submissionId, async () => {
      await removeArtifactFiles(artifactStore!, conversationStore(conversationId), submissionId);
    });
  }

  async function removeArtifactFiles(
    files: ArtifactStore, session: SessionStore, submissionId: number, signal?: AbortSignal,
  ): Promise<void> {
    for (const artifact of await session.readArtifacts(submissionId)) {
      if (signal?.aborted) return;
      await files.remove(submissionId, artifact.artifactId);
    }
  }

  function startArtifactRetention(): void {
    if (retentionDays === 0 || stopArtifactRetention) return;
    const files = artifactStore!;
    const index = readyWorkspace();
    stopArtifactRetention = scheduleArtifactRetention(
      (signal) => sweepArtifacts(files, index, signal),
      (error) => console.error("Artifact retention failed", error),
    );
  }

  async function sweepArtifacts(files: ArtifactStore, index: WorkspaceStore, signal: AbortSignal): Promise<void> {
    const at = now();
    for (const submissionId of await files.submissionIds()) {
      if (signal.aborted) return;
      try {
        await withSubmissionLock(submissionId, async () => {
          if (signal.aborted) return;
          const conversationId = await index.conversationOfSubmission(submissionId);
          if (conversationId === undefined || signal.aborted) return;
          const session = conversationStore(conversationId);
          const record = await session.findBySubmissionId(submissionId);
          if (!record || signal.aborted) return;
          const run = live.get(submissionId);
          const legacyInterrupted = !durablePendingActive() && record.status === "interrupted"
            && (!run || run.ended);
          const status = legacyInterrupted ? "unanswered" : record.status;
          if (artifactExpired(status, record.updatedAt, at, retentionDays)) {
            await removeArtifactFiles(files, session, submissionId, signal);
            if (!signal.aborted) await files.pruneEmptySubmissionDir(submissionId);
          }
        });
      } catch (error) {
        console.error(`Artifact retention failed for submission ${submissionId}`, error);
      }
    }
  }

  function readyConfig(): ResolvedConfig {
    if (state !== "ready" || !config || !workspace || !model || !runner) {
      throw new AdapterHttpError(503, state === "failed" ? "Adapter failed to open" : "Adapter is not ready");
    }
    return config;
  }

  function makeLiveRun(submission: SubmissionRecord): LiveRun {
    const { tenantId, agentId } = submission;
    const submissionIdentity = { tenantId, agentId };
    const hasSubmissionIdentity = hasToolRuntimeIdentity(submissionIdentity);
    if (!warnedIdentityMismatch && hasSubmissionIdentity && envIdentity &&
        (submissionIdentity.tenantId !== envIdentity.tenantId ||
         submissionIdentity.agentId.toLowerCase() !== envIdentity.agentId.toLowerCase())) {
      warnedIdentityMismatch = true;
      console.warn(JSON.stringify({
        event: "submission_identity_mismatch",
        message: "Submission identity differs from the runtime environment. Tool keys use the persisted identity.",
      }));
    }
    const topology = agentTopologyFor(config?.instructions ?? "", config?.handoffDemo === true);
    const agentIdentities = agentIdentitiesFor(topology);
    const agentParentCallId = new Map<string, string | null>();
    for (const spec of topology.agents) agentParentCallId.set(spec.name, null);
    return {
      submission,
      toolIdentity: hasSubmissionIdentity ? submissionIdentity : (envIdentity ?? {}),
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
      currentAgent: topology.rootName,
      agentIdentities,
      lastHandoffCallId: null,
      agentParentCallId,
      handoffCalls: new Map(),
      handoffToolTargets: new Map(),
      toolAgents: new Map(),
      toolRestrictions: new Map(),
      restrictedCalls: new Map(),
      hookRejections: new Map(),
    };
  }

  function identityForAgent(run: LiveRun, agentName: string, handoffFrom?: string): AgentIdentity {
    const name = agentName.trim() === "" ? AGENT_NAME : agentName;
    const existing = run.agentIdentities.get(name);
    if (existing) {
      if (handoffFrom !== undefined && existing.handoffFrom !== handoffFrom) {
        const updated: AgentIdentity = { ...existing, handoffFrom };
        run.agentIdentities.set(name, updated);
        return updated;
      }
      return existing;
    }
    const identity: AgentIdentity = {
      id: name,
      name,
      handoffFrom: handoffFrom ?? null,
      instructionsSummary: null,
    };
    run.agentIdentities.set(name, identity);
    return identity;
  }

  function restoreRunAgentState(
    run: LiveRun,
    currentAgentName: string | undefined,
    records: readonly ToolCallRecord[],
  ): void {
    for (const record of records) run.tools.set(record.callId, progressToolFromRecord(record));
    let lastHandoff: ToolCallRecord | undefined;
    for (const record of records) {
      if (record.kind === "handoff") lastHandoff = record;
    }
    if (lastHandoff !== undefined) {
      run.lastHandoffCallId = lastHandoff.callId;
      const target = lastHandoff.agent?.id ?? lastHandoff.agent?.name;
      if (typeof target === "string" && target !== "") {
        run.agentParentCallId.set(target, lastHandoff.callId);
      }
    }
    if (typeof currentAgentName === "string" && currentAgentName !== "") {
      run.currentAgent = currentAgentName;
      identityForAgent(run, currentAgentName);
    }
  }

  function decisionFor(run: LiveRun, identity: ToolIdentity) {
    const pin = run.submission.toolPolicy;
    return pin === undefined ? "allow" : toolDecision(pin, identity);
  }

  function hookMatches(run: LiveRun, identity: ToolIdentity): boolean {
    return matchesToolCallPolicy(run.submission.toolCallPolicy, {
      toolName: identity.name, canonicalName: canonicalName(identity),
    });
  }

  function interruptionEntry(
    run: LiveRun, item: unknown, info: InterruptionInfo, turn: number, at: number,
  ): PendingEntry {
    const agent = (item as { agent?: { name: string } }).agent?.name ?? run.currentAgent;
    const identity = registered.get(agent)?.find(({ name }) => name === info.name) ?? { name: info.name };
    const decision = decisionFor(run, identity);
    const entry = pendingEntryFromInfo(info, at);
    if (decision === "deny" || !hookMatches(run, identity)) return entry;
    const callIdentity = createHash("sha256")
      .update(stableStringify([turn, agent, info.callId, info.name, info.arguments])).digest("hex");
    const nextApprovalStages: PendingEntry["nextApprovalStages"] = [];
    if (decision === "approve") nextApprovalStages.push("tool_approval");
    if (info.kind === "subagent_call" || info.kind === "event") nextApprovalStages.push(info.kind);
    return { ...entry, id: `tc_hook:${callIdentity}`, kind: "approval", nextApprovalStages };
  }

  function restrictionFor(run: LiveRun, agentName: string, identity: ToolIdentity, canApprove: boolean) {
    const decision = decisionFor(run, identity);
    const code = decision === "deny" ? "tool_denied"
      : decision === "approve" && !canApprove ? "approval_required" : undefined;
    if (code === undefined) return undefined;
    const restriction: ToolRestriction = {
      name: canonicalName(identity),
      code,
      message: code === "tool_denied" ? TOOL_DENIED_MESSAGE : "Tool requires unavailable human approval.",
    };
    run.toolRestrictions.get(agentName)!.set(identity.name, restriction);
    return restriction;
  }

  /** Build one agent's tools, wiring the per-agent sink (identity/parent chain) and replay guard. */
  function buildToolsForAgent(
    run: LiveRun,
    store: SessionStore,
    agentName: string,
    runtime: ToolRuntime,
  ): FunctionTool<any, any, any>[] {
    const cfg = config!;
    const extra = registered.get(agentName) ?? [];
    const identities = new Map(extra.map((identity) => [identity.name, identity]));
    const pin = run.submission.toolPolicy;
    const approvalSet = new Set(pin === undefined ? cfg.approvalTools :
      [...LOCAL_TOOL_NAMES.map((name) => ({ name })), ...extra, { name: PUBLISH_ARTIFACT_TOOL_NAME }]
        .filter((identity) => toolDecision(pin, identity) === "approve").map(({ name }) => name));
    const sink = {
      settle: (captured: CapturedToolCall) => settleToolCall(run, captured, agentName),
    };
    const { submissionId, requestId } = run.submission;
    const toolIdentity = { ...run.toolIdentity, aggregateId: run.submission.aggregateId, requestId };
    const recoveryFor = (call: FunctionCallItem) => runtime.recovery?.get(invocationFingerprint(agentName, call));
    const executionSink: ToolCallSink = {
      async start(call, args) {
        const { callId, name, arguments: originalArguments } = call;
        const retained = retainedResult(runtime.history ?? [], agentName, callId, name, args);
        try {
          const recovery = recoveryFor(call);
          const execution = recovery?.execution ?? await store.startToolExecution(submissionId, {
            requestId,
            callId,
            agentName,
            name,
            arguments: args,
            originalArguments,
            originalArgumentsDigest: digestOriginalArguments(originalArguments),
            policy: toolPolicy(name),
            recoveryAttempts: 0,
            automaticReruns: 0,
          }, (id) => {
            const context = deriveToolContext({ ...toolIdentity, callId: id });
            return withStoredToolContext(context, () => ({ startedAt: now(), idempotencyKey: context?.idempotencyKey ?? null }));
          }, retained !== undefined);
          const callIdentity = execution?.callIdentity ?? callId;
          let result: Pick<CapturedToolCall, "output"> | undefined = retained;
          if (execution?.status === "done" || execution?.status === "error") {
            result = execution.result;
          } else if (execution?.status === "abandoned") {
            result = { output: [{ type: "text", text: recoveryOutput(interrupted) }] };
          } else if (recovery && typeof recovery.next !== "string") {
            const failure = recoveryErrorResult(recovery.execution, recovery.next, now());
            await executionSink.settle(failure, callIdentity);
            result = failure;
          } else if (execution) {
            result = undefined;
            if (recovery && typeof recovery.next === "string") {
              const counter = recovery.next;
              const advanced = { ...execution, [counter]: execution[counter] + 1 };
              if (!await store.updateStartedExecution(submissionId, execution, advanced)) {
                throw new Error("Tool recovery attempt is no longer available");
              }
            } else if (runtime.blocked?.has(callIdentity)) {
              result = { output: [{ type: "text", text: recoveryOutput(interrupted) }] };
            }
          }
          const idempotencyKey = execution?.idempotencyKey;
          return {
            callIdentity,
            startedAt: execution?.startedAt,
            result,
            run: (body) => idempotencyKey === undefined
              ? withToolContext({ ...toolIdentity, callId: callIdentity }, body)
              : withStoredToolContext(idempotencyKey ? { callId: callIdentity, idempotencyKey } : undefined, body),
          };
        } catch (error) {
          reportPersistence("startToolExecution", error);
          throw error;
        }
      },
      async settle(captured, callIdentity = captured.callId) {
        const { status } = captured;
        let durable = false;
        if (status === "done" || status === "error") {
          try {
            await store.settleToolExecution(submissionId, callIdentity, { ...captured, status });
            durable = true;
          } catch (error) {
            // Keep the existing retained result path available after the body has run.
            reportPersistence("settleToolExecution", error);
          }
        }
        await settleToolCall(run, captured, agentName, callIdentity, durable);
      },
    };
    const local = createLocalTools({
      cwd: store.cwd,
      now,
      sink: executionSink,
      registered: extra,
      ...(cfg.durablePending ? { approvalTools: approvalSet } : {}),
    });
    const tools = local.map((base) => {
      const isApproval = approvalSet.has(base.name);
      if (pin === undefined && isApproval && !cfg.durablePending) {
        // §2.7 fail-closed: durable pending is disabled, so pending capabilities are not declared
        // and an approval-required tool returns an error result instead of executing.
        return {
          ...base,
          async invoke(context: unknown, input: string, details: unknown) {
            const call = (details as { toolCall?: FunctionCallItem } | undefined)?.toolCall;
            if (call && recoveryFor(call)) return base.invoke(context as never, input, details as never);
            const callId =
              (details as { toolCall?: { callId?: string } } | undefined)?.toolCall?.callId ??
              `${base.name}:local`;
            const args = parseArguments(input);
            const prior = retainedResult(runtime.history ?? [], agentName, callId, base.name, args);
            if (prior) {
              return outputTextOf(prior.output);
            }
            const message = `approval required for ${base.name}, but durable pending is not enabled`;
            const text = JSON.stringify({ error: { code: "approval_required", message } });
            const at = now();
            await sink.settle({
              callId,
              name: base.name,
              arguments: args,
              status: "error",
              auditStatus: "blocked",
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
      return base;
    });
    tools.push(createArtifactPublishTool({
      cwd: store.cwd,
      submissionId: run.submission.submissionId,
      sessionStore: store,
      artifactStore: artifactStore!,
      limits: artifactLimitsConfig!,
      sink: executionSink,
      lock: <T>(fn: () => Promise<T>) => withSubmissionLock(run.submission.submissionId, fn),
      now,
    }));
    const recordedTools = new Set(tools);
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
    return tools.flatMap((base) => {
      const recorded = recordedTools.has(base);
      const identity = identities.get(base.name) ?? base;
      const hook = hookMatches(run, identity);
      const restriction = restrictionFor(run, agentName, identity, (recorded || hook) && cfg.durablePending);
      if (restriction?.code === "tool_denied") return [];
      const approval = approvalSet.has(base.name) && (pin !== undefined || base.name !== PUBLISH_ARTIFACT_TOOL_NAME);
      return [{
        ...base,
        ...(restriction ? {
          needsApproval: async () => false,
          errorFunction: () => restrictionOutput(restriction),
        } : {}),
        ...(!restriction && ((pin && approval && cfg.durablePending) || hook)
          ? { needsApproval: async () => true } : {}),
        async invoke(context, input, details) {
          if (restriction) return restrictionOutput(restriction);
          const call = details?.toolCall;
          const callId = call?.callId;
          const args = call && (recoveryFor(call)?.execution.arguments ??
            (approval && recorded ? runtime.overrides?.get(call.callId) : undefined));
          const invoke = () => base.invoke(context, args === undefined ? input : JSON.stringify(args), details);
          return recorded && callId
            ? toolExecutionLocks.run(JSON.stringify([submissionId, callId]), invoke)
            : withToolContext({ ...toolIdentity, callId }, invoke);
        },
      }];
    });
  }

  /** §7.6: SDK model wrapper for this submission's persisted effective model. */
  function modelForSubmission(record: SubmissionRecord): Model {
    const ref = submissionModelRef(record, config!.provider);
    const found = models.get(ref.id);
    if (found === undefined) {
      throw new ConfigError(`Model ${ref.provider}/${ref.id} is not available in this runtime`);
    }
    return found;
  }

  /** Build the fixed multi-agent graph for one run, wiring each agent's tool sink and handoffs. */
  function buildAgent(run: LiveRun, store: SessionStore, runtime: ToolRuntime = {}): Agent {
    const cfg = config!;
    const { configBytesBase64, configApplicationVersion } = run.submission;
    const systemText = configApplicationVersion === CONFIG_APPLICATION_VERSION && configBytesBase64 !== undefined
      ? configSystemText(configBytesBase64, configApplicationVersion)
      : undefined;
    const instructions = systemText === undefined ? cfg.instructions : `${cfg.instructions}\n\n${systemText}`;
    const topology = agentTopologyFor(instructions, cfg.handoffDemo);
    const agents = new Map<string, Agent>();
    for (const spec of topology.agents) {
      run.toolRestrictions.set(spec.name, new Map());
      const tools = buildToolsForAgent(run, store, spec.name, runtime);
      agents.set(
        spec.name,
        new Agent({
          name: spec.name,
          instructions: spec.instructions,
          model: budgetModelFor(run, modelForSubmission(run.submission)),
          tools,
        }),
      );
    }
    for (const spec of topology.agents) {
      const agent = agents.get(spec.name)!;
      agent.handoffs = spec.handoffs.flatMap((targetName) => {
        const target = agents.get(targetName);
        if (!target) throw new Error(`unknown handoff target ${targetName}`);
        const transfer = handoff(target);
        const identity = { name: transfer.toolName };
        if (restrictionFor(run, spec.name, identity, false)) return [];
        if (!hookMatches(run, identity)) return [transfer];
        run.toolRestrictions.get(spec.name)!.set(identity.name, {
          name: identity.name, code: "approval_required", message: "Tool requires unavailable policy approval.",
        });
        return [];
      });
    }
    run.handoffToolTargets.clear();
    for (const spec of topology.agents) {
      const agent = agents.get(spec.name)!;
      for (const item of agent.handoffs) {
        const candidate = item as unknown as {
          toolName?: unknown;
          agent?: { name?: unknown };
        };
        if (typeof candidate.toolName === "string" && typeof candidate.agent?.name === "string") {
          run.handoffToolTargets.set(candidate.toolName, candidate.agent.name);
        }
      }
    }
    return agents.get(topology.rootName)!;
  }

  /** Start one streamed run and normalise the SDK's generic return the adapter uses. */
  async function startStream(
    agent: Agent,
    input: string | AgentInputItem[] | RunState<unknown, Agent>,
    run: LiveRun,
  ): Promise<StreamedRun> {
    let modelAgent = run.currentAgent;
    return (await runner!.run(agent, input as never, {
      stream: true,
      signal: run.abort.signal,
      ...(run.submission.toolPolicy === undefined ? {} : {
        toolNotFoundBehavior: "return_error_to_model" as const,
        callModelInputFilter: ({ agent: owner, modelData }) => {
          modelAgent = owner.name;
          return modelData;
        },
        toolErrorFormatter: ({ kind, toolName }) => {
          const restriction = run.toolRestrictions.get(modelAgent)?.get(toolName);
          return kind === "tool_not_found" && restriction ? restrictionOutput(restriction) : undefined;
        },
      }),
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
      toolNames: checkpointToolNames(cfg),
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
    if (checkpoint) {
      // Older checkpoints copied suffixed execution identities into the provider callId field.
      if (!checkpoint.pending.some((entry) => entry.kind === "tool_recovery"
        && entry.id === `tr_${entry.callId}` && /#\d+$/.test(entry.id))) return checkpoint;
      const executions = await store.readToolExecutions(record.submissionId);
      const providerIds = new Map(executions.map(({ callIdentity, callId }) => [`tr_${callIdentity}`, callId]));
      return {
        ...checkpoint,
        pending: checkpoint.pending.map((entry) => entry.kind === "tool_recovery"
          ? { ...entry, callId: providerIds.get(entry.id) ?? entry.callId } : entry),
      };
    }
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
      await handleEvent(run, event);
      if (isCheckpointEvent(event)) await persistActiveCheckpoint(run, result);
    }
    await result.completed;
  }

  /** Apply the terminal status with a compare-and-set so a stale run cannot clobber a newer one. */
  async function finalizeRun(
    run: LiveRun,
    fields: { status: SubmissionState; answer: string | null; error: string | null; usage?: RunUsage[] },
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

  async function finalizeInterrupted(run: LiveRun, result?: StreamedRun): Promise<void> {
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

  /** Persist one settled record and fold it into the live snapshot. Errors are reported, not swallowed. */
  async function persistToolRecord(run: LiveRun, record: ToolCallRecord, progress: ProgressTool): Promise<void> {
    const store = conversationStore(run.submission.conversationId);
    try {
      await store.appendToolRecord(run.submission.submissionId, record);
    } catch (error) {
      // The retained history must never fail a run, but the failure is surfaced (not silent).
      reportPersistence("appendToolRecord", error);
    }
    run.tools.set(record.callId, progress);
    emit(run, true);
  }

  /** Persist one settled tool call with the producing agent identity and handoff parent chain. */
  async function settleToolCall(
    run: LiveRun,
    captured: CapturedToolCall,
    agentName?: string,
    callIdentity?: string,
    durableExecution = false,
  ): Promise<void> {
    run.livePending.delete(captured.callId);
    const resolvedName = agentName ?? run.toolAgents.get(captured.callId) ?? run.currentAgent;
    if (toolAudit && auditNames.has(captured.name)) {
      const { submissionId } = run.submission;
      try {
        if (!durableExecution && (captured.status === "done" || captured.status === "error" || captured.status === "blocked")) {
          const store = conversationStore(run.submission.conversationId);
          const prior = !callIdentity && (await store.readToolExecutions(submissionId)).find((execution) =>
            execution.callId === captured.callId && execution.name === captured.name && execution.startedAt === captured.startedAt);
          if (!prior) {
            await store.saveToolAuditSettlement(submissionId, {
              ...auditSettlement(captured), identity: callIdentity ?? JSON.stringify([resolvedName, captured.name, captured.callId]),
            });
          }
        }
        await syncToolAudit(submissionId);
      } catch {
        console.warn(JSON.stringify({ event: "tool-audit-replay-pending", submissionId }));
      }
    }
    const identity = captured.agent ?? identityForAgent(run, resolvedName);
    // Decision M: non-nested model tools keep v1 parentCallId semantics (null); the producing
    // agent is expressed only by `agent`, while handoff records chain to the previous handoff.
    const parentCallId = null;
    const record = boundToolCallRecord({
      callId: captured.callId,
      name: captured.name,
      kind: "model",
      parentCallId,
      status: captured.status,
      isError: captured.isError,
      error: captured.error,
      arguments: captured.arguments,
      output: captured.output,
      ...(captured.details === undefined ? {} : { details: captured.details }),
      ...(captured.structuredOutput === undefined ? {} : { structuredOutput: captured.structuredOutput }),
      diagnostics: captured.diagnostics ?? [],
      startedAt: captured.startedAt,
      endedAt: captured.endedAt,
      durationMs: captured.durationMs,
      truncated: false,
      adapter: {
        harness: OPENAI_HARNESS,
        ...(captured.diagnostics && run.submission.config ? { ref: { ...run.submission.config } } : {}),
      },
      agent: identity,
    });
    await persistToolRecord(run, record, {
      callId: record.callId,
      name: record.name,
      kind: record.kind,
      parentCallId: record.parentCallId,
      ...(record.agent === undefined ? {} : { agent: record.agent }),
      status: record.status,
      ...(record.isError ? { isError: true as const } : {}),
      output: contentText(captured),
      elapsedMs: record.durationMs ?? undefined,
      arguments: record.arguments,
      ...(record.details === undefined ? {} : { details: record.details }),
      ...(record.diagnostics.length === 0 ? {} : { diagnostics: record.diagnostics }),
    });
  }

  /** Persist one SDK handoff (`RunHandoffCallItem` + `RunHandoffOutputItem`) as `kind:"handoff"`. */
  async function settleHandoff(
    run: LiveRun,
    handoffCall: {
      callId: string;
      name: string;
      arguments: ProtocolObject;
      outputText: string;
      source: string;
      target: string;
      startedAt: number;
      endedAt: number;
    },
  ): Promise<void> {
    const targetIdentity = identityForAgent(run, handoffCall.target, handoffCall.source);
    const parentCallId = run.lastHandoffCallId;
    const record = boundToolCallRecord({
      callId: handoffCall.callId,
      name: handoffCall.name,
      kind: "handoff",
      parentCallId,
      status: "done",
      isError: false,
      error: null,
      arguments: handoffCall.arguments,
      output:
        handoffCall.outputText === ""
          ? []
          : [{ type: "text", text: handoffCall.outputText }],
      diagnostics: [] as ToolCallDiagnostic[],
      startedAt: handoffCall.startedAt,
      endedAt: handoffCall.endedAt,
      durationMs: Math.max(0, handoffCall.endedAt - handoffCall.startedAt),
      truncated: false,
      adapter: { harness: OPENAI_HARNESS },
      agent: targetIdentity,
    });
    run.lastHandoffCallId = record.callId;
    run.agentParentCallId.set(targetIdentity.id, record.callId);
    run.currentAgent = targetIdentity.id;
    run.toolAgents.set(record.callId, targetIdentity.id);
    await persistToolRecord(run, record, {
      callId: record.callId,
      name: record.name,
      kind: "handoff",
      parentCallId: record.parentCallId,
      ...(record.agent === undefined ? {} : { agent: record.agent }),
      status: record.status,
      output: handoffCall.outputText,
      elapsedMs: record.durationMs ?? undefined,
      arguments: record.arguments,
    });
  }

  async function settleSyntheticError(
    run: LiveRun,
    callId: string,
    name: string,
    args: ProtocolObject,
    code: string,
    message: string,
    policy = false,
  ): Promise<void> {
    const at = now();
    const text = JSON.stringify({ error: { code, message } });
    await settleToolCall(run, {
      callId,
      name,
      arguments: args,
      status: "error",
      ...(policy ? { auditStatus: "blocked" as const } : {}),
      isError: true,
      error: message,
      ...(policy ? { diagnostics: [{ severity: "error", code, message }] } : {}),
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
        ...(existing?.kind === undefined ? {} : { kind: existing.kind }),
        ...(existing?.parentCallId === undefined ? {} : { parentCallId: existing.parentCallId }),
        ...(existing?.agent === undefined ? {} : { agent: existing.agent }),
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

  function handoffOutputText(item: { output?: unknown }, raw: { output?: unknown }): string {
    const value = item.output !== undefined ? item.output : raw.output;
    if (typeof value === "string") return value;
    if (value === undefined || value === null) return "";
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }

  async function handleEvent(run: LiveRun, event: RunStreamEvent): Promise<void> {
    if (event.type === "raw_model_stream_event") {
      const data = (event as RunRawModelStreamEvent).data as unknown as Record<string, unknown>;
      if (typeof data?.delta === "string") {
        if (data.type === "output_text_delta") run.text += data.delta;
        else if (data.type === "response.reasoning_summary_text.delta") run.thinking += data.delta;
      }
      emit(run);
      return;
    }
    if (event.type === "agent_updated_stream_event") {
      const agentName = (event as unknown as { agent?: { name?: unknown } }).agent?.name;
      if (typeof agentName === "string" && agentName !== "") {
        run.currentAgent = agentName;
        identityForAgent(run, agentName);
        emit(run);
      }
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
      agent?: { name?: string };
      sourceAgent?: { name?: string };
      targetAgent?: { name?: string };
    };
    if (item.type === "handoff_call_item") {
      const raw = item.rawItem as unknown as FunctionCallItem;
      const sourceName = item.agent?.name ?? run.currentAgent;
      const targetName =
        run.handoffToolTargets.get(raw.name) ?? raw.name.replace(/^transfer_to_/, "");
      const args = parseArguments(raw.arguments);
      const startedAt = now();
      run.handoffCalls.set(raw.callId, {
        startedAt,
        name: raw.name,
        arguments: args,
        source: sourceName,
        target: targetName,
      });
      const targetIdentity = identityForAgent(run, targetName, sourceName);
      run.tools.set(raw.callId, {
        callId: raw.callId,
        name: raw.name,
        kind: "handoff",
        parentCallId: run.lastHandoffCallId,
        agent: targetIdentity,
        status: "running",
        arguments: args,
      });
    } else if (item.type === "handoff_output_item") {
      const raw = item.rawItem as unknown as FunctionCallResultItem;
      const callId = raw.callId;
      const pending = run.handoffCalls.get(callId);
      const sourceName = item.sourceAgent?.name ?? pending?.source ?? run.currentAgent;
      const targetName = item.targetAgent?.name ?? pending?.target ?? sourceName;
      const startedAt = pending?.startedAt ?? now();
      const endedAt = now();
      const name = raw.name ?? pending?.name ?? `transfer_to_${targetName}`;
      const args = pending?.arguments ?? {};
      const outputText = handoffOutputText(item, raw);
      await settleHandoff(run, {
        callId,
        name,
        arguments: args,
        outputText,
        source: sourceName,
        target: targetName,
        startedAt,
        endedAt,
      });
      run.handoffCalls.delete(callId);
      emit(run);
      return;
    } else if (item.type === "tool_call_item") {
      const raw = item.rawItem as unknown as FunctionCallItem;
      const agentName = item.agent?.name ?? run.currentAgent;
      run.toolAgents.set(raw.callId, agentName);
      const providerName = raw.namespace && raw.namespace !== raw.name ? `${raw.namespace}.${raw.name}` : raw.name;
      const restriction = run.toolRestrictions.get(agentName)?.get(providerName);
      if (restriction) {
        run.restrictedCalls.set(raw.callId, restriction);
        return;
      }
      const identity = identityForAgent(run, agentName);
      const parentCallId = null;
      const existing = run.tools.get(raw.callId);
      const args = normalizeCallAgentToolArguments(raw.name, parseArguments(raw.arguments));
      const info: InterruptionInfo = {
        callId: raw.callId,
        name: raw.name,
        kind: pendingKindForTool(raw.name),
        arguments: args,
      };
      // Verified runs publish pending from the SDK's approval event after tool lookup.
      const needsApproval =
        run.submission.toolPolicy === undefined &&
        config?.durablePending === true &&
        (info.kind !== "tool_approval" || config.approvalTools.includes(raw.name)) &&
        !run.decidedCallIds.has(raw.callId);
      const provisional =
        needsApproval && withinPendingArgumentsLimit(info) ? pendingEntryFromInfo(info, now()) : undefined;
      if (provisional && !run.livePending.has(raw.callId)) {
        run.livePending.set(raw.callId, provisional);
      }
      run.tools.set(raw.callId, {
        callId: raw.callId,
        name: raw.name,
        kind: "model",
        parentCallId,
        agent: identity,
        // Oversized arguments are rejected at the interruption before pending is published.
        status: provisional ? "interrupted" : "running",
        arguments: args,
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    } else if (item.type === "tool_approval_item") {
      const info = interruptionInfo(item);
      const agentName = item.agent?.name ?? run.currentAgent;
      run.toolAgents.set(info.callId, agentName);
      const identity = identityForAgent(run, agentName);
      const parentCallId = run.agentParentCallId.get(identity.id) ?? null;
      if (
        config?.durablePending === true &&
        run.submission.toolCallPolicy === undefined &&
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
        kind: existing?.kind ?? "model",
        parentCallId: existing?.parentCallId ?? parentCallId,
        agent: existing?.agent ?? identity,
        status: run.livePending.has(info.callId) || run.submission.toolCallPolicy !== undefined ? "interrupted" : "running",
        ...(existing?.arguments === undefined ? { arguments: info.arguments } : { arguments: existing.arguments }),
        ...(existing?.output === undefined ? {} : { output: existing.output }),
        ...(existing?.elapsedMs === undefined ? {} : { elapsedMs: existing.elapsedMs }),
        ...(existing?.details === undefined ? {} : { details: existing.details }),
      });
    } else if (item.type === "tool_call_output_item") {
      const raw = item.rawItem as unknown as FunctionCallResultItem;
      run.livePending.delete(raw.callId);
      const agentName = item.agent?.name ?? run.toolAgents.get(raw.callId) ?? run.currentAgent;
      const restriction = run.hookRejections.get(raw.callId) ?? run.restrictedCalls.get(raw.callId) ??
        run.toolRestrictions.get(agentName)?.get(raw.name);
      run.hookRejections.delete(raw.callId);
      run.restrictedCalls.delete(raw.callId);
      if (restriction && item.output === restrictionOutput(restriction)) {
        await settleSyntheticError(run, raw.callId, restriction.name, {}, restriction.code, restriction.message, true);
        return;
      }
      const existing = run.tools.get(raw.callId);
      const identity = identityForAgent(run, agentName);
      const parentCallId = run.agentParentCallId.get(identity.id) ?? null;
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
          kind: existing?.kind ?? "model",
          parentCallId: existing?.parentCallId ?? parentCallId,
          agent: existing?.agent ?? identity,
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
        const effectiveModel = submissionModelRef(run.submission, config!.provider);
        const usage = runUsageFromSdk(result.state.usage, effectiveModel.id);
        await persistHistory(session, result);
        await finalizeRun(
          run,
          { status: "done", answer, error: null, ...(usage === undefined ? {} : { usage }) },
          result,
        );
        return;
      }
      const at = now();
      const withInfo = interruptions.map((item) => {
        const info = interruptionInfo(item);
        return { item, info, entry: interruptionEntry(run, item, info, result.state._currentTurn, at) };
      });
      const badArtifacts = withInfo.filter(({ info }) =>
        info.name === CALL_AGENT_TOOL_NAME && normalizeCallAgentArguments(info.arguments).error !== undefined,
      );
      if (badArtifacts.length > 0) {
        for (const { item, info } of badArtifacts) {
          const message = normalizeCallAgentArguments(info.arguments).error ?? "invalid call_agent artifacts";
          await settleSyntheticError(run, info.callId, info.name, info.arguments, "invalid_artifacts", message);
          result.state.reject(item, { message: JSON.stringify({ error: { code: "invalid_artifacts", message } }) });
        }
        result = await startStream(agent, result.state as unknown as RunState<unknown, Agent>, run);
        continue;
      }
      const oversized = withInfo.filter(
        ({ entry }) => serializedArgumentBytes(entry.arguments) > pendingArgumentsLimit(entry.kind),
      );
      if (oversized.length > 0) {
        for (const { item, info, entry } of oversized) {
          const message = `${info.name} arguments exceed ${pendingArgumentsLimit(entry.kind)} bytes`;
          await settleSyntheticError(run, info.callId, info.name, info.arguments, "arguments_too_large", message);
          result.state.reject(item, { message: JSON.stringify({ error: { code: "arguments_too_large", message } }) });
        }
        result = await startStream(agent, result.state as unknown as RunState<unknown, Agent>, run);
        continue;
      }
      const budgetGate = run.budgetGate ?? await prepareBudgetGate(run);
      if (budgetGate !== undefined) {
        let rejected = false;
        const kept: typeof withInfo = [];
        for (const item of withInfo) {
          if (item.entry.kind === "subagent_call") {
            const reservation = await budgetGate.reserveChild(item.entry.id);
            if (reservation.status === "budget_exceeded") {
              await settleSyntheticError(
                run, item.info.callId, item.info.name, item.info.arguments,
                "budget_exceeded", "budget_exceeded",
              );
              result.state.reject(item.item, {
                message: JSON.stringify({ error: { code: "budget_exceeded", message: "budget_exceeded" } }),
              });
              rejected = true;
              continue;
            }
            if (reservation.status === "reserved") {
              item.entry.budgetReservation = reservation.reservation as unknown as ProtocolObject;
            }
          }
          kept.push(item);
        }
        if (rejected) {
          result = await startStream(agent, result.state as unknown as RunState<unknown, Agent>, run);
          continue;
        }
        withInfo.splice(0, withInfo.length, ...kept);
      }
      if (run.cancelRequested || run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
        return;
      }
      const entries = withInfo.map(({ entry }) => entry);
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
      if (run.submission.toolCallPolicy !== undefined && !checkpoint) {
        throw new Error("Tool call policy approval checkpoint could not be persisted");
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

  async function parkBudgetPending(
    run: LiveRun,
    session: FileSession,
    result: StreamedRun | undefined,
    pending: { id: string; current: RunBudgetLimits; ceiling: RunBudgetLimits; minimum: RunBudgetLimits },
  ): Promise<void> {
    if (result) await persistHistory(session, result);
    const entry: PendingEntry = {
      id: pending.id,
      kind: "budget",
      callId: null,
      name: "budget",
      arguments: {
        current: pending.current as ProtocolObject,
        ceiling: pending.ceiling as ProtocolObject,
        minimum: pending.minimum as ProtocolObject,
      },
      createdAt: now(),
      expiresAt: null,
      decision: null,
    };
    const store = conversationStore(run.submission.conversationId);
    try {
      await updateCheckpoint(store, run.submission, (current) => {
        const runState = result?.state.toString() ?? current?.runState ?? "";
        if (current === undefined) return newCheckpoint(run.submission, runState, "waiting", [entry]);
        if (current.phase === "closed") return undefined;
        return {
          ...current,
          phase: "waiting",
          runState,
          pending: mergePending(current.pending, [entry]),
        };
      });
    } catch (error) {
      reportPersistence("writeCheckpoint", error);
    }
    run.finalPendingInputs = [toWirePending(entry)];
    emitInterrupted(run, run.finalPendingInputs, [entry]);
    await finalizeInterrupted(run, result);
  }

  async function budgetRetryAllowed(run: LiveRun): Promise<boolean> {
    const store = conversationStore(run.submission.conversationId);
    const checkpoint = await readCheckpointCompat(store, run.submission);
    return (checkpoint?.budgetRetryAttempts ?? 0) < MAX_BUDGET_RETRY_ATTEMPTS;
  }

  async function markBudgetRetry(
    run: LiveRun,
    session: FileSession,
    result: StreamedRun | undefined,
  ): Promise<void> {
    if (result) await persistHistory(session, result);
    const store = conversationStore(run.submission.conversationId);
    try {
      await updateCheckpoint(store, run.submission, (current) => {
        const runState = result?.state.toString() ?? current?.runState ?? "";
        const attempts = (current?.budgetRetryAttempts ?? 0) + 1;
        if (current === undefined) {
          return {
            ...newCheckpoint(run.submission, runState, "resuming"),
            budgetRetry: true, budgetRetryAttempts: attempts,
          };
        }
        if (current.phase === "closed") return undefined;
        return {
          ...current, phase: "resuming", runState, budgetRetry: true, budgetRetryAttempts: attempts,
        };
      });
    } catch (error) {
      reportPersistence("writeCheckpoint", error);
    }
    const submissionId = run.submission.submissionId;
    if (live.get(submissionId) === run) live.delete(submissionId);
    activeSubmissions.set(submissionId, run.submission.conversationId);
    endRun(run);
  }

  async function runWithInput(
    run: LiveRun,
    session: FileSession,
    input: string | AgentInputItem[],
  ): Promise<void> {
    const submission = run.submission;
    const store = conversationStore(submission.conversationId);
    await store.ensure();
    await prepareBudgetGate(run);
    let result: StreamedRun | undefined;
    try {
      const agent = buildAgent(run, store);
      result = await startStream(agent, input, run);
      await persistActiveCheckpoint(run, result);
      await driveRun(run, agent, session, result);
    } catch (error) {
      if (error instanceof BudgetPendingSignal) {
        await parkBudgetPending(run, session, result, error.pending);
        return;
      }
      if (error instanceof BudgetExhaustedSignal) {
        await finalizeRun(
          run,
          { status: "unanswered", answer: null, error: error.reason },
          result,
        );
        return;
      }
      if (run.budgetGate !== undefined && !run.cancelRequested
        && (isConnectionLoss(error) || run.shutdownRequested || run.abort.signal.aborted)
        && await budgetRetryAllowed(run)) {
        await markBudgetRetry(run, session, result);
        return;
      }
      if (result) await persistHistory(session, result);
      if (run.abort.signal.aborted) {
        await finalizeRun(run, { status: "unanswered", answer: null, error: abortError(run) }, result);
      } else {
        await finalizeRun(run, { status: "error", answer: null, error: messageOf(error) }, result);
      }
    }
  }

  async function budgetResumeInput(session: FileSession, prompt: string): Promise<string | AgentInputItem[]> {
    const history = await session.getItems();
    return history.length > 0 ? history : [userMessageItem(prompt)];
  }

  /** Run a fresh submission: history + prompt in, checkpoints and history persisted out. */
  async function executeRun(run: LiveRun): Promise<void> {
    const submission = run.submission;
    const store = conversationStore(submission.conversationId);
    await store.ensure();
    const session = createFileSession(store.sessionFile, submission.conversationId);
    const history = await session.getItems();
    await runWithInput(run, session, [...history, userMessageItem(submission.prompt)]);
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
    if (checkpoint.budgetResume === true) {
      const run = makeLiveRun(record);
      run.recovered = true;
      const updated: SubmissionRecord = {
        ...record, status: "running", answer: null, error: null, updatedAt: now(),
      };
      const written = await store.updateSubmission(updated, { onlyIfActive: true, allowInterrupted: true });
      run.submission = written ? updated : ((await store.findBySubmissionId(record.submissionId)) ?? updated);
      if (signal.aborted || state !== "ready") return;
      live.set(record.submissionId, run);
      const session = createFileSession(store.sessionFile, conversationId);
      const resumeMessage = checkpoint.budgetResumeMessage;
      await updateCheckpoint(store, run.submission, (current) =>
        current === undefined ? current : { ...current, budgetResume: undefined, budgetResumeMessage: undefined },
      );
      run.completion = (async () => {
        if (resumeMessage !== undefined) {
          const history = await session.getItems();
          await runWithInput(run, session, [...history, userMessageItem(resumeMessage)]);
        } else {
          await runWithInput(run, session, await budgetResumeInput(session, record.prompt));
        }
      })();
      return;
    }
    const cfg = config!;
    const drift = await withSubmissionLock(record.submissionId, async () => {
      if (signal.aborted || state !== "ready") return "abort";
      const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
      if (isTerminalStatus(freshRecord.status)) return "abort";
      const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
      if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return "abort";
      if (
        checkpoint.agentName !== AGENT_NAME ||
        !sameStringList(checkpoint.toolNames, checkpointToolNames(cfg)) ||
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
    const existingRecords = await store.readToolRecords(record.submissionId);
    for (const toolRecord of existingRecords) {
      replay.set(toolRecord.callId, toolRecord);
    }
    if (signal.aborted || state !== "ready") return;
    const tables = collectDecisionTables(checkpoint);
    const run = makeLiveRun(record);
    run.recovered = true;
    run.decidedCallIds = tables.decidedCallIds;
    await prepareBudgetGate(run);
    const abortRun = () => run.abort.abort();
    signal.addEventListener("abort", abortRun, { once: true });
    if (signal.aborted) {
      abortRun();
      return;
    }
    const runtime: ToolRuntime = {
      replay,
      history: existingRecords,
      overrides: tables.overrides,
      injections: tables.injections,
    };
    let agent: Agent;
    let restored: RunState<unknown, Agent>;
    try {
      agent = buildAgent(run, store, runtime);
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
    restoreRunAgentState(run, restored.currentAgent?.name, existingRecords);
    const prepared = await withSubmissionLock(record.submissionId, async () => {
      if (signal.aborted || state !== "ready") return undefined;
      const freshRecord = (await store.findBySubmissionId(record.submissionId)) ?? record;
      if (isTerminalStatus(freshRecord.status)) return undefined;
      const freshCheckpoint = await readCheckpointCompat(store, freshRecord);
      if (!freshCheckpoint || freshCheckpoint.phase !== "resuming") return undefined;
      const executions = await store.readToolExecutions(record.submissionId);
      const started = new Set(executions.map(executionFingerprint));
      const added: PendingEntry[] = [];
      let sdkOwed = false;
      for (const item of restored.getInterruptions()) {
        const info = interruptionInfo(item);
        const fingerprint = item.rawItem.type === "function_call"
          ? invocationFingerprint(item.agent.name, item.rawItem) : undefined;
        if (fingerprint && sdkResult(restored, item.agent.name, info.callId, fingerprint)) continue;
        if (fingerprint && started.has(fingerprint)) {
          // The write-ahead record proves this approval already reached its tool.
          restored.approve(item);
          continue;
        }
        sdkOwed = true;
        const entry = interruptionEntry(run, item, info, restored._currentTurn, now());
        let pending = freshCheckpoint.pending.find(({ id }) => id === entry.id);
        while (pending?.decision?.kind === "approve") {
          const next = nextApprovalStage(pending, pending.decision.at);
          if (!next) break;
          const registered = freshCheckpoint.pending.find(({ id }) => id === next.id);
          if (!registered) throw new Error("Next tool call approval is missing from checkpoint");
          pending = registered;
        }
        if (pending) {
          const rejection = hookRejection(pending);
          if (rejection) run.hookRejections.set(info.callId, rejection);
          applyDecisionToState(restored, item, pending);
        } else if (serializedArgumentBytes(entry.arguments) <= pendingArgumentsLimit(entry.kind)) added.push(entry);
        else restored.reject(item, { message: "arguments_too_large: pending arguments exceed the size limit" });
      }
      const pending = mergePending(freshCheckpoint.pending, added);
      const plan = await scanRecovery(store, record.submissionId, restored, existingRecords, pending, true, now(), sdkOwed,
        (result, agentName) => settleToolCall(run, result, agentName), executions);
      if (plan.degraded) {
        await degradeSubmission(store, freshRecord, plan.degraded);
        return undefined;
      }
      runtime.recovery = plan.actions;
      runtime.blocked = plan.blocked;
      const entries = mergePending(pending, plan.manual);
      const waiting = entries.some((entry) => entry.decision === null);
      const serialized = restored.toString();
      if (waiting || serialized !== freshCheckpoint.runState) {
        await updateCheckpoint(store, freshRecord, (current) => current?.phase === "resuming"
          ? { ...current, phase: waiting ? "waiting" : "resuming", pending: entries, runState: serialized }
          : undefined);
      }
      if (waiting) {
        await markInterruptedRecord(store, freshRecord);
        return undefined;
      }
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
          await prepareBudgetGate(run);
          result = await startStream(agent, restored, run);
          if (signal.aborted) {
            run.abort.abort();
            // The SDK closes its event stream on abort before it finishes draining started tools.
            await result.completed.catch(() => undefined);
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
    const existingRecords = await store.readToolRecords(record.submissionId);
    for (const toolRecord of existingRecords) {
      replay.set(toolRecord.callId, toolRecord);
    }
    const run = makeLiveRun(record);
    await prepareBudgetGate(run);
    const runtime: ToolRuntime = { replay, history: existingRecords };
    let agent: Agent;
    let result: StreamedRun;
    try {
      agent = buildAgent(run, store, runtime);
      const restored = await RunState.fromString(agent, serialized);
      restoreRunAgentState(run, restored.currentAgent?.name, existingRecords);
      const plan = await scanRecovery(store, record.submissionId, restored, existingRecords, [], false, now(), false,
        (result, agentName) => settleToolCall(run, result, agentName), await store.readToolExecutions(record.submissionId));
      if (plan.degraded) {
        await degradeSubmission(store, record, plan.degraded);
        return;
      }
      runtime.recovery = plan.actions;
      runtime.blocked = plan.blocked;
      for (const item of restored.getInterruptions()) {
        if (item.rawItem.type === "function_call" &&
          plan.actions.has(invocationFingerprint(item.agent.name, item.rawItem))) restored.approve(item);
      }
      await prepareBudgetGate(run);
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

  async function launchBudgetRetry(record: SubmissionRecord, conversationId: string, signal: AbortSignal): Promise<void> {
    if (signal.aborted || state !== "ready") return;
    const store = conversationStore(conversationId);
    await store.ensure();
    const fresh = (await store.findBySubmissionId(record.submissionId)) ?? record;
    if (isTerminalStatus(fresh.status) || signal.aborted || state !== "ready") return;
    const checkpoint = await readCheckpointCompat(store, fresh);
    if (!checkpoint?.budgetRetry) return;
    await updateCheckpoint(store, fresh, (current) =>
      current === undefined ? current : { ...current, budgetRetry: false, phase: "resuming" },
    );
    const run = makeLiveRun(fresh);
    run.recovered = true;
    live.set(fresh.submissionId, run);
    const session = createFileSession(store.sessionFile, conversationId);
    run.completion = (async () => {
      await runWithInput(run, session, await budgetResumeInput(session, fresh.prompt));
    })();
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
        // Ordinary waits stay parked; check config drift when their decisions resume the run.
        if (checkpoint?.phase === "waiting" && unresolvedPending(checkpoint).length
          && (checkpoint.configDigest !== checkpointDigestFor(record, config!)
            || !(await store.readToolExecutions(record.submissionId)).some(({ status }) => status === "started"))) {
          if (record.status === "running") await markInterruptedRecord(store, record);
          continue;
        }
      } catch (error) {
        await degradeSubmission(store, record, `${WAKE_RESTORE_FAILED_PREFIX}${messageOf(error)}`);
        continue;
      }
      if (record.status === "running") {
        if (checkpoint?.budgetRetry) {
          tasks.push(startResumeTask(
            ref.submissionId,
            async (signal) => {
              await launchBudgetRetry(record, ref.conversationId, signal);
            },
            false,
          ));
          continue;
        }
        if (!checkpoint || checkpoint.runState.trim() === "") {
          await degradeSubmission(store, record, WAKE_NO_STATE_REASON);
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
        if (checkpoint.phase === "ready_to_resume" || checkpoint.phase === "resuming" || checkpoint.phase === "waiting") {
          tasks.push(
            startResumeTask(
              ref.submissionId,
              async (signal) => {
                const claimed = await claimResumeForTask(
                  ref.submissionId,
                  ref.conversationId,
                  ["ready_to_resume", "resuming", "waiting"],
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
    if (pending.kind === "budget") {
      if (kind === "approve" || kind === "reject" || kind === "error") return;
      throw new BadRequestError("input kind does not match pending kind");
    }
    if (pending.kind === "approval" || pending.id.startsWith("tc_human:")) {
      if (request.kind === "approve") {
        if (Object.keys(request.payload).length !== 0) {
          throw new BadRequestError("arguments cannot be changed for a tool.call policy approval");
        }
        return;
      }
      if (kind === "reject" ||
          (request.kind === "error" && (pending.kind !== "approval" || request.payload.code === "expired"))) return;
      throw new BadRequestError("input kind does not match pending kind");
    }
    if (kind === "message") throw new BadRequestError("message input is not supported");
    if (kind === "custom") throw new BadRequestError("custom input is not supported");
    if (kind === "approve" || kind === "reject") {
      if (pending.kind !== "tool_approval" && pending.kind !== "tool_recovery") {
        throw new BadRequestError("input kind does not match pending kind");
      }
      if (pending.kind === "tool_recovery" && kind === "approve"
        && isPlainObject(request.payload) && Object.hasOwn(request.payload, "arguments")) {
        throw new BadRequestError("tool_recovery approval does not accept arguments");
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
        pending.kind !== "tool_recovery" &&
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
        if (request.kind === "result") {
          const checked = validateResultInputArtifacts(request.payload);
          if (checked.error !== undefined) throw new BadRequestError(checked.error);
        }
        const rawTarget = (request as { target?: unknown }).target;
        const target = typeof rawTarget === "string" && rawTarget !== "" ? rawTarget : undefined;
        const digest = inputDigest(target, request.kind, request.payload);
        if (options.beforeInputCommit) await options.beforeInputCommit(submissionId);
        let appliedBudget: { pendingId: string; message?: string } | undefined;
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
          let budgetResumeMessage: string | undefined;
          if (pending.kind === "budget") {
            if (appliedBudget?.pendingId === pending.id) {
              budgetResumeMessage = appliedBudget.message;
            } else {
              const gate = await gateForRecord(record);
              if (!gate) throw new BadRequestError("budget pending is not open");
              const payload = isPlainObject(request.payload) ? request.payload : {};
              const budgetDecision = request.kind === "approve"
                ? { kind: "approve" as const, arguments: isPlainObject(payload.arguments) ? payload.arguments as RunBudgetLimits : {} }
                : request.kind === "reject"
                  ? { kind: "reject" as const }
                  : { kind: "error" as const, code: typeof payload.code === "string" ? payload.code : "" };
              let resolution = await gate.resolvePending(pending.id, budgetDecision);
              if (!resolution) {
                const view = gate.view;
                const match = /^budget-(\d+)$/.exec(pending.id);
                const pendingGeneration = match === null ? undefined : Number(match[1]);
                let persisted: "approve" | "negative" | undefined;
                if (pendingGeneration !== undefined && view.pending?.id !== pending.id) {
                  if (view.generation > pendingGeneration) persisted = "approve";
                  else if (view.generation === pendingGeneration && view.pending === undefined) persisted = "negative";
                }
                if (persisted === undefined) throw new BadRequestError("invalid budget decision");
                const requested = request.kind === "approve" ? "approve" : "negative";
                if (requested !== persisted) {
                  throw new AdapterHttpError(409, "input conflicts with persisted budget decision");
                }
                if (request.kind === "approve") {
                  const current = isPlainObject(pending.arguments.current) ? pending.arguments.current : {};
                  const requestedArgs = isPlainObject(payload.arguments) ? payload.arguments : {};
                  const expected: RunBudgetLimits = {};
                  for (const key of ["maxTokens", "maxCostNanoUsd"] as const) {
                    const value = Object.hasOwn(requestedArgs, key) ? requestedArgs[key] : current[key];
                    if (typeof value === "number") expected[key] = value;
                  }
                  if (
                    view.limits.maxTokens !== expected.maxTokens
                    || view.limits.maxCostNanoUsd !== expected.maxCostNanoUsd
                  ) {
                    throw new AdapterHttpError(409, "input conflicts with persisted budget decision");
                  }
                  resolution = { pendingId: pending.id };
                } else {
                  const code = typeof payload.code === "string" ? payload.code : "";
                  resolution = {
                    pendingId: pending.id,
                    message: request.kind === "reject"
                      ? "Budget approval was rejected."
                      : code === "expired" ? "Budget approval expired." : "Budget approval failed.",
                  };
                }
              }
              appliedBudget = { pendingId: pending.id, message: resolution.message };
              budgetResumeMessage = resolution.message;
            }
          }
          if (pending.kind === "subagent_call" && pending.budgetReservation !== undefined) {
            const gate = await gateForRecord(record);
            if (gate) {
              const payload = isPlainObject(request.payload) ? request.payload : {};
              const settlement = isPlainObject(payload.budgetSettlement)
                ? payload.budgetSettlement as { chargedTokens?: number; chargedCostNanoUsd?: number }
                : undefined;
              try {
                await gate.settleChild(pending.id, settlement);
              } catch (error) {
                throw new BadRequestError(messageOf(error));
              }
            }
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
          const decided = current.pending.map((entry) =>
            entry.id === pending.id ? { ...entry, decision } : entry,
          );
          const nextApproval = request.kind === "approve" ? nextApprovalStage(pending, at) : undefined;
          const nextPending = nextApproval ? mergePending(decided, [nextApproval]) : decided;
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
          const budgetResumeField = pending.kind === "budget"
            ? { budgetResume: true }
            : current.budgetResume === true ? { budgetResume: false } : {};
          const next: RunCheckpoint = {
            ...current,
            phase: nextPhase,
            pending: nextPending,
            receipts: nextReceipts,
            ...budgetResumeField,
            ...(budgetResumeMessage === undefined ? {} : { budgetResumeMessage }),
          };
          const expected = current.version;
          const candidate: RunCheckpoint = {
            ...next,
            version: expected + 1,
            submissionId,
          };
          if (await store.compareAndSwapCheckpoint(submissionId, expected, candidate)) {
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
    syncToolAudit,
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
          modelSelection: true,
          ...(handoffDemo
            ? { handoff: "live+history" as const, agentIdentity: "live+history" as const }
            : {}),
          runUsage: "final",
          configRevision: configMode,
          submissionIdentity: true,
          artifacts: true,
          ...(toolAudit ? { toolAuditJournal: true } : {}),
          ...(pendingEnabled
            ? { approvals: "live+decisions" as const, subagentCalls: true, eventWaits: true }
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
      rawConfig?: unknown,
      identityFields: SubmissionIdentityFields = {},
      runBudget?: unknown,
      toolCallPolicy?: unknown,
      rawModel?: unknown,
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
        const workspace = readyWorkspace();
        const existingConversationId = await workspace.conversationFor(aggregateId);
        // Idempotent admission: the same (conversation, requestId) returns the original submission,
        // including after a process restart (the index lives in submissions.json).
        if (existingConversationId !== undefined) {
          const existing = await conversationStore(existingConversationId).findByRequestId(requestId);
          if (existing) return { submissionId: existing.submissionId, requestId };
        }
        // §7.6: validate only after requestId deduplication; a replay ignores `model` entirely.
        let requestedModel: ModelRef | undefined;
        if (rawModel !== undefined) {
          const checkedModel = validateModelRef(rawModel);
          if (checkedModel.error !== undefined) throw new BadRequestError(checkedModel.error);
          const candidate = checkedModel.model!;
          if (candidate.provider !== config!.provider || !config!.availableModels.includes(candidate.id)) {
            throw new BadRequestError(MODEL_SELECTION_ERROR_UNAVAILABLE);
          }
          requestedModel = candidate;
        }
        const effectiveModel = requestedModel ?? { provider: config!.provider, id: config!.model };
        if (toolCallPolicy !== undefined && !testHookAdmission) throw new BadRequestError(TOOL_CALL_POLICY_UNSUPPORTED);
        let hookPolicy: ReturnType<typeof parseToolCallPolicy>;
        try {
          hookPolicy = parseToolCallPolicy(toolCallPolicy);
        } catch (error) {
          throw new BadRequestError(messageOf(error));
        }
        const { config: configRef, error } = validateConfigRef(rawConfig);
        if (error !== undefined) {
          throw new BadRequestError(configMode === "verify" ? "invalid config" : error);
        }
        if (hookPolicy && !configRef) throw new BadRequestError("toolCallPolicy requires a verified config revision");
        let configBytesBase64: string | undefined;
        if (configMode === "verify" && configRef !== undefined) {
          if (!CONFIG_DIGEST.test(configRef.digest)) throw new BadRequestError("invalid config");
          try {
            configBytesBase64 = await loadConfigBytes(configDir, configRef.digest);
          } catch {
            throw new AdapterHttpError(409, "config mismatch");
          }
        }

        const checked = validateSubmissionIdentity(identityFields);
        if (checked.error !== undefined) throw new BadRequestError(checked.error);

        let pricingSnapshot: SubmissionRecord["pricingSnapshot"];
        if (env.VELA_RUN_BUDGET_PRICING === "1" && runBudget !== undefined) {
          const pricing = validateRunBudgetPricing(runBudget);
          const message = "budget pricing snapshot unavailable";
          if (pricing === undefined) throw new BadRequestError(message);
          const snapshot = await loadPricingSnapshot(pricing, {
            configDir: env.VELA_CONFIG_DIR || "/run/vela/config",
          });
          if (!snapshot.ok) throw new BadRequestError(message);
          pricingSnapshot = { ...pricing, bytesBase64: snapshot.bytes.toString("base64") };
        }
        let budgetConfig: RunBudgetConfig | undefined;
        let budgetSnapshot: string | undefined;
        if (testRunBudget && runBudget !== undefined) {
          try {
            budgetConfig = parseRunBudgetConfig(runBudget);
          } catch (error) {
            throw new BadRequestError(messageOf(error));
          }
          if (pricingSnapshot === undefined) {
            throw new BadRequestError("budget pricing snapshot unavailable");
          }
          const table = JSON.parse(
            Buffer.from(pricingSnapshot.bytesBase64, "base64").toString("utf8"),
          ) as PricingTable;
          const ref: PricingRef = { version: pricingSnapshot.version, digest: pricingSnapshot.digest };
          let captured = "";
          await OpenAIAgentsRunBudget.admit(budgetConfig, { ref, table }, async (snapshot) => {
            captured = snapshot;
          });
          budgetSnapshot = captured;
        }

        // For a new aggregate, the filesystem-safe aggregate id doubles as the conversation id.
        const conversationId = existingConversationId ?? aggregateId;
        if (existingConversationId === undefined) await workspace.resolveConversation(aggregateId, conversationId);
        const store = conversationStore(conversationId);
        await store.ensure();
        const submissionId = await workspace.allocateSubmission(conversationId);
        const toolPolicy = configBytesBase64 === undefined ? undefined :
          pinToolPolicy(configBytesBase64, config!.approvalTools);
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
          ...(configBytesBase64 === undefined ? {} : {
            configBytesBase64, configApplicationVersion: CONFIG_APPLICATION_VERSION,
          }),
          ...(toolPolicy === undefined ? {} : { toolPolicy }),
          ...(hookPolicy === undefined ? {} : { toolCallPolicy: hookPolicy }),
          ...checked.identity,
          ...(pricingSnapshot === undefined ? {} : { pricingSnapshot }),
          ...(budgetConfig === undefined || pricingSnapshot === undefined ? {} : {
            runBudget: {
              ...budgetConfig,
              version: pricingSnapshot.version,
              digest: pricingSnapshot.digest,
            },
          }),
          ...(budgetSnapshot === undefined ? {} : { budgetSnapshot }),
          model: effectiveModel.id,
          modelRef: effectiveModel,
          api: config!.api,
          createdAt: now(),
          updatedAt: now(),
        };
        await store.upsertSubmission(record);
        if (toolPolicy && "invalid" in toolPolicy) {
          console.warn(JSON.stringify({ event: "invalid_tool_policy", submissionId, revisionId: configRef?.revisionId }));
        }
        if (durablePendingActive()) activeSubmissions.set(submissionId, conversationId);

        const run = makeLiveRun(record);
        live.set(submissionId, run);
        // Start the run without blocking admission; the model call may take a while.
        run.completion = executeRun(run).catch(() => undefined);
        return { submissionId, requestId };
      });
    },

    async pricingTable(submissionId: number): Promise<PricingTable | undefined> {
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) return undefined;
      const record = await conversationStore(conversationId).findBySubmissionId(submissionId);
      const snapshot = record?.pricingSnapshot;
      if (snapshot === undefined) return undefined;
      return JSON.parse(Buffer.from(snapshot.bytesBase64, "base64").toString("utf8")) as PricingTable;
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
      const {
        tenantId: _tenantId,
        agentId: _agentId,
        configBytesBase64: _configBytesBase64,
        configApplicationVersion: _configApplicationVersion,
        toolPolicy: _toolPolicy,
        toolCallPolicy: _toolCallPolicy,
        pricingSnapshot: _pricingSnapshot,
        runBudget: _runBudget,
        budgetSnapshot: _budgetSnapshot,
        ...publicRecord
      } = record;
      const statusRecord: SubmissionStatus = publicRecord;
      statusRecord.modelRef = submissionModelRef(record, config?.provider ?? OPENAI_HARNESS);
      statusRecord.artifacts = await publishedArtifactRefs(store, submissionId);
      if (record.budgetSnapshot !== undefined) {
        try {
          const outer = JSON.parse(record.budgetSnapshot) as { budget?: string };
          const state = JSON.parse(outer.budget ?? "{}") as {
            charged?: { own?: { tokens?: string; cost?: string } };
            costCoverageIncomplete?: boolean;
          };
          const own = state.charged?.own ?? {};
          const charge: Record<string, number | boolean> = { chargedTokens: Number(own.tokens ?? 0) };
          if (state.costCoverageIncomplete === true) charge.costCoverageIncomplete = true;
          else charge.chargedCostNanoUsd = Number(own.cost ?? 0);
          statusRecord.budgetCharge = charge;
        } catch {
          /* ignore malformed private snapshot */
        }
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

    async artifactContent(
      submissionId: number,
      artifactId: string,
    ): Promise<OpenAIArtifactContent | undefined> {
      const conversationId = await readyWorkspace().conversationOfSubmission(submissionId);
      if (conversationId === undefined) return undefined;
      const store = conversationStore(conversationId);
      if (await store.findBySubmissionId(submissionId) === undefined) return undefined;
      return publishedArtifactContent(store, artifactStore!, submissionId, artifactId);
    },

    cleanupArtifacts,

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
      const tools = (await store.readToolRecords(submissionId)).map(progressToolFromRecord);
      if (unresolved.length > 0) {
        const pendingWire = unresolved.map(toWirePending);
        if (unresolved.some((entry) => entry.kind === "budget")) {
          const toolMap = new Map(tools.map((tool) => [tool.callId, tool]));
          const initial: ProgressSnapshot = {
            seq: 1,
            submissionId,
            state: "interrupted",
            thinking: "",
            text: "",
            tools: [...toolMap.values()],
            pendingInputs: pendingWire,
            updatedAt: new Date(record.updatedAt).toISOString(),
          };
          return new PollingProgressFeed(initial, async () => {
            const fresh = (await store.findBySubmissionId(submissionId)) ?? record;
            if (isTerminalStatus(fresh.status)) {
              return {
                terminal: true,
                snapshot: {
                  seq: 2,
                  submissionId,
                  state: "waiting",
                  thinking: "",
                  text: fresh.answer ?? "",
                  tools: [],
                  ...(fresh.status === "unanswered" && fresh.error !== null ? { reason: fresh.error } : {}),
                  updatedAt: new Date(fresh.updatedAt).toISOString(),
                },
              };
            }
            const cp = await readCheckpointCompat(store, fresh);
            const entries = unresolvedPending(cp);
            const wire = entries.map(toWirePending);
            return {
              terminal: false,
              snapshot: {
                seq: 2,
                submissionId,
                state: submissionRunState(wire.length, []),
                thinking: "",
                text: "",
                tools: [],
                ...(wire.length === 0 ? {} : { pendingInputs: wire }),
                updatedAt: new Date(fresh.updatedAt).toISOString(),
              },
            };
          });
        }
        return new DurableProgressFeed(record, pendingWire, unresolved, "interrupted", tools);
      }
      return new DurableProgressFeed(record, [], [], "running", tools);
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
        startArtifactRetention();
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
      ...(this.record.status === "unanswered" && this.record.error !== null
        ? { reason: this.record.error }
        : {}),
      updatedAt: new Date(this.record.updatedAt).toISOString(),
    });
    listeners.onEnd();
  }

  async stop(): Promise<void> {
    /* nothing to detach */
  }
}

class PollingProgressFeed implements ProgressFeed {
  private stopped = false;
  private timer?: ReturnType<typeof setTimeout>;
  private lastSignature = "";
  private sequence = 0;

  constructor(
    private readonly initial: ProgressSnapshot,
    private readonly poll: () => Promise<{ snapshot: ProgressSnapshot; terminal: boolean }>,
  ) {}

  start(listeners: ProgressListeners): void {
    const { seq: initialSeq, ...initialRest } = this.initial;
    this.sequence = initialSeq;
    this.lastSignature = JSON.stringify(initialRest);
    listeners.onSnapshot(this.initial);
    const tick = async () => {
      if (this.stopped) return;
      try {
        const { snapshot, terminal } = await this.poll();
        if (this.stopped) return;
        const { seq: _seq, ...rest } = snapshot;
        const signature = JSON.stringify(rest);
        if (signature !== this.lastSignature) {
          this.lastSignature = signature;
          this.sequence += 1;
          listeners.onSnapshot({ ...snapshot, seq: this.sequence });
        }
        if (terminal) {
          this.stopped = true;
          listeners.onEnd();
          return;
        }
      } catch {
        /* keep polling until stopped */
      }
      if (!this.stopped) this.timer = setTimeout(() => void tick(), 25);
    };
    this.timer = setTimeout(() => void tick(), 25);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer !== undefined) clearTimeout(this.timer);
  }
}

class DurableProgressFeed implements ProgressFeed {
  constructor(
    private readonly record: SubmissionRecord,
    private readonly pendingInputs: PendingInput[],
    private readonly pendingEntries: PendingEntry[],
    private readonly state: ProgressSnapshot["state"] = "interrupted",
    private readonly history: readonly ProgressTool[] = [],
  ) {}

  start(listeners: ProgressListeners): void {
    const tools = new Map(this.history.map((tool) => [tool.callId, tool]));
    for (const entry of this.pendingEntries) {
      const callId = entry.callId ?? entry.id;
      tools.set(callId, {
        callId,
        name: entry.name,
        status: "interrupted",
        arguments: entry.arguments,
      });
    }
    listeners.onSnapshot({
      seq: 1,
      submissionId: this.record.submissionId,
      state: this.state,
      thinking: "",
      text: "",
      tools: [...tools.values()],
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
