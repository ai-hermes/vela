/**
 * Runtime Protocol v1 — the neutral, harness-agnostic wire contract this runtime exposes to a
 * control plane. Nothing in this module may reference a pi-durable internal type (no `TaskId`, no
 * `pi.live` document kind, no `NestedCallDoc`): the same shapes are what a future third-party
 * harness (for example an OpenAI Agents SDK adapter) would implement. The prose contract lives in
 * `docs/runtime-protocol.md`.
 */

import { validatePricingRef, type PricingRef } from "./run-budget-pricing.js";

export const PROTOCOL_VERSION = "2";

/**
 * The version a producer reports once it serves any v2 endpoint (`docs/runtime-protocol-v2.md`).
 * The value is informational; consumers gate on `features`.
 */
export const PROTOCOL_VERSION_V2 = "2";

/** Default harness label. A future adapter reports its own harness id instead. */
export const PROTOCOL_HARNESS = "pi-durable";

/** Strict JSON, duplicated here so the protocol does not depend on a harness JSON type. */
export type ProtocolJson =
  | null
  | boolean
  | number
  | string
  | ProtocolJson[]
  | { [key: string]: ProtocolJson };

export type ProtocolObject = { [key: string]: ProtocolJson };

/**
 * A capability is a boolean, or one of the enum strings. `"live"` means only the streaming
 * `progress` channel carries it; `"history"` only the retained tool records; `"live+history"`
 * both; `"path-only"` a spill file path on the history channel; `"none"` absent.
 */
export type CapabilityValue =
  | boolean
  | "live"
  | "history"
  | "live+history"
  | "path-only"
  | "none";

export interface CapabilitiesFeatures {
  toolCallArguments: CapabilityValue;
  toolCallDetails: CapabilityValue;
  toolCallOutput: CapabilityValue;
  nestedToolCalls: CapabilityValue;
  toolCallHistory: CapabilityValue;
  toolCallPagination: CapabilityValue;
  toolCallFullOutput: CapabilityValue;
  thinking: CapabilityValue;
  images: CapabilityValue;
  usage: CapabilityValue;
  /** v1: `false`/`true`. v2 (§3.3) adds `"cooperative"` and `"abort"`. */
  cancel: CapabilityValue | CancelCapability;
  /** v2 (§4.7): with any suspension capability declared, suspended runs must survive sleep. */
  suspend: CapabilityValue;
  durableResume: CapabilityValue;
  // v2 RC (§8/§9) additions. All optional: absent means unsupported, consumers degrade.
  approvals?: false | "live" | "live+decisions";
  subagentCalls?: boolean;
  eventWaits?: boolean;
  inputInjection?: false | "steer" | "followUp" | "steer+followUp";
  handoff?: false | "live" | "history" | "live+history";
  agentIdentity?: false | "live" | "history" | "live+history";
  runUsage?: false | "final" | "live+final";
  artifacts?: boolean;
  configRevision?: false | "echo" | "verify";
  submissionIdentity?: boolean;
  toolAuditJournal?: boolean;
  /** v2 §7.6: per-submission `model` selection is implemented and verified. */
  modelSelection?: boolean;
}

/** v2 §3.3: `cooperative` = accepted and best-effort; `abort` = model call is guaranteed interrupted. */
export type CancelCapability = "cooperative" | "abort";

export interface Capabilities {
  protocolVersion: string;
  harness: string;
  features: CapabilitiesFeatures;
}

/**
 * Name the harness seam (`harness/adapter.ts`) uses for a produced capability document.
 * Identical to {@link Capabilities}; the alias keeps the adapter import self-describing.
 */
export type ProtocolCapabilities = Capabilities;

/** Default aggregate for a request that does not name one. */
export const DEFAULT_AGGREGATE_ID = "default";
const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

/** A DNS-1123 label (1–63 chars); the neutral aggregate identity the envelope validates. */
export function isValidAggregateId(value: unknown): value is string {
  return typeof value === "string" && AGGREGATE_ID_PATTERN.test(value);
}

/**
 * Pi's frozen v1 feature set plus optional v2 capabilities measured in the default configuration.
 * Consumers ignore unknown features so additive changes stay compatible.
 */
export const CAPABILITIES_FEATURES: CapabilitiesFeatures = {
  toolCallArguments: "live+history",
  toolCallDetails: "live+history",
  toolCallOutput: "live+history",
  nestedToolCalls: true,
  toolCallHistory: true,
  toolCallPagination: true,
  toolCallFullOutput: "path-only",
  thinking: true,
  images: true,
  usage: true,
  cancel: "cooperative",
  suspend: true,
  durableResume: true,
  runUsage: "final",
  configRevision: "echo",
  submissionIdentity: true,
};

export interface BuildCapabilitiesOptions {
  /** Set true only for an adapter running with durable pending enabled (TCK groups 3–6). */
  durablePending?: boolean;
  /**
   * v2 §4.1–4.3 / `docs/agent-artifacts.md` §4: the adapter implements `publish_artifact`, the
   * `GET` artifacts list and the content endpoint. Declaring it without all three is a lie.
   */
  artifacts?: boolean;
  /** v2 §7.6: declare only after per-submission model selection is implemented and verified. */
  modelSelection?: boolean;
}

export function buildCapabilities(
  harness: string = PROTOCOL_HARNESS,
  options: BuildCapabilitiesOptions = {},
): Capabilities {
  const features: CapabilitiesFeatures = { ...CAPABILITIES_FEATURES };
  if (options.durablePending === true) {
    // v2 §4/§6 durable pending capabilities, measured by TCK groups 3–6. Default-off producers omit
    // them so consumers degrade instead of assuming HITL/subagent/event waits or message injection
    // are available.
    features.approvals = "live+decisions";
    features.subagentCalls = true;
    features.eventWaits = true;
    features.inputInjection = "steer+followUp";
  }
  if (options.artifacts === true) {
    // D3a: measured `publish_artifact` + `GET` artifacts + content route (§4.1–4.3).
    features.artifacts = true;
  }
  if (options.modelSelection === true) {
    // v2 §7.6: validated, persisted and honored per submission (including recovery).
    features.modelSelection = true;
  }
  return {
    protocolVersion: PROTOCOL_VERSION,
    harness,
    features,
  };
}

/** v2 §5 adds `"handoff"`; v1 producers only emit `"model"` / `"nested"`. */
export type ToolCallKind = "model" | "nested" | "handoff";

export type ToolCallStatus =
  | "pending"
  | "running"
  | "sleeping"
  | "waiting"
  | "done"
  | "error"
  | "blocked"
  | "interrupted"
  | "aborted"
  | "unavailable";

export interface ToolCallDiagnostic {
  severity: "info" | "warn" | "error";
  message: string;
  code?: string;
}

/**
 * One model-visible output item. v1 only pins the `text` variant; any other shape (an image in
 * particular) is passed through as an opaque tagged object and must not be inspected by a control
 * plane beyond its `type`.
 */
export interface ToolCallContentText {
  type: "text";
  text: string;
}

export interface ToolCallContentOther {
  type: string;
  [key: string]: ProtocolJson;
}

export type ToolCallContent = ToolCallContentText | ToolCallContentOther;

/**
 * The retained record of one tool call. Optional fields are present only when the harness can fill
 * them; `truncated` and `originalBytes` describe any field the runtime bounded to its budget.
 * `adapter` is reserved for a future adapter extension and is opaque to a control plane.
 */
export interface ToolCallRecord {
  callId: string;
  name: string;
  kind: ToolCallKind;
  parentCallId: string | null;
  status: ToolCallStatus;
  isError: boolean;
  /** A single, bounded line, or `null`. */
  error: string | null;
  arguments: ProtocolObject;
  output: ToolCallContent[];
  details?: ProtocolJson;
  structuredOutput?: ProtocolJson;
  diagnostics: ToolCallDiagnostic[];
  usage?: ProtocolObject;
  startedAt: number;
  endedAt: number | null;
  durationMs: number | null;
  truncated: boolean;
  originalBytes?: number;
  adapter?: { harness: string; ref?: ProtocolObject };
  /** v2 §5: which in-submission agent produced this call (present when `features.agentIdentity`). */
  agent?: AgentIdentity;
}

export interface ToolCallPage {
  tools: ToolCallRecord[];
  /** Opaque continuation; `null` means the scan finished. */
  nextCursor: string | null;
}

// ---------------------------------------------------------------------------------------------
// Runtime Protocol v2 (RC) wire types — `docs/runtime-protocol-v2.md`.
//
// Type-only contract plus fixed bounds/tool schemas. No endpoint serves these yet; producers opt in
// per capability (§8). Everything here is additive to v1.
// ---------------------------------------------------------------------------------------------

/** §3.1 `POST /submissions/:id/cancel` request body (empty body is equivalent to `{}`). */
export interface CancelRequest {
  /** ≤ {@link CANCEL_REASON_MAX_CHARS} chars. */
  reason?: string;
}

/**
 * §3.1 neutral cancel outcome. `settled`: the submission was already terminal (HTTP `200`);
 * `aborted` / `already_placed`: accepted (HTTP `202`). Unknown submissions are `404`, not a state.
 * The terminal view is always `status:"unanswered"` + `reason:"aborted"` (decision D1).
 */
export type CancelState = "aborted" | "settled" | "already_placed";

export interface CancelResponse {
  submissionId: number;
  cancel: { state: CancelState };
}

/** §4.1 vocabulary; unknown kinds from a newer producer must be handled as `custom`. */
export type PendingInputKind = "approval" | "tool_approval" | "tool_recovery" | "clarification" | "subagent_call" | "event" | "custom" | "budget";

/** §4.1 one durable, unresolved request for external input. */
export interface PendingInput {
  /** Stable and unique within the submission; the `/input` `target`. */
  id: string;
  kind: PendingInputKind;
  /** Related `ToolCallRecord.callId`, or `null`. */
  callId: string | null;
  name: string;
  /** Kind-specific intent, bounded to {@link PENDING_ARGUMENTS_MAX_BYTES}. */
  arguments: ProtocolObject;
  /** Display text, ≤ {@link PENDING_SUMMARY_MAX_CHARS} chars. */
  summary?: string | null;
  createdAt: number;
  /** Epoch ms hint; the control plane uses the earlier of this and its own TTL (§4.2). */
  expiresAt: number | null;
  /** §7.4 optional subtree reservation metadata on a pending input. */
  budgetReservation?: ProtocolObject;
}

/** §4.2 `/input` kinds. */
export type InputKind = "approve" | "reject" | "message" | "result" | "error" | "custom";

/** §6 queueing mode for `kind:"message"`. */
export type InputMessageMode = "steer" | "followUp" | "reject";

export interface ApproveInputPayload {
  /** Edited arguments; adapters that cannot apply edits answer `400`. */
  arguments?: ProtocolObject;
}

export interface RejectInputPayload {
  reason?: string;
}

export interface MessageInputPayload {
  text: string;
  mode?: InputMessageMode;
}

export interface BudgetSettlement {
  chargedTokens?: number;
  chargedCostNanoUsd?: number;
}

export interface ResultInputPayload {
  output: ProtocolJson;
  usage?: RunUsage[];
  artifacts?: ArtifactRef[];
  budgetSettlement?: BudgetSettlement;
}

/** Well-known `error` codes (§4.2, §4.5, §4.6); the set is open. */
export type InputErrorCode =
  | "expired"
  | "forbidden"
  | "cycle"
  | "budget_exceeded"
  | "cancelled"
  | "unsupported"
  | (string & {});

export interface ErrorInputPayload {
  code: InputErrorCode;
  message: string;
}

interface InputRequestBase {
  /** Required, ≤ {@link IDEMPOTENCY_KEY_MAX_CHARS} chars; dedupes per submission. */
  idempotencyKey: string;
}

/** §4.2 `POST /submissions/:id/input` request body. */
export type InputRequest =
  | (InputRequestBase & { kind: "approve"; target: string; payload: ApproveInputPayload })
  | (InputRequestBase & { kind: "reject"; target: string; payload: RejectInputPayload })
  | (InputRequestBase & { kind: "message"; target?: string; payload: MessageInputPayload })
  | (InputRequestBase & { kind: "result"; target: string; payload: ResultInputPayload })
  | (InputRequestBase & { kind: "error"; target: string; payload: ErrorInputPayload })
  | (InputRequestBase & { kind: "custom"; target: string; payload: ProtocolJson });

/** §4.2 `202` response. */
export interface InputResponse {
  /** The addressed submission id (always echoed for compatibility). */
  submissionId: number;
  inputId: string;
  accepted: true;
  /**
   * Additive §6 field: pi-durable submission admitted for a `kind:"message"` injection when it
   * gets its own trackable run/submission (busy `followUp`, idle new run). Omitted when the
   * message merges into the addressed active run (busy `steer`) or for non-message inputs.
   */
  createdSubmissionId?: number;
}

/** §7.1 per-model token usage of this submission only (sub-calls excluded). */
export interface RunUsage {
  model: string;
  inputTokens: number;
  outputTokens: number;
  /** Omit when unknown; never report `0` as a stand-in. */
  cachedInputTokens?: number;
  reasoningTokens?: number;
  requests?: number;
}

/** §7.2 reference to an artifact; content never travels in the protocol. */
export interface ArtifactRef {
  uri: string;
  mediaType?: string;
  name?: string;
  size?: number;
  digest?: string;
}

/** §7.3 configuration revision reference (`POST /submissions` body, echoed on status). */
export interface ConfigRef {
  revisionId: string;
  digest: string;
}

/** §7.3 bounds for the two reference fields; generous for digests while rejecting abuse. */
export const CONFIG_REF_FIELD_MAX_CHARS = 256;

/** §7.6 concrete provider/model reference. Compared by exact string match. */
export type ModelRef = {
  provider: string;
  id: string;
};

/** §7.6 per-field UTF-8 byte cap for `ModelRef.provider` and `ModelRef.id`. */
export const MODEL_REF_FIELD_MAX_BYTES = 128;
/** §7.6 fixed error strings on new admission. */
export const MODEL_SELECTION_ERROR_INVALID = "invalid model";
export const MODEL_SELECTION_ERROR_UNAVAILABLE = "model not available";

/**
 * Validate an optional §7.6 `model` wire value. Returns `{}` when absent, the normalized reference
 * when valid, or the fixed `invalid model` error on a new admission. Call only after requestId
 * deduplication so a replay ignores the field entirely.
 */
export function validateModelRef(value: unknown): { model?: ModelRef; error?: string } {
  if (value === undefined) return {};
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return { error: MODEL_SELECTION_ERROR_INVALID };
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record);
  if (keys.length !== 2 || !Object.hasOwn(record, "provider") || !Object.hasOwn(record, "id")) {
    return { error: MODEL_SELECTION_ERROR_INVALID };
  }
  for (const name of ["provider", "id"] as const) {
    const field = record[name];
    if (typeof field !== "string" || field.trim() === ""
      || Buffer.byteLength(field, "utf8") > MODEL_REF_FIELD_MAX_BYTES) {
      return { error: MODEL_SELECTION_ERROR_INVALID };
    }
  }
  return { model: { provider: record.provider as string, id: record.id as string } };
}

/**
 * Validate an optional §7.3 `config` value from a request body. Returns `{}` when absent, the
 * normalized reference when valid, or a 400-ready error message.
 */
export function validateConfigRef(value: unknown): { config?: ConfigRef; error?: string } {
  if (value === undefined) return {};
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return { error: "config must be an object" };
  }
  const record = value as Record<string, unknown>;
  for (const key of Object.keys(record)) {
    if (key !== "revisionId" && key !== "digest") {
      return { error: `Unknown config field: ${key}` };
    }
  }
  for (const name of ["revisionId", "digest"] as const) {
    const field = record[name];
    if (typeof field !== "string" || field.trim() === "") {
      return { error: `config.${name} must be a non-empty string` };
    }
    if (field.length > CONFIG_REF_FIELD_MAX_CHARS) {
      return { error: `config.${name} must be at most ${CONFIG_REF_FIELD_MAX_CHARS} characters` };
    }
  }
  return { config: { revisionId: record.revisionId as string, digest: record.digest as string } };
}

/** Raw §7.4 proposal field. Adapters may validate it after deduplication on new admission. */
export interface SubmissionRunBudgetFields {
  runBudget?: unknown;
}

/** Extract the §7.4 pricing reference for a new admission that carries runBudget. */
export function validateRunBudgetPricing(value: unknown): PricingRef | undefined {
  if (value === null || typeof value !== "object" || Array.isArray(value) ||
      !Object.hasOwn(value, "pricing")) return undefined;
  const { pricing } = value as Record<string, unknown>;
  if (!validatePricingRef(pricing)) return undefined;
  return { version: pricing.version, digest: pricing.digest };
}

/** Raw §7.5 request fields. Presence and types are checked only on new admission. */
export interface SubmissionIdentityFields {
  tenantId?: unknown;
  agentId?: unknown;
}

/** Validated §7.5 identity for a new admission. */
export type SubmissionIdentity = { tenantId: string; agentId: string };

/** Call after requestId deduplication so a retry can carry any identity values. */
export function validateSubmissionIdentity({ tenantId, agentId }: SubmissionIdentityFields):
  { identity?: SubmissionIdentity; error?: string } {
  if (tenantId === undefined && agentId === undefined) return {};
  if (tenantId === undefined || agentId === undefined) {
    return { error: "tenantId and agentId must be provided together" };
  }
  if (typeof tenantId !== "string" || !/\P{White_Space}/u.test(tenantId) || Buffer.byteLength(tenantId, "utf8") > 128) {
    return { error: "tenantId must be a non-blank string of at most 128 UTF-8 bytes" };
  }
  if (typeof agentId !== "string" ||
      !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(agentId)) {
    return { error: "agentId must be a UUID string" };
  }
  return { identity: { tenantId, agentId } };
}

/** §5 in-submission agent identity; `id` is the framework agent name (decision E1). */
export interface AgentIdentity {
  id: string;
  name: string;
  handoffFrom?: string | null;
  /** ≤ {@link PENDING_SUMMARY_MAX_CHARS} chars; a summary, never the full instructions. */
  instructionsSummary?: string | null;
}

/** v2 §4.1 live state carried by progress snapshots and non-terminal `GET` views. */
export type SubmissionRunState = "running" | "waiting" | "interrupted";

/** v2 additions to the `GET /submissions/:id` view (§9). */
export interface SubmissionV2Fields {
  /** Authoritative unresolved pending inputs (§4.1). */
  pendingInputs?: PendingInput[];
  /** §4.1/§9: present only for non-terminal submissions; omitted once terminal. */
  state?: SubmissionRunState;
  usage?: RunUsage[];
  artifacts?: ArtifactRef[];
  config?: ConfigRef;
  /** §7.6 effective model actually used for this submission (present when capability declared). */
  model?: ModelRef;
}

export const CANCEL_REASON_MAX_CHARS = 200;
export const IDEMPOTENCY_KEY_MAX_CHARS = 200;
/** §4.2 `/input` serialized `payload` UTF-8 byte cap; exceeding answers HTTP `413`. */
export const INPUT_PAYLOAD_MAX_BYTES = 256 * 1024;
/** Default §4.1 pending `arguments` UTF-8 byte cap (all kinds except `subagent_call`). */
export const PENDING_ARGUMENTS_MAX_BYTES = 8 * 1024;
/** §4.1/§6 Q6: `subagent_call` carries the 32768-char prompt, so its `arguments` cap is 64 KiB. */
export const PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES = 64 * 1024;
/** §4.1 bounded `arguments` byte cap for one pending kind (Q6). */
export function pendingArgumentsMaxBytes(kind: PendingInputKind): number {
  return kind === "subagent_call" ? PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES : PENDING_ARGUMENTS_MAX_BYTES;
}
export const PENDING_SUMMARY_MAX_CHARS = 512;
/** §5 bounded `agent.instructionsSummary` character cap (never the full instructions text). */
export const AGENT_INSTRUCTIONS_SUMMARY_MAX_CHARS = 512;
export const ARTIFACT_REF_MAX_BYTES = 2 * 1024;
export const ARTIFACTS_MAX_ITEMS = 64;
/** §4.2 default pending TTL owned by the control plane (decision F2). */
export const DEFAULT_PENDING_TTL_MS = 7 * 24 * 60 * 60 * 1000;

/**
 * §4.5 fixed tool name and parameter schema (decision G3). Adapters choose the model-facing
 * description but must not relax this schema.
 */
export const CALL_AGENT_TOOL_NAME = "call_agent";
export const CALL_AGENT_PARAMETERS = {
  type: "object",
  properties: {
    agent: { type: "string", maxLength: 64 },
    prompt: { type: "string", maxLength: 32768 },
    artifacts: {
      type: "array",
      maxItems: ARTIFACTS_MAX_ITEMS,
      items: { type: "object", required: ["uri"], properties: { uri: { type: "string" } } },
    },
  },
  required: ["agent", "prompt"],
  additionalProperties: false,
} as const;

/** §4.6 fixed tool name and parameter schema. */
export const WAIT_FOR_EVENT_TOOL_NAME = "wait_for_event";
export const WAIT_FOR_EVENT_PARAMETERS = {
  type: "object",
  oneOf: [
    {
      properties: { source: { const: "webhook" }, key: { type: "string", maxLength: 200 } },
      required: ["source", "key"],
      additionalProperties: false,
    },
    {
      properties: { source: { const: "timer" }, at: { type: "integer" } },
      required: ["source", "at"],
      additionalProperties: false,
    },
  ],
} as const;
