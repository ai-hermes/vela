/**
 * Runtime Protocol v1 — the neutral, harness-agnostic wire contract this runtime exposes to a
 * control plane. Nothing in this module may reference a pi-durable internal type (no `TaskId`, no
 * `pi.live` document kind, no `NestedCallDoc`): the same shapes are what a future third-party
 * harness (for example an OpenAI Agents SDK adapter) would implement. The prose contract lives in
 * `docs/runtime-protocol.md`.
 */

export const PROTOCOL_VERSION = "1";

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
  cancel: CapabilityValue;
  suspend: CapabilityValue;
  durableResume: CapabilityValue;
}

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
 * The frozen v1 feature set. Do not add or remove fields without a protocol version bump: a
 * control plane keys its behaviour off these values, and unknown fields are ignored rather than
 * rejected so an additive change stays compatible.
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
  cancel: false,
  suspend: true,
  durableResume: true,
};

export function buildCapabilities(harness: string = PROTOCOL_HARNESS): Capabilities {
  return {
    protocolVersion: PROTOCOL_VERSION,
    harness,
    features: { ...CAPABILITIES_FEATURES },
  };
}

export type ToolCallKind = "model" | "nested";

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
}

export interface ToolCallPage {
  tools: ToolCallRecord[];
  /** Opaque continuation; `null` means the scan finished. */
  nextCursor: string | null;
}
