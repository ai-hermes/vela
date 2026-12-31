import { createHash } from "node:crypto";
import { HttpError } from "./harness/adapter.js";
import {
  isValidAggregateId,
  PENDING_ARGUMENTS_MAX_BYTES,
  type InputRequest,
  type PendingInput,
  type ProtocolObject,
} from "./protocol.js";

export type ToolCallPolicy = { readonly hookId: string; readonly generation: number } & (
  | { readonly selectors: readonly string[]; readonly matchAll?: never }
  | { readonly matchAll: true; readonly selectors?: never }
);

const HOOK_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TOOL_SEGMENT = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

function validSelector(value: unknown): value is string {
  if (typeof value !== "string" || Buffer.byteLength(value, "utf8") > 128) return false;
  if (!value.startsWith("mcp:")) return TOOL_SEGMENT.test(value);
  const [server, tool, ...rest] = value.slice(4).split("/");
  return rest.length === 0 && isValidAggregateId(server) &&
    (tool === "*" || (tool !== undefined && TOOL_SEGMENT.test(tool)));
}

/** Validate the optional D7/D13 pin at first admission, after submission receipt lookup. */
export function parseToolCallPolicy(value: unknown): ToolCallPolicy | undefined {
  if (value === undefined) return undefined;
  if (value === null || typeof value !== "object" ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw new HttpError(400, "toolCallPolicy must be an object");
  }
  if (Object.keys(value).some((key) => !["hookId", "generation", "selectors", "matchAll"].includes(key))) {
    throw new HttpError(400, "toolCallPolicy contains an unknown field");
  }
  const { hookId, generation, matchAll, selectors } = value as Record<string, unknown>;
  if (!Object.hasOwn(value, "hookId") || typeof hookId !== "string" || !HOOK_ID.test(hookId)) {
    throw new HttpError(400, "toolCallPolicy.hookId must be a UUID");
  }
  if (!Object.hasOwn(value, "generation") || typeof generation !== "number" ||
      !Number.isSafeInteger(generation) || generation < 1) {
    throw new HttpError(400, "toolCallPolicy.generation must be a positive safe integer");
  }
  if (Object.hasOwn(value, "matchAll") && matchAll === true && !Object.hasOwn(value, "selectors")) {
    return Object.freeze({ hookId, generation, matchAll: true as const });
  }
  if (Object.hasOwn(value, "selectors") && !Object.hasOwn(value, "matchAll") &&
      Array.isArray(selectors) && selectors.length > 0 && selectors.length <= 64) {
    const entries: unknown[] = [...selectors];
    if (entries.every(validSelector) && new Set(entries).size === entries.length) {
      return Object.freeze({ hookId, generation, selectors: Object.freeze(entries) });
    }
  }
  throw new HttpError(400, "toolCallPolicy requires matchAll: true or 1 to 64 unique valid selectors");
}

export interface RegisteredToolCall {
  readonly callId: string;
  /** Unique for a logical call within this submission, including reused provider call IDs. */
  readonly callIdentity: string;
  /** Provider name from the tool registry. */
  readonly toolName: string;
  readonly canonicalName: string;
  readonly arguments: ProtocolObject;
}

export function matchesToolCallPolicy(
  policy: ToolCallPolicy | undefined,
  call: Pick<RegisteredToolCall, "toolName" | "canonicalName">,
): boolean {
  if (policy === undefined) return false;
  if (policy.matchAll) return true;
  return policy.selectors.some((selector) =>
    selector === call.toolName || selector === call.canonicalName ||
    (selector.endsWith("/*") && call.canonicalName.startsWith(selector.slice(0, -1)))
  );
}

type GateKind = "approval" | "tool_approval";
export type ToolCallPendingInput = Omit<PendingInput, "kind" | "callId"> & { kind: GateKind; callId: string };

export type ToolCallGateDecision =
  | { kind: "pending"; pending: ToolCallPendingInput }
  | { kind: "allow"; arguments: ProtocolObject }
  | { kind: "deny"; result: { error: { code: string; message: string } } };

interface CallGate {
  readonly call: RegisteredToolCall;
  readonly hookRequired: boolean;
  readonly humanRequired: boolean;
  readonly decision: ToolCallGateDecision;
}

interface GateReceipt {
  readonly target: string;
  readonly pendingKind: GateKind;
  readonly digest: string;
  readonly inputId: string;
}

/** Store the transition and its receipt together in the adapter's submission checkpoint. */
export interface ToolCallGateSnapshot {
  readonly policy?: ToolCallPolicy;
  readonly calls: Readonly<Record<string, CallGate>>;
  readonly receipts: Readonly<Record<string, GateReceipt>>;
}

export function createToolCallGateSnapshot(policy?: ToolCallPolicy): ToolCallGateSnapshot {
  return { ...(policy === undefined ? {} : { policy }), calls: {}, receipts: {} };
}

/** v2 §7.3.3 inheritance retains the pin and opens a new submission's receipt namespace. */
export function inheritToolCallGateSnapshot(parent: ToolCallGateSnapshot): ToolCallGateSnapshot {
  return createToolCallGateSnapshot(parent.policy);
}

const HOOK_PREFIX = "tc_hook:";
const HUMAN_PREFIX = "tc_human:";

function own<T>(entries: Readonly<Record<string, T>>, key: string): T | undefined {
  return Object.hasOwn(entries, key) ? entries[key] : undefined;
}

function pendingFor(call: RegisteredToolCall, kind: GateKind, now: number): ToolCallGateDecision {
  const prefix = kind === "approval" ? HOOK_PREFIX : HUMAN_PREFIX;
  return {
    kind: "pending",
    pending: {
      id: prefix + call.callIdentity, kind, callId: call.callId, name: call.toolName,
      arguments: call.arguments, createdAt: now, expiresAt: null,
    },
  };
}

function deny(code: string, message: string): ToolCallGateDecision {
  return { kind: "deny", result: { error: { code, message } } };
}

export function startToolCallGate(
  snapshot: ToolCallGateSnapshot,
  call: RegisteredToolCall,
  approvalTools: ReadonlySet<string>,
  now: number,
): { snapshot: ToolCallGateSnapshot; decision: ToolCallGateDecision } {
  const existing = own(snapshot.calls, call.callIdentity);
  if (existing) return { snapshot, decision: existing.decision };

  const hookRequired = matchesToolCallPolicy(snapshot.policy, call);
  const humanRequired = approvalTools.has(call.toolName) || approvalTools.has(call.canonicalName);
  if (!hookRequired && !humanRequired) return { snapshot, decision: { kind: "allow", arguments: call.arguments } };

  const savedCall = { ...call, arguments: structuredClone(call.arguments) };
  const decision = Buffer.byteLength(JSON.stringify(savedCall.arguments), "utf8") > PENDING_ARGUMENTS_MAX_BYTES
    ? deny("arguments_too_large", "Tool arguments exceed 8 KiB.")
    : pendingFor(savedCall, hookRequired ? "approval" : "tool_approval", now);
  return {
    snapshot: {
      ...snapshot,
      calls: { ...snapshot.calls, [call.callIdentity]: { call: savedCall, hookRequired, humanRequired, decision } },
    },
    decision,
  };
}

export function toolCallPendingInputs(snapshot: ToolCallGateSnapshot): ToolCallPendingInput[] {
  return Object.values(snapshot.calls).flatMap(({ decision }) =>
    decision.kind === "pending" ? [decision.pending] : []
  );
}

function inputDigest(request: InputRequest): string {
  const canonical = JSON.stringify([request.target, request.kind, request.payload], (_, value: unknown) => {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
    const record = value as Record<string, unknown>;
    return Object.fromEntries(Object.keys(record).sort().map((key) => [key, record[key]]));
  });
  return createHash("sha256").update(canonical).digest("hex");
}

type GateInput = Extract<InputRequest, { kind: "approve" | "reject" | "error" }>;

function validateDecisionKind(kind: GateKind, request: InputRequest): asserts request is GateInput {
  if (request.kind === "approve" || request.kind === "reject") return;
  if (request.kind === "error" && (kind === "tool_approval" || request.payload.code === "expired")) return;
  throw new HttpError(400, `input kind ${request.kind} does not match pending kind ${kind}`);
}

function applyInput(gate: CallGate, kind: GateKind, request: GateInput, now: number): ToolCallGateDecision {
  switch (request.kind) {
    case "approve": {
      if (gate.hookRequired && Object.keys(request.payload).length !== 0) {
        throw new HttpError(400, "arguments cannot be changed for a tool.call policy approval");
      }
      if (kind === "approval" && gate.humanRequired) return pendingFor(gate.call, "tool_approval", now);
      const args = request.payload.arguments;
      return { kind: "allow", arguments: args === undefined ? gate.call.arguments : structuredClone(args) };
    }
    case "reject":
      if (kind === "tool_approval") {
        return deny("approval_rejected", request.payload.reason || "Tool execution was not approved.");
      }
      switch (request.payload.reason) {
        case "policy_unavailable": return deny("tool_denied", "Tool call policy is unavailable.");
        case "policy_timeout": return deny("tool_denied", "Tool call policy approval expired.");
        default: return deny("tool_denied", "Tool call denied by policy.");
      }
    case "error":
      if (kind === "tool_approval") return deny(request.payload.code, request.payload.message);
      return deny("tool_denied", "Tool call policy approval expired.");
  }
}

/** Resolve a v2 input whose wire payload has already been validated by the HTTP envelope. */
export function resolveToolCallGate(
  snapshot: ToolCallGateSnapshot,
  request: InputRequest,
  now: number,
): { snapshot: ToolCallGateSnapshot; inputId: string } {
  const prior = own(snapshot.receipts, request.idempotencyKey);
  const digest = inputDigest(request);
  if (prior) {
    if (prior.digest !== digest) throw new HttpError(409, "idempotency key conflict");
    return { snapshot, inputId: prior.inputId };
  }

  const target = request.target;
  const identity = target?.slice(target.indexOf(":") + 1);
  const gate = identity === undefined ? undefined : own(snapshot.calls, identity);
  if (!gate || gate.decision.kind !== "pending" || gate.decision.pending.id !== target) {
    const resolved = Object.values(snapshot.receipts).find((receipt) => receipt.target === target);
    if (!resolved) throw new HttpError(404, "pending input not found");
    validateDecisionKind(resolved.pendingKind, request);
    throw new HttpError(409, "input already resolved");
  }

  const pending = gate.decision.pending;
  validateDecisionKind(pending.kind, request);
  const decision = applyInput(gate, pending.kind, request, now);
  const inputId = "in_" + pending.id;
  return {
    snapshot: {
      ...snapshot,
      calls: { ...snapshot.calls, [gate.call.callIdentity]: { ...gate, decision } },
      receipts: {
        ...snapshot.receipts, [request.idempotencyKey]: { target: pending.id, pendingKind: pending.kind, digest, inputId },
      },
    },
    inputId,
  };
}
