import { pendingIdForCall, serializedArgumentBytes, stableStringify } from "./adapters/openai-agents/pending.js";
import {
  PENDING_ARGUMENTS_MAX_BYTES, type InputKind, type PendingInput, type ProtocolJson, type ProtocolObject,
} from "./protocol.js";

export type ToolCallPolicyInstruction =
  | { matchAll: true; selectors?: never }
  | { selectors: readonly string[]; matchAll?: never };

export interface GateCall {
  agentName: string;
  callId: string;
  name: string;
  /** Registration metadata. `name` is the provider-facing name. */
  canonicalName?: `mcp:${string}/${string}`;
  aliases?: readonly string[];
  arguments: ProtocolObject;
  /** Precomputed by S1 and the submission's revision/environment approval union. */
  staticDenied?: boolean;
  manualApprovalRequired?: boolean;
}

type Phase =
  | { kind: "policy" | "manual"; createdAt: number }
  | { kind: "ready" | "started"; override?: ProtocolObject }
  | { kind: "settled"; output: ProtocolJson; isError: boolean };

interface Entry {
  callIdentity: string;
  call: GateCall;
  policyMatched: boolean;
  phase: Phase;
}

export interface ToolCallGateSnapshot {
  version: 1;
  toolCallPolicy?: ToolCallPolicyInstruction;
  entries: Entry[];
}

type GateOutcome = { callId: string; callIdentity: string } & (
  | { kind: "pending"; pending: Omit<PendingInput, "kind"> & { kind: "approval" | "tool_approval" } }
  | { kind: "ready" | "started" }
  | { kind: "settled"; output: ProtocolJson; isError: boolean }
);

type PolicyDecision = "allow" | "deny" | "require_approval";
type ApprovalInput = { kind: "approve" | "reject" | "error"; payload: ProtocolJson };
type DecisionResult = { status: 202; outcome: GateOutcome } | { status: 400 | 409 };

const toolSegment = "[A-Za-z0-9][A-Za-z0-9_-]*";
const mcpServer = "[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?";
const selectorPattern = new RegExp(`^(?:${toolSegment}|mcp:${mcpServer}/(?:${toolSegment}|\\*))$`);

function isObject(value: unknown): value is ProtocolObject {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    && [Object.prototype, null].includes(Object.getPrototypeOf(value));
}

function validInstruction(instruction: unknown): boolean {
  if (!isObject(instruction) || Object.keys(instruction).length !== 1) return false;
  if (Object.hasOwn(instruction, "matchAll")) return instruction.matchAll === true;
  const { selectors } = instruction;
  return Object.hasOwn(instruction, "selectors") && Array.isArray(selectors)
    && selectors.length > 0 && selectors.length <= 64
    && new Set(selectors).size === selectors.length
    && Array.from(selectors).every((name) =>
      typeof name === "string" && Buffer.byteLength(name) <= 128 && selectorPattern.test(name));
}

function matches(instruction: ToolCallPolicyInstruction | undefined, call: GateCall): boolean {
  return instruction?.matchAll === true || (instruction?.selectors?.some((name) => {
    if (name.endsWith("/*")) return call.canonicalName?.startsWith(name.slice(0, -1)) ?? false;
    return name === call.name || name === call.canonicalName || (call.aliases?.includes(name) ?? false);
  }) ?? false);
}

function fingerprint(call: GateCall): string {
  return stableStringify([call.agentName, call.callId, call.name, call.arguments]);
}

function toolError(code: string, message: string): Phase {
  return { kind: "settled", isError: true, output: { error: { code, message } } };
}

function waiting(kind: "policy" | "manual", call: GateCall, createdAt: number): Phase {
  return serializedArgumentBytes(call.arguments) > PENDING_ARGUMENTS_MAX_BYTES
    ? toolError("arguments_too_large", "Tool arguments exceed the pending input size limit.")
    : { kind, createdAt };
}

function outcome(entry: Entry): GateOutcome {
  const { callIdentity, call: { callId, name, arguments: args }, phase } = entry;
  const identity = { callIdentity, callId };
  switch (phase.kind) {
    case "policy":
    case "manual":
      return {
        ...identity,
        kind: "pending",
        pending: {
          id: phase.kind === "policy" ? `policy_${callIdentity}` : pendingIdForCall(callIdentity),
          kind: phase.kind === "policy" ? "approval" : "tool_approval",
          callId, name, arguments: structuredClone(args), createdAt: phase.createdAt, expiresAt: null,
        },
      };
    case "ready":
    case "started":
      return { ...identity, kind: phase.kind };
    case "settled":
      return { ...identity, ...structuredClone(phase) };
  }
}

/**
 * Submission-scoped transitions. The adapter owns `/input` target validation, receipts, and
 * atomic checkpoint writes. Persist the snapshot before publishing a pending or using a permit.
 */
export class OpenAIToolCallGate {
  private readonly entries = new Map<string, Entry>();
  private readonly invocations = new Map<string, Entry>();
  private readonly toolCallPolicy?: ToolCallPolicyInstruction;

  constructor(toolCallPolicy?: ToolCallPolicyInstruction) {
    if (toolCallPolicy !== undefined && !validInstruction(toolCallPolicy)) {
      throw new TypeError("Invalid toolCallPolicy instruction");
    }
    this.toolCallPolicy = structuredClone(toolCallPolicy);
  }

  static restore(snapshot: ToolCallGateSnapshot): OpenAIToolCallGate {
    if (snapshot.version !== 1) throw new TypeError("Unsupported tool call gate snapshot");
    const gate = new OpenAIToolCallGate(snapshot.toolCallPolicy);
    for (const entry of structuredClone(snapshot.entries)) {
      gate.entries.set(entry.callIdentity, entry);
      gate.invocations.set(fingerprint(entry.call), entry);
    }
    return gate;
  }

  snapshot(): ToolCallGateSnapshot {
    return structuredClone({ version: 1, toolCallPolicy: this.toolCallPolicy, entries: [...this.entries.values()] });
  }

  register(call: GateCall, at: number): GateOutcome {
    if (!call.callId) throw new TypeError("Tool call ID is required");
    const key = fingerprint(call);
    const existing = this.invocations.get(key);
    if (existing) return outcome(existing);

    let callIdentity = call.callId;
    for (let suffix = 2; this.entries.has(callIdentity); suffix++) {
      callIdentity = `${call.callId}#${suffix}`;
    }
    const policyMatched = !call.staticDenied && matches(this.toolCallPolicy, call);
    let phase: Phase = { kind: "ready" };
    if (call.staticDenied) phase = toolError("tool_denied", "Tool call denied by policy.");
    else if (policyMatched) phase = waiting("policy", call, at);
    else if (call.manualApprovalRequired) phase = waiting("manual", call, at);
    const entry = { callIdentity, call: structuredClone(call), policyMatched, phase };
    this.entries.set(callIdentity, entry);
    this.invocations.set(key, entry);
    return outcome(entry);
  }

  /** Decode only the D8 hook resolution payloads. A producer must fail closed if it cannot convey its decision. */
  resolvePolicyInput(target: string, input: { kind: InputKind; payload: ProtocolJson }, at: number): DecisionResult {
    switch (input.kind) {
      case "approve":
        if (!isObject(input.payload) || Reflect.ownKeys(input.payload).length !== 0) return { status: 400 };
        return this.resolvePolicy(target, "allow", at);
      case "reject":
      case "error":
        return this.resolvePolicy(target, "deny", at);
      default:
        return { status: 400 };
    }
  }

  /** Apply an internal decision. The current `/input` contract has no encoding for `require_approval`. */
  resolvePolicy(target: string, decision: PolicyDecision, at: number): DecisionResult {
    const entry = target.startsWith("policy_") ? this.entries.get(target.slice("policy_".length)) : undefined;
    if (!entry || entry.phase.kind !== "policy") return { status: 409 };
    switch (decision) {
      case "deny":
        entry.phase = toolError("tool_denied", "Tool call denied by policy.");
        break;
      case "allow":
        entry.phase = entry.call.manualApprovalRequired
          ? waiting("manual", entry.call, at) : { kind: "ready" };
        break;
      case "require_approval":
        entry.phase = waiting("manual", entry.call, at);
        break;
      default:
        return { status: 400 };
    }
    return { status: 202, outcome: outcome(entry) };
  }

  resolveApproval(target: string, input: ApprovalInput): DecisionResult {
    const entry = target.startsWith("pi_") ? this.entries.get(target.slice("pi_".length)) : undefined;
    if (!entry || entry.phase.kind !== "manual") return { status: 409 };
    switch (input.kind) {
      case "approve": {
        const { payload } = input;
        if (!isObject(payload)) return { status: 400 };
        const keys = Reflect.ownKeys(payload);
        if (keys.length === 0) {
          entry.phase = { kind: "ready" };
          break;
        }
        const override = payload.arguments;
        if (entry.policyMatched || keys.length !== 1 || keys[0] !== "arguments" || !isObject(override)) {
          return { status: 400 };
        }
        entry.phase = { kind: "ready", override: structuredClone(override) };
        break;
      }
      case "reject":
        entry.phase = toolError("rejected", "Tool execution was not approved.");
        break;
      case "error":
        entry.phase = isObject(input.payload) && input.payload.code === "expired"
          ? toolError("expired", "Tool approval expired.")
          : toolError("error", "Tool approval failed.");
        break;
      default:
        return { status: 400 };
    }
    return { status: 202, outcome: outcome(entry) };
  }

  /** A restored started call goes through tool recovery without a second execution permit. */
  start(callIdentity: string): Pick<GateCall, "callId" | "name" | "arguments"> | undefined {
    const entry = this.entries.get(callIdentity);
    if (!entry || entry.phase.kind !== "ready") return;
    const { callId, name, arguments: args } = entry.call;
    const { override } = entry.phase;
    entry.phase = { ...entry.phase, kind: "started" };
    return { callId, name, arguments: structuredClone(override ?? args) };
  }

  settle(callIdentity: string, output: ProtocolJson, isError = false): GateOutcome {
    const entry = this.entries.get(callIdentity);
    if (!entry || (entry.phase.kind !== "started" && entry.phase.kind !== "settled")) {
      throw new Error("Tool call must be started before settlement");
    }
    if (entry.phase.kind === "started") entry.phase = { kind: "settled", output: structuredClone(output), isError };
    return outcome(entry);
  }
}
