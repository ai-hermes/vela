/**
 * Durable pending-input checkpoint types and small pure helpers for the OpenAI Agents adapter
 * (`docs/runtime-durable-pending.md` §3).
 *
 * One checkpoint file per submission holds the serialized `RunState`, the pending registrations
 * and the `/input` receipts, so a decision and the phase transition that authorizes resume land in
 * one atomic write.
 */

import { createHash } from "node:crypto";
import {
  CALL_AGENT_TOOL_NAME,
  PENDING_ARGUMENTS_MAX_BYTES,
  WAIT_FOR_EVENT_TOOL_NAME,
  type InputKind,
  type PendingInput,
  type PendingInputKind,
  type ProtocolJson,
  type ProtocolObject,
} from "../../protocol.js";

export type CheckpointPhase = "waiting" | "ready_to_resume" | "resuming" | "closed";

export interface PendingDecision {
  kind: InputKind;
  payload: ProtocolJson;
  idempotencyKey: string;
  digest: string;
  at: number;
}

export interface PendingEntry {
  id: string;
  kind: PendingInputKind;
  callId: string | null;
  name: string;
  arguments: ProtocolObject;
  createdAt: number;
  expiresAt: number | null;
  summary?: string | null;
  nextApprovalStages?: ("tool_approval" | "subagent_call" | "event")[];
  budgetReservation?: ProtocolObject;
  decision: PendingDecision | null;
}

export function nextApprovalStage(entry: PendingEntry, at: number): PendingEntry | undefined {
  const [kind, ...remaining] = entry.nextApprovalStages ?? [];
  if (kind === undefined) return;
  const prefix = kind === "tool_approval" ? "tc_human:" : "pi_";
  return {
    ...entry, id: prefix + entry.id.slice(entry.id.indexOf(":") + 1), kind,
    createdAt: at, decision: null, nextApprovalStages: remaining,
  };
}

export interface ReceiptEntry {
  pendingId: string;
  kind: InputKind;
  idempotencyKey: string;
  digest: string;
  inputId: string;
  outcome: string;
  at: number;
}

/** On-disk checkpoint schema (`runs/<submissionId>.checkpoint.json`). */
export interface RunCheckpoint {
  version: number;
  phase: CheckpointPhase;
  submissionId: number;
  agentName: string;
  toolNames: string[];
  configDigest: string;
  runState: string;
  pending: PendingEntry[];
  receipts: Record<string, ReceiptEntry>;
  budgetRetry?: boolean;
  budgetRetryAttempts?: number;
  budgetResume?: boolean;
  budgetResumeMessage?: string;
}

/** §6 Q6: `subagent_call` arguments may carry a 32768-char prompt; other kinds stay at 8 KiB. */
export const PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES = 64 * 1024;

export function pendingArgumentsLimit(kind: PendingInputKind): number {
  return kind === "subagent_call" ? PENDING_SUBAGENT_ARGUMENTS_MAX_BYTES : PENDING_ARGUMENTS_MAX_BYTES;
}

export function serializedArgumentBytes(argumentsValue: ProtocolObject): number {
  return Buffer.byteLength(JSON.stringify(argumentsValue), "utf8");
}

/** Deterministic JSON (sorted object keys) used for the `/input` receipt digest. */
export function stableStringify(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return `[${value.map((item) => stableStringify(item)).join(",")}]`;
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record)
    .filter((key) => record[key] !== undefined)
    .sort();
  return `{${keys.map((key) => `${JSON.stringify(key)}:${stableStringify(record[key])}`).join(",")}}`;
}

/** §2.4 digest of `(target, kind, payload)`. */
export function inputDigest(target: string | undefined, kind: InputKind, payload: unknown): string {
  const canonical = stableStringify({ target: target ?? null, kind, payload });
  return `sha256:${createHash("sha256").update(canonical).digest("hex")}`;
}

export function toWirePending(entry: PendingEntry): PendingInput {
  return {
    id: entry.id,
    kind: entry.kind,
    callId: entry.callId,
    name: entry.name,
    arguments: entry.arguments,
    ...(entry.summary === undefined || entry.summary === null ? {} : { summary: entry.summary }),
    createdAt: entry.createdAt,
    expiresAt: entry.expiresAt,
    ...(entry.budgetReservation === undefined ? {} : { budgetReservation: entry.budgetReservation }),
  };
}

export function unresolvedPending(checkpoint: RunCheckpoint | undefined): PendingEntry[] {
  if (!checkpoint || checkpoint.phase === "closed") return [];
  return checkpoint.pending.filter((entry) => entry.decision === null);
}

export function pendingKindForTool(toolName: string): PendingInputKind {
  if (toolName === CALL_AGENT_TOOL_NAME) return "subagent_call";
  if (toolName === WAIT_FOR_EVENT_TOOL_NAME) return "event";
  return "tool_approval";
}

export function pendingIdForCall(callId: string): string {
  return `pi_${callId}`;
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function mergePending(existing: readonly PendingEntry[], additions: readonly PendingEntry[]): PendingEntry[] {
  const seen = new Set(existing.map((entry) => entry.id));
  const out = [...existing];
  for (const entry of additions) {
    if (seen.has(entry.id)) continue;
    seen.add(entry.id);
    out.push(entry);
  }
  return out;
}

export function sameStringList(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((value, index) => value === b[index]);
}
