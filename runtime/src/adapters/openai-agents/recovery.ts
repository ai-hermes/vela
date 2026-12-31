import { createHash } from "node:crypto";
import { UserError, type Agent, type AgentInputItem, type FunctionCallItem, type RunState } from "@openai/agents";
import { boundToolCallRecord } from "../../tool-audit.js";
import type { ProtocolObject, ToolCallRecord } from "../../protocol.js";
import { PUBLISH_ARTIFACT_TOOL_NAME } from "./artifacts.js";
import { pendingArgumentsLimit, serializedArgumentBytes, stableStringify, type PendingEntry } from "./pending.js";
import type { SessionStore, ToolExecutionRecord } from "./storage.js";
import type { CapturedToolCall } from "./types.js";

type Started = Extract<ToolExecutionRecord, { status: "started" }>;
type RetryCounter = "automaticReruns" | "recoveryAttempts";
type RecoveryError = { code: string; message: string };
export type RecoveryAction = { execution: Started; next: RetryCounter | RecoveryError };

export function invocationFingerprint(agent: string, call: Pick<FunctionCallItem, "callId" | "name" | "arguments">): string {
  return JSON.stringify([agent, call.callId, call.name, digestOriginalArguments(call.arguments)]);
}

export function digestOriginalArguments(raw: string): string {
  let canonical = `raw:${raw}`;
  try { canonical = `json:${stableStringify(JSON.parse(raw))}`; } catch { /* Keep invalid JSON distinct. */ }
  return createHash("sha256").update(canonical).digest("hex");
}

export function executionFingerprint(record: ToolExecutionRecord): string {
  return JSON.stringify([record.agentName, record.callId, record.name, record.originalArgumentsDigest]);
}

export function toolPolicy(name: string): ToolExecutionRecord["policy"] {
  return name === "read" || name === PUBLISH_ARTIFACT_TOOL_NAME ? "idempotent" : "requiresManualResolution";
}

export function automaticRecovery(stored: ToolExecutionRecord["policy"], current: ToolExecutionRecord["policy"], key: string | null): boolean {
  if (stored === "requiresManualResolution" || current === "requiresManualResolution") return false;
  if (stored === "retryable" || current === "retryable") return current === "retryable" && !!key;
  return true;
}

export function retainedResult(
  history: readonly ToolCallRecord[], agentName: string, callId: string, name: string,
  args: ProtocolObject, startedAt?: number,
): ToolCallRecord | undefined {
  return history.findLast((row) => row.kind === "model" && row.callId === callId && row.name === name
    && (row.status === "done" || row.status === "error") && (row.agent?.name ?? "vela") === agentName
    && (startedAt === undefined || row.startedAt === startedAt)
    && stableStringify(row.arguments) === stableStringify(boundToolCallRecord({ ...row, arguments: args }).arguments));
}

export const interrupted = { code: "interrupted", message: "Tool execution was interrupted" };

export function recoveryOutput(error: RecoveryError): string {
  return JSON.stringify({ error });
}

function capturedResult(record: Started, output: string, error: string | null, endedAt: number) {
  return {
    callId: record.callId, name: record.name, arguments: record.arguments,
    status: error === null ? "done" as const : "error" as const, isError: error !== null,
    error, output: [{ type: "text" as const, text: output }], startedAt: record.startedAt,
    endedAt, durationMs: Math.max(0, endedAt - record.startedAt),
  } satisfies CapturedToolCall;
}

export function recoveryErrorResult(record: Started, error: RecoveryError, at: number) {
  return { ...capturedResult(record, recoveryOutput(error), error.message, at), status: "error" as const };
}

export function sdkResult(state: RunState<unknown, Agent>, agent: string, callId: string) {
  return state._generatedItems.find((item) => item.type === "tool_call_output_item" && item.agent.name === agent
    && item.rawItem.type === "function_call_result" && item.rawItem.callId === callId)?.rawItem;
}

export function slotFingerprints(state: RunState<unknown, Agent>): Set<string> {
  const step = state._currentStep;
  if (step?.type !== "next_step_interruption" || step.data?.localProcessingStarted) return new Set();
  const source = step.data?.responseAccepted
    ? state._generatedItems : [...state.getInterruptions(), ...state._generatedItems.filter((item) => item.type === "tool_approval_item")];
  const agent = state.currentAgent.name;
  return new Set(source.flatMap((item) => {
    const raw = item.rawItem;
    return "agent" in item && item.agent.name === agent && raw.type === "function_call"
      && state._lastProcessedResponse?.functions.some(({ toolCall }) =>
        invocationFingerprint(agent, toolCall) === invocationFingerprint(agent, raw))
      && !sdkResult(state, agent, raw.callId) ? [invocationFingerprint(agent, raw)] : [];
  }));
}

export async function scanRecovery(
  store: SessionStore, submissionId: number, state: RunState<unknown, Agent>,
  history: readonly ToolCallRecord[], pending: readonly PendingEntry[], durable: boolean, at: number,
  sdkOwed: boolean, project: (result: CapturedToolCall, agent: string) => Promise<void>,
  executions: readonly ToolExecutionRecord[],
) {
  const slots = slotFingerprints(state);
  const actions = new Map<string, RecoveryAction>();
  const blocked = new Set<string>();
  const manual: PendingEntry[] = [];
  const orphans: Started[] = [];
  const abandoned: Started[] = [];
  let recoveryOwed = false;
  for (const execution of executions) {
    const { callIdentity, callId, name, agentName, arguments: args } = execution;
    const prior = retainedResult(history, agentName, callId, name, args, execution.startedAt);
    if (execution.status === "done" || execution.status === "error") {
      if (!prior) await project(execution.result, agentName);
      continue;
    }
    if (execution.status !== "started") continue;
    blocked.add(execution.callIdentity);
    if (prior && prior.startedAt !== null && prior.endedAt !== null) {
      await store.settleToolExecution(submissionId, callIdentity, {
        ...capturedResult(execution, "", prior.error, prior.endedAt),
        status: prior.status === "done" ? "done" : "error", output: prior.output,
        isError: prior.isError, details: prior.details, structuredOutput: prior.structuredOutput,
      });
      continue;
    }
    const result = sdkResult(state, agentName, callId);
    const output = result?.type === "function_call_result" ? result.output : undefined;
    const text = typeof output === "string" ? output : output && "text" in output ? output.text : undefined;
    if (text !== undefined
      && state._generatedItems.some((item) => "agent" in item && item.agent.name === agentName && item.rawItem.type === "function_call"
        && invocationFingerprint(agentName, item.rawItem) === executionFingerprint(execution))) {
      const captured = capturedResult(execution, text, null, at);
      await store.settleToolExecution(submissionId, callIdentity, captured);
      await project(captured, agentName);
      continue;
    }
    const id = `tr_${callIdentity}`;
    const saved = pending.find((entry) => entry.kind === "tool_recovery" && entry.id === id);
    recoveryOwed ||= saved !== undefined;
    const current = toolPolicy(name);
    const automatic = automaticRecovery(execution.policy, current, execution.idempotencyKey);
    if (!slots.has(executionFingerprint(execution))) {
      // Staged input stays an orphan until the SDK admits its result into the model history.
      if (state.history.some((item) => item.type === "function_call_result" && item.callId === callId
        && item.output === recoveryOutput(interrupted))) continue;
      (current === "idempotent" && execution.policy === "idempotent" ? abandoned : orphans).push(execution);
      continue;
    }
    const decision = saved?.decision;
    const payload = decision?.payload as Record<string, unknown> | undefined;
    let next: RecoveryAction["next"] = interrupted;
    if (execution.recoveryAttempts === 0) {
      if (decision?.kind === "approve") next = "recoveryAttempts";
      else if (decision) next = {
        code: decision.kind === "reject" ? "rejected" : String(payload?.code ?? "error"),
        message: String(payload?.reason ?? payload?.message ?? "Tool execution was not approved."),
      };
      else if (!saved && automatic) {
        if (execution.automaticReruns < 4) next = "automaticReruns";
      } else if (durable) {
        if (serializedArgumentBytes(args) <= pendingArgumentsLimit("tool_recovery")) {
          if (!saved) manual.push({
            id, kind: "tool_recovery", callId: callIdentity, name, arguments: args,
            createdAt: at, expiresAt: null, decision: null,
            summary: `${name} may not have started or may have partially run and requires manual resolution`,
          });
          continue;
        }
        next = { code: "arguments_too_large", message: "Recovery arguments exceed the pending input size limit" };
      }
    }
    actions.set(executionFingerprint(execution), { execution, next });
  }
  if (orphans.length && !sdkOwed && !recoveryOwed && !pending.some((entry) => entry.decision === null)) {
    return { actions, blocked, manual, degraded: "interrupted: a tool execution has no original result slot" };
  }
  for (const execution of abandoned) {
    await store.updateStartedExecution(submissionId, execution, { ...execution, status: "abandoned" });
  }
  if (!pending.some((entry) => entry.decision === null) && !manual.length) {
    const modelHistory = [...state.history, ...state.pendingInput];
    const staged: AgentInputItem[] = [];
    for (const orphan of orphans) {
      const { callId, name, originalArguments: args } = orphan;
      if ([...modelHistory, ...staged].some((item) => item.type === "function_call_result" && item.callId === callId
        && item.output === recoveryOutput(interrupted))) continue;
      if (!modelHistory.some((item) => item.type === "function_call"
        && invocationFingerprint(orphan.agentName, item) === executionFingerprint(orphan))) {
        staged.push({ type: "function_call", callId, name, arguments: args });
      }
      staged.push({ type: "function_call_result", callId, name, status: "completed", output: recoveryOutput(interrupted) });
    }
    try {
      if (staged.length) state.addInput(staged);
    } catch (error) {
      if (!(error instanceof UserError)) throw error;
    }
  }
  return { actions, blocked, manual };
}
