/**
 * Neutral park tools (`call_agent`, `wait_for_event`) fixed by `docs/runtime-protocol-v2.md`
 * §4.5/§4.6. Both are statically `needsApproval: true`; when resumed they never touch the network
 * and only read the decision injected by the adapter's `/input` side table (fail-closed if absent).
 */

import { tool, type FunctionTool } from "@openai/agents";
import {
  CALL_AGENT_PARAMETERS,
  CALL_AGENT_TOOL_NAME,
  WAIT_FOR_EVENT_PARAMETERS,
  WAIT_FOR_EVENT_TOOL_NAME,
  type ProtocolJson,
  type ProtocolObject,
  type ToolCallContent,
  type ToolCallRecord,
} from "../../protocol.js";
import {
  normalizeCallAgentArguments,
  renderResultOutputText,
  validateResultInputArtifacts,
} from "../../artifacts.js";
import type { PendingDecision } from "./pending.js";
import type { CapturedToolCall } from "./types.js";

export interface CreateNeutralToolsOptions {
  now?: () => number;
  sink: { settle(captured: CapturedToolCall): void | Promise<void> };
  injections: ReadonlyMap<string, PendingDecision>;
  replay?: ReadonlyMap<string, ToolCallRecord>;
}

function plainArguments(input: unknown): ProtocolObject {
  if (input === null || typeof input !== "object" || Array.isArray(input)) return {};
  try {
    return JSON.parse(JSON.stringify(input)) as ProtocolObject;
  } catch {
    return {};
  }
}

function isSettled(record: ToolCallRecord | undefined): record is ToolCallRecord {
  return record !== undefined && (record.status === "done" || record.status === "error");
}

function outputText(parts: readonly ToolCallContent[]): string {
  let text = "";
  for (const part of parts) if (part.type === "text") text += part.text;
  return text;
}

function decisionPayload(decision: PendingDecision): Record<string, unknown> {
  return decision.payload !== null && typeof decision.payload === "object" && !Array.isArray(decision.payload)
    ? (decision.payload as Record<string, unknown>)
    : {};
}

function errorText(code: string, message: string): string {
  return JSON.stringify({ error: { code, message } });
}

export function createNeutralTools(options: CreateNeutralToolsOptions): FunctionTool<any, any, any>[] {
  const now = options.now ?? (() => Date.now());

  const make = (
    name: string,
    description: string,
    parameters: unknown,
  ): FunctionTool<any, any, any> =>
    tool({
      name,
      description,
      parameters: parameters as any,
      strict: false,
      needsApproval: true,
      async execute(input: unknown, _context: unknown, details: unknown) {
        const callId =
          (details as { toolCall?: { callId?: string } } | undefined)?.toolCall?.callId ??
          `${name}:local`;
        const prior = options.replay?.get(callId);
        if (isSettled(prior)) return outputText(prior.output);
        let args = plainArguments(input);
        if (name === CALL_AGENT_TOOL_NAME) {
          args = normalizeCallAgentArguments(args).normalizedArguments ?? args;
        }
        const startedAt = now();
        const decision = options.injections.get(callId);
        let text: string;
        let isError = false;
        let error: string | null = null;
        if (decision === undefined) {
          const message = `no injected result or error for ${name} call ${callId}`;
          text = errorText("missing_injection", message);
          isError = true;
          error = message;
        } else if (decision.kind === "result") {
          const payload = decisionPayload(decision);
          const checked = validateResultInputArtifacts(payload);
          if (checked.error !== undefined) {
            text = errorText("invalid_artifacts", checked.error);
            isError = true;
            error = checked.error;
          } else {
            const output = payload.output as ProtocolJson;
            text = renderResultOutputText(output, checked.artifacts);
          }
        } else if (decision.kind === "error") {
          const payload = decisionPayload(decision);
          const code = typeof payload.code === "string" && payload.code !== "" ? payload.code : "error";
          const message = typeof payload.message === "string" ? payload.message : "";
          text = errorText(code, message);
          isError = true;
          error = `${code}${message === "" ? "" : `: ${message}`}`;
        } else {
          const message = `unsupported decision ${decision.kind} for ${name}`;
          text = errorText("unsupported_decision", message);
          isError = true;
          error = message;
        }
        const endedAt = now();
        await options.sink.settle({
          callId,
          name,
          arguments: args,
          status: isError ? "error" : "done",
          isError,
          error,
          output: text === "" ? [] : [{ type: "text", text }],
          startedAt,
          endedAt,
          durationMs: Math.max(0, endedAt - startedAt),
        });
        return text;
      },
    });

  return [
    make(
      CALL_AGENT_TOOL_NAME,
      "Request another Vela agent to perform a task. The control plane resolves the agent alias and injects the result.",
      CALL_AGENT_PARAMETERS,
    ),
    make(
      WAIT_FOR_EVENT_TOOL_NAME,
      "Wait for an external webhook event or a timer. The control plane injects the event result.",
      WAIT_FOR_EVENT_PARAMETERS,
    ),
  ];
}
