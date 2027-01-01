import type { Context } from "@earendil-works/chord/context";
import {
  defineExtension, GenerationTask, hook, LiveDoc, ToolTask, wrapSection, wrapTool,
  type Agent, type ConversationId, type DocumentReader, type Harness, type HookApi, type Registry,
  type ToolHookCall, type ToolHooks,
} from "@earendil-works/pi-durable";
import { beforeToolCallApproval, createPendingExtension, TOOL_CALL_HOOK_BLOCK } from "../../pending.js";
import { CALL_AGENT_TOOL_NAME, WAIT_FOR_EVENT_TOOL_NAME } from "../../protocol.js";
import { applyIndexEntry, deriveCallIdentity, ToolCallDoc, ToolCallIndexDoc } from "../../tool-audit.js";
import { matchesToolCallPolicy, type ToolCallPolicy } from "../../tool-call-policy.js";
import { runConfigOwner, SubmissionConfigDoc } from "./submission-config.js";
import { decideToolPolicy, type ToolPolicyIdentity, type ToolPolicySnapshot } from "./tool-policy.js";

const refusalMessages = {
  tool_denied: "Tool call denied by policy.",
  invalid_tool_policy: "Tool call denied because the revision tool policy is invalid.",
  approval_required: "Tool call requires approval, but approval is unavailable for this call.",
  arguments_too_large: "Tool arguments exceed 8 KiB.",
};
type Refusal = keyof typeof refusalMessages;
function refusalResult(refusal: Refusal) {
  const code = refusal === "invalid_tool_policy" ? "tool_denied" : refusal;
  const message = refusalMessages[refusal];
  return {
    isError: true,
    diagnostics: [{ severity: "error" as const, code, message }],
    output: [{ type: "text" as const, text: JSON.stringify({ error: { code, message } }) }],
  };
}
const refusalTexts = new Set((Object.keys(refusalMessages) as Refusal[]).map((key) => refusalResult(key).output[0]!.text));

export const isPolicyRefusal = ({ code, message }: { code?: string; message: string }) =>
  code === "tool_denied" || (code === "approval_required" && message === refusalMessages.approval_required);

export function createPiToolPolicyExtension(
  registry: Registry, mcp: ReadonlyMap<string, ToolPolicyIdentity["mcp"]>,
  environmentApprovals: readonly string[], durablePending: boolean, harness: () => Harness | undefined,
) {
  const baseline = new Map(registry.snapshot().tools().map(({ tool }) => [tool.name, tool]));
  const configFor = async (read: DocumentReader, id: ConversationId, context: Context) => {
    const live = await read.snapshot(LiveDoc, id, context);
    const owner = await runConfigOwner(live?.run?.inputs ?? [], (input) =>
      read.snapshot(SubmissionConfigDoc, String(input), context));
    return { live, config: owner?.config, submissionId: owner?.submissionId };
  };
  const decision = (policy: ToolPolicySnapshot, name: string) =>
    baseline.has(name) ? decideToolPolicy(policy, { name, mcp: mcp.get(name) }) : undefined;
  const permitted = (policy: ToolPolicySnapshot, name: string) => baseline.has(name) && decision(policy, name) !== "deny";
  const hookMatches = (policy: ToolCallPolicy | undefined, toolName: string) => {
    if (!policy || !baseline.has(toolName)) return false;
    const identity = mcp.get(toolName);
    const canonicalName = identity ? `mcp:${identity.server}/${identity.segment}` : toolName;
    return matchesToolCallPolicy(policy, { toolName, canonicalName });
  };
  const filterAgent = (policy: ToolPolicySnapshot, agent: Agent): Agent => {
    const keep = (tool: { name: string }) => permitted(policy, tool.name);
    return { ...agent, tools: agent.tools.filter(keep), callable: agent.callable.filter(keep), deferred: agent.deferred.filter(keep) };
  };
  const refusalFor = (policy: ToolPolicySnapshot, name: string): Refusal | undefined => {
    const verdict = decision(policy, name);
    if (verdict === "deny") return "invalid" in policy ? "invalid_tool_policy" : "tool_denied";
    // Pi uses the same pending ID for approval and the neutral tool's subsequent wait.
    if (verdict === "approval" && (!durablePending || name === CALL_AGENT_TOOL_NAME || name === WAIT_FOR_EVENT_TOOL_NAME)) {
      return "approval_required";
    }
  };
  const approval = (tools: readonly string[]) =>
    createPendingExtension({ approvalTools: tools, durablePending }).hooks?.[0]?.handlers as Partial<ToolHooks> | undefined;
  const legacy = approval(environmentApprovals);
  const byName = new Map([...baseline.keys()].map((name) => [name, approval([name])]));

  return defineExtension({
    name: "vela.tool-policy",
    wraps: [
      wrapSection("codemode", (section) => ({
        ...section,
        async render(input, context) {
          const { config } = await configFor(input.read, input.conversationId, context);
          const policy = config?.toolPolicy;
          if (!policy) return section.render(input, context);
          if (permitted(policy, "codemode")) return section.render({ ...input, agent: filterAgent(policy, input.agent) }, context);
        },
      })),
      ...[...baseline.values()].map((registration) => wrapTool(registration, (tool) => ({
        ...tool,
        async execute(args, api, context) {
          const { config } = await configFor(api, api.conversationId, context);
          const policy = config?.toolPolicy;
          if (!policy) return tool.execute(args, api, context);
          const refusal = refusalFor(policy, tool.name);
          if (refusal) return refusalResult(refusal);
          const result = await tool.execute(args, {
            ...api, agent: async (context) => filterAgent(policy, await api.agent(context)),
          }, context);
          if (result.kind !== undefined || !result.control?.addTools) return result;
          return { ...result, control: { ...result.control, addTools: result.control.addTools.filter((name) => permitted(policy, name)) } };
        },
      }))),
    ],
    hooks: [
      hook(GenerationTask, {
        async beforeRequest({ messages }, api, context) {
          const { config } = await configFor(api, api.conversationId, context);
          const policy = config?.toolPolicy;
          if (!policy) return;
          return { messages: messages.map((message) => {
            if (message.role === "system" && message.toolsAdded) {
              return { ...message, toolsAdded: message.toolsAdded.filter((tool) => permitted(policy, tool.name)) };
            }
            const item = message.role === "toolResult" && message.isError ? message.content[0] : undefined;
            if (message.role === "toolResult" && item?.type === "text" && refusalTexts.has(item.text)) {
              return { ...message, content: [item] };
            }
            return message;
          }) };
        },
      }),
      hook(ToolTask, {
        async beforeTool(call, api, context) {
          const { config, submissionId } = await configFor(api, api.conversationId, context);
          const policy = config?.toolPolicy;
          const refusal = policy && refusalFor(policy, call.name);
          if (refusal) return { block: refusal };
          let approvedArguments;
          if (submissionId !== undefined && hookMatches(config?.toolCallPolicy, call.name)) {
            const gate = await beforeToolCallApproval(call, api, submissionId, durablePending, context);
            if (!("arguments" in gate) || gate.arguments === undefined) return gate;
            approvedArguments = gate.arguments;
          }
          const manual = !policy ? legacy
            : decision(policy, call.name) === "approval" ? byName.get(call.name) : undefined;
          const checked = await manual?.beforeTool?.(
            approvedArguments === undefined ? call : { ...call, arguments: approvedArguments }, api, context,
          );
          return checked ?? (approvedArguments === undefined ? undefined : { arguments: approvedArguments });
        },
        async afterTool(call, result, api, context) {
          const { config, live } = await configFor(api, api.conversationId, context);
          const policy = config?.toolPolicy;
          const hookRefusal = config?.toolCallPolicy &&
            (["tool_denied", "approval_required", "arguments_too_large"] as const).find((code) =>
              result.diagnostics?.some((diagnostic) => diagnostic.code === "blocked" &&
                diagnostic.message === `Tool call blocked: ${TOOL_CALL_HOOK_BLOCK}${code}`));
          if (hookRefusal && hookMatches(config.toolCallPolicy, call.name)) {
            const error = refusalResult(hookRefusal);
            await retainRefusal(harness(), api, call, error, live?.run?.inputs ?? [], live?.run?.taskId, config?.revisionId, context);
            return error;
          }
          if (!policy) return legacy?.afterTool?.(call, result, api, context);
          const refusal = refusalFor(policy, call.name);
          const codes = result.diagnostics?.map((diagnostic) => diagnostic.code) ?? [];
          if (refusal && (codes.includes("blocked") || codes.includes("invalid_arguments") ||
              codes.includes("tool_denied") || codes.includes("approval_required") ||
              (refusal !== "approval_required" && codes.includes("tool_unavailable")))) {
            const error = refusalResult(refusal);
            await retainRefusal(harness(), api, call, error, live?.run?.inputs ?? [], live?.run?.taskId, config.revisionId, context);
            return error;
          }
          if (decision(policy, call.name) === "approval") return byName.get(call.name)?.afterTool?.(call, result, api, context);
        },
      }),
    ],
  });
}

async function retainRefusal(
  harness: Harness | undefined, api: HookApi, call: ToolHookCall, result: ReturnType<typeof refusalResult>,
  inputs: readonly number[], runTaskId: number | undefined, revisionId: string | undefined, context: Context,
): Promise<void> {
  const taskId = String(api.taskId);
  const endedAt = api.now();
  await harness?.commit(async (tx) => {
    const startedAt = (await tx.task(api.taskId))?.startedAt ?? endedAt;
    const identity = { callId: call.id, name: call.name, ...deriveCallIdentity(call.id), status: "error" as const, startedAt };
    const row = {
      ...identity, taskId, submissionIds: [...inputs], runTaskId: runTaskId ?? null,
    };
    const doc = await tx.doc(ToolCallDoc, api.conversationId, taskId, null);
    Object.assign(doc, {
      taskId, submissionIds: row.submissionIds, runTaskId: row.runTaskId,
      record: {
        ...identity, ...result, arguments: {}, error: result.diagnostics[0]!.message,
        endedAt, durationMs: Math.max(0, endedAt - startedAt), truncated: false,
        details: { ...(revisionId === undefined ? {} : { revisionId }) },
      },
    });
    const index = await tx.doc(ToolCallIndexDoc, api.conversationId);
    for (const id of applyIndexEntry(index.calls, row)) await tx.retireDoc(ToolCallDoc, api.conversationId, id);
  }, context);
}
