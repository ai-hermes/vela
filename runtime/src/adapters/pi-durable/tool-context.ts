import { LiveDoc, type Extension } from "@earendil-works/pi-durable";
import { hasToolRuntimeIdentity, withToolContext, type ToolRuntimeIdentity } from "../../tool-context.js";
import { recoveryPolicy, type PiToolExecutions } from "./tool-executions.js";
import { SubmissionIdentityDoc } from "./submission-identity.js";

export interface PiToolScope extends ToolRuntimeIdentity {
  resolveAggregate(conversationId: number): Promise<string | undefined>;
  executions?(): PiToolExecutions;
  durablePending?: boolean;
}

export function withPiToolContext(extension: Extension, scope?: PiToolScope): Extension {
  if (!extension.tools?.length) return extension;
  return {
    ...extension,
    tools: extension.tools.map((tool) => ({
      ...tool,
      replay: recoveryPolicy(tool) === "requiresManualResolution" && !scope?.durablePending ? "unsafe" : "safe",
      async execute(args, api, context) {
        let submissionId: number | undefined;
        let firstEntryId: number | undefined;
        let requestId: string | undefined;
        let aggregateId: string | undefined;
        let identity: ToolRuntimeIdentity = scope ?? {};
        if (scope && api.callId) {
          try {
            // A run can absorb follow-up submissions. Its first input remains the anchor.
            const live = await api.snapshot(LiveDoc, api.conversationId, context);
            const input = live?.run?.inputs[0];
            if (input !== undefined) {
              submissionId = input;
              firstEntryId = live?.run?.first;
              requestId = await api.commit(async (tx) => (await tx.submission(input))?.requestId, context);
              if (requestId) {
                const stored = await api.snapshot(SubmissionIdentityDoc, String(input), context);
                if (stored) identity = { tenantId: JSON.parse(stored.tenantIdJson), agentId: stored.agentId };
                if (hasToolRuntimeIdentity(identity)) aggregateId = await scope.resolveAggregate(Number(api.conversationId));
              }
            }
          } catch {
            requestId = undefined;
          }
        }
        const invocation = {
          tenantId: identity.tenantId,
          agentId: identity.agentId,
          aggregateId,
          requestId,
          callId: api.callId,
          submissionId,
          firstEntryId,
          durablePending: scope?.durablePending,
        };
        return scope?.executions
          ? scope.executions().execute(tool, args, api, context, invocation)
          : withToolContext(invocation, () => tool.execute(args, api, context));
      },
    })),
  };
}
