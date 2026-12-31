import { LiveDoc, type Extension } from "@earendil-works/pi-durable";
import { hasToolRuntimeIdentity, withToolContext, type ToolRuntimeIdentity } from "../../tool-context.js";
import type { PiToolExecutions } from "./tool-executions.js";

export interface PiToolScope extends ToolRuntimeIdentity {
  resolveAggregate(conversationId: number): Promise<string | undefined>;
  executions?(): PiToolExecutions;
}

export function withPiToolContext(extension: Extension, scope?: PiToolScope): Extension {
  if (!extension.tools?.length) return extension;
  return {
    ...extension,
    tools: extension.tools.map((tool) => ({
      ...tool,
      async execute(args, api, context) {
        let requestId: string | undefined;
        let aggregateId: string | undefined;
        if (scope && hasToolRuntimeIdentity(scope) && api.callId) {
          try {
            // A run can absorb follow-up submissions. Its first input remains the anchor.
            const live = await api.snapshot(LiveDoc, api.conversationId, context);
            const submissionId = live?.run?.inputs[0];
            if (submissionId !== undefined) {
              requestId = await api.commit(async (tx) => (await tx.submission(submissionId))?.requestId, context);
              if (requestId) aggregateId = await scope.resolveAggregate(Number(api.conversationId));
            }
          } catch {
            requestId = undefined;
          }
        }
        return withToolContext({
          tenantId: scope?.tenantId,
          agentId: scope?.agentId,
          aggregateId,
          requestId,
          callId: api.callId,
        }, () => scope?.executions
          ? scope.executions().execute(tool, args, api, context)
          : tool.execute(args, api, context));
      },
    })),
  };
}
