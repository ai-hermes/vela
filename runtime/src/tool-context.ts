import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";

export interface ToolContext {
  readonly callId: string;
  readonly idempotencyKey: string;
}

export interface ToolRuntimeIdentity {
  readonly tenantId?: string;
  readonly agentId?: string;
}

export interface ToolInvocation extends ToolRuntimeIdentity {
  readonly aggregateId?: string;
  readonly requestId?: string;
  readonly callId?: string;
}

const toolContext = new AsyncLocalStorage<ToolContext | undefined>();

export function currentToolContext(): ToolContext | undefined {
  return toolContext.getStore();
}

export function hasToolRuntimeIdentity(
  identity: ToolRuntimeIdentity,
): identity is Required<ToolRuntimeIdentity> {
  return /[^ \t\n\r\v\f]/.test(identity.tenantId ?? "") &&
    /[^ \t\n\r\v\f]/.test(identity.agentId ?? "");
}

export function warnMissingToolRuntimeIdentity(env: NodeJS.ProcessEnv = process.env): void {
  if (!hasToolRuntimeIdentity({ tenantId: env.VELA_TENANT_ID, agentId: env.VELA_AGENT_ID })) {
    console.warn(JSON.stringify({
      event: "tool_idempotency_disabled",
      message: "Tool idempotency uses submission identity (tenantId and agentId) from the control plane when available. " +
        "The VELA_TENANT_ID and VELA_AGENT_ID fallback is unavailable for submissions without stored identity.",
    }));
  }
}

export function deriveToolContext(scope: ToolInvocation): ToolContext | undefined {
  const { tenantId, agentId, aggregateId, requestId, callId } = scope;
  return hasToolRuntimeIdentity(scope) && requestId && callId
    ? {
        callId,
        idempotencyKey: createHash("sha256")
          .update(JSON.stringify([tenantId, agentId, aggregateId ?? null, requestId, callId]), "utf8")
          .digest("hex"),
      }
    : undefined;
}

export function withToolContext<T>(scope: ToolInvocation, execute: () => T): T {
  return withStoredToolContext(deriveToolContext(scope), execute);
}

export function withStoredToolContext<T>(invocation: ToolContext | undefined, execute: () => T): T {
  return toolContext.run(invocation, execute);
}
