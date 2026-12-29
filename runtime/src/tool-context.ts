import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";

export interface ToolContext {
  readonly callId: string;
  readonly idempotencyKey: string;
}

const toolContext = new AsyncLocalStorage<ToolContext | undefined>();

export function currentToolContext(): ToolContext | undefined {
  return toolContext.getStore();
}

export function withToolContext<T>(
  requestId: string | undefined,
  callId: string | undefined,
  execute: () => T,
): T {
  const invocation = requestId && callId
    ? {
        callId,
        idempotencyKey: createHash("sha256")
          .update(JSON.stringify([requestId, callId]), "utf8")
          .digest("hex"),
      }
    : undefined;
  return toolContext.run(invocation, execute);
}
