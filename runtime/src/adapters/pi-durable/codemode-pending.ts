import { AsyncLocalStorage } from "node:async_hooks";
import type { Extension } from "@earendil-works/pi-durable";
import { CODEMODE_TOOL_NAME } from "@earendil-works/pi-durable/codemode";
import { CodemodeSandbox, type CodemodeRun, type CodemodeRunOptions } from "@earendil-works/pi-codemode";
import { expireNestedPendingInputs } from "../../pending.js";

const timeoutMemo = "vela.codemode-timed-out";
const markTimeout = new AsyncLocalStorage<() => Promise<unknown>>();

export class PendingCodemodeSandbox extends CodemodeSandbox {
  override start(code: string, options: CodemodeRunOptions): CodemodeRun {
    const run = super.start(code, options);
    const mark = markTimeout.getStore();
    if (!mark) return run;
    return {
      ...run,
      get finished() { return run.finished; },
      result: run.result.then(async (result) => {
        // Persist the typed timeout before Pi encodes the result into bounded user-facing text.
        if (!result.ok && result.error.kind === "timeout") await mark();
        return result;
      }),
    };
  }
}

export function expireCodemodePendingOnExit(extension: Extension): Extension {
  return {
    ...extension,
    tools: extension.tools?.map((tool) => tool.name === CODEMODE_TOOL_NAME ? {
      ...tool,
      async execute(args, api, context) {
        const result = await markTimeout.run(
          () => api.memo(timeoutMemo, true, context),
          () => tool.execute(args, api, context),
        );
        if (result.kind !== undefined) return result;
        // Pi 1.8 skips the sandbox on an expired restart and reports it only in the result text.
        // The expired-restart regression in pending-pi.test.ts pins this behavior.
        const deadlinePassedBeforeStart = result.isError
          && result.output?.some((item) => item.type === "text"
            && item.text === "Script timed out: its deadline passed while it was interrupted.");
        const timedOut = deadlinePassedBeforeStart || await api.memo(timeoutMemo, context);
        // Pi abandons outstanding owned calls after execute returns. Settle registered waits first.
        await expireNestedPendingInputs(api, context,
          timedOut ? undefined : "parent tool exited before resolving the pending input");
        return result;
      },
    } : tool),
  };
}
