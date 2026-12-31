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

export function expireCodemodePendingOnTimeout(extension: Extension): Extension {
  return {
    ...extension,
    tools: extension.tools?.map((tool) => tool.name === CODEMODE_TOOL_NAME ? {
      ...tool,
      async execute(args, api, context) {
        const result = await markTimeout.run(
          () => api.memo(timeoutMemo, true, context),
          () => tool.execute(args, api, context),
        );
        // Pi skips the sandbox entirely when the saved deadline has passed at restart.
        const deadlinePassedBeforeStart = result.kind === undefined && result.isError
          && result.output?.some((item) => item.type === "text"
            && item.text === "Script timed out: its deadline passed while it was interrupted.");
        if (deadlinePassedBeforeStart || await api.memo(timeoutMemo, context)) {
          await expireNestedPendingInputs(api, context);
        }
        return result;
      },
    } : tool),
  };
}
