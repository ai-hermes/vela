import { LiveDoc, type Extension } from "@earendil-works/pi-durable";
import { withToolContext } from "../../tool-context.js";

export function withPiToolContext(extension: Extension): Extension {
  if (!extension.tools?.length) return extension;
  return {
    ...extension,
    tools: extension.tools.map((tool) => ({
      ...tool,
      async execute(args, api, context) {
        // A run can absorb follow-up submissions. Its first input remains the anchor.
        const live = await api.snapshot(LiveDoc, api.conversationId, context);
        const submissionId = live?.run?.inputs[0];
        const requestId = submissionId === undefined
          ? undefined
          : await api.commit(async (tx) => (await tx.submission(submissionId))?.requestId, context);
        return withToolContext(requestId, api.callId, () => tool.execute(args, api, context));
      },
    })),
  };
}
