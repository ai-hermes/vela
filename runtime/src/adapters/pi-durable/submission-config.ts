import { defineDocFamily, defineExtension, LiveDoc, type SubmissionId } from "@earendil-works/pi-durable";
import type { ConfigRef } from "../../protocol.js";
import { configSystemText } from "../../submission-config.js";
import type { ToolPolicySnapshot } from "./tool-policy.js";

export type StoredSubmissionConfig = Partial<ConfigRef> & {
  bytesBase64?: string;
  applicationVersion?: number;
  steer?: boolean;
  toolPolicy?: ToolPolicySnapshot;
};

export const SubmissionConfigDoc = defineDocFamily<StoredSubmissionConfig, StoredSubmissionConfig>({
  kind: "vela.submission-config",
  version: 1,
  scope: "session",
  family: true,
  initial: (config) => config,
  checkpointWhen: () => true,
});

export async function runConfig(
  inputs: readonly SubmissionId[],
  read: (id: SubmissionId) => Promise<Readonly<StoredSubmissionConfig> | undefined>,
): Promise<Readonly<StoredSubmissionConfig> | undefined> {
  let steer: Readonly<StoredSubmissionConfig> | undefined;
  for (const id of inputs) {
    const config = await read(id);
    // Pi can place a steer and a followUp at the same final boundary. A separately
    // addressable submission owns that run's config, including explicit absence.
    if (config?.steer) steer ??= config;
    else if (config?.steer === false || config?.revisionId) return config;
  }
  return steer;
}

export const submissionConfigExtension = defineExtension({
  name: "vela.submission-config",
  sections: [{
    key: "vela-config",
    async render({ read, conversationId }, context) {
      const live = await read.snapshot(LiveDoc, conversationId, context);
      const config = await runConfig(live?.run?.inputs ?? [], (id) =>
        read.snapshot(SubmissionConfigDoc, String(id), context));
      if (config?.bytesBase64 === undefined) return undefined;
      return configSystemText(config.bytesBase64, config.applicationVersion);
    },
  }],
});
