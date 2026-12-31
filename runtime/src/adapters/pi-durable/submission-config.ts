import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import { defineDocFamily, defineExtension, LiveDoc, type SubmissionId } from "@earendil-works/pi-durable";
import type { ConfigRef } from "../../protocol.js";
import type { ToolPolicySnapshot } from "./tool-policy.js";

const MAX_CONFIG_BYTES = 128 * 1024;
export const CONFIG_DIGEST = /^sha256:[0-9a-f]{64}$/;

export type StoredSubmissionConfig = Partial<ConfigRef> & {
  bytesBase64?: string;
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

export function decodeConfig(bytes: Buffer): Record<string, unknown> & { prompt?: string; instructions?: string } {
  const config: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes));
  if (config === null || typeof config !== "object" || Array.isArray(config)) {
    throw new Error("config must be an object");
  }
  const { prompt, instructions } = config as Record<string, unknown>;
  if ((prompt !== undefined && typeof prompt !== "string") ||
      (instructions !== undefined && typeof instructions !== "string")) {
    throw new Error("invalid config text");
  }
  return config as Record<string, unknown> & { prompt?: string; instructions?: string };
}

/** The caller has already checked CONFIG_DIGEST. Keep the verified bytes for execution and recovery. */
export async function loadConfigBytes(configDir: string, digest: string): Promise<string> {
  const path = join(configDir, "revisions", `sha256-${digest.slice(7)}`, "config.json");
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    if (!(await file.stat()).isFile()) throw new Error("config is not a regular file");
    const buffer = Buffer.alloc(MAX_CONFIG_BYTES + 1);
    let length = 0;
    while (length < buffer.length) {
      const { bytesRead } = await file.read(buffer, length, buffer.length - length);
      if (bytesRead === 0) break;
      length += bytesRead;
    }
    const bytes = buffer.subarray(0, length);
    if (length > MAX_CONFIG_BYTES || `sha256:${createHash("sha256").update(bytes).digest("hex")}` !== digest) {
      throw new Error("config digest mismatch");
    }
    decodeConfig(bytes);
    return bytes.toString("base64");
  } finally {
    await file.close();
  }
}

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
      const { prompt, instructions } = decodeConfig(Buffer.from(config.bytesBase64, "base64"));
      return [prompt, instructions].filter(Boolean).join("\n\n") || undefined;
    },
  }],
});
