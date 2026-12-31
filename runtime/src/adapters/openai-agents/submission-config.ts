import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";
import type { ResolvedConfig } from "./config.js";
import type { SubmissionRecord } from "./types.js";

const MAX_CONFIG_BYTES = 128 * 1024;
export const CONFIG_DIGEST = /^sha256:[0-9a-f]{64}$/;

function decodeInstructions(bytes: Buffer): string | undefined {
  const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes));
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("config must be an object");
  }
  const { prompt, instructions } = value as Record<string, unknown>;
  if ((prompt !== undefined && typeof prompt !== "string") ||
      (instructions !== undefined && typeof instructions !== "string")) {
    throw new Error("invalid config text");
  }
  return instructions;
}

/** The caller has already validated the digest format. */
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
    decodeInstructions(bytes);
    return bytes.toString("base64");
  } finally {
    await file.close();
  }
}

export function configForSubmission(record: SubmissionRecord, config: ResolvedConfig): ResolvedConfig {
  if (record.configBytesBase64 === undefined) return config;
  const instructions = decodeInstructions(Buffer.from(record.configBytesBase64, "base64"));
  return instructions === undefined ? config : { ...config, instructions };
}
