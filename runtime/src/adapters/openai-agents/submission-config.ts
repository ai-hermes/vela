import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";

const MAX_CONFIG_BYTES = 128 * 1024;
export const CONFIG_DIGEST = /^sha256:[0-9a-f]{64}$/;

function validateConfigBytes(bytes: Buffer): void {
  const value: unknown = JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes));
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error("config must be an object");
  }
  const { prompt, instructions } = value as Record<string, unknown>;
  if ((prompt !== undefined && typeof prompt !== "string") ||
      (instructions !== undefined && typeof instructions !== "string")) {
    throw new Error("invalid config text");
  }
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
    validateConfigBytes(bytes);
    return bytes.toString("base64");
  } finally {
    await file.close();
  }
}
