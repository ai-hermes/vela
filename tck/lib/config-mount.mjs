import { createHash } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export function configDigest(bytes) {
  return `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
}

// RFC 8785 for JSON fixture values. Serialize properties directly so even
// integer-looking keys stay in UTF-16 order.
function canonicalize(value) {
  if (Array.isArray(value)) return `[${value.map(canonicalize).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const properties = Object.keys(value).sort().map((key) =>
      `${canonicalize(key)}:${canonicalize(value[key])}`);
    return `{${properties.join(",")}}`;
  }
  if (value === null || typeof value === "boolean" || Number.isFinite(value) ||
      (typeof value === "string" && value.isWellFormed())) {
    return JSON.stringify(value);
  }
  throw new TypeError("config fixture must contain valid JSON values");
}

/** A temporary v2 §7.3.1 mount for skill-free revisions. */
export async function createConfigMount(t) {
  const dir = await mkdtemp(join(tmpdir(), "vela-tck-config-"));
  t.after(() => rm(dir, { recursive: true, force: true }));

  async function writeBytes(revisionId, bytes) {
    const digest = configDigest(bytes);
    const revisionDir = join(dir, "revisions", digest.replace(":", "-"));
    const configPath = join(revisionDir, "config.json");
    await mkdir(revisionDir, { recursive: true });
    await writeFile(configPath, bytes);
    await writeFile(join(revisionDir, "manifest.json"), JSON.stringify({
      schemaVersion: 1,
      configDigest: digest,
      skills: [],
    }));
    return { ref: { revisionId, digest }, revisionDir, configPath };
  }

  return {
    dir,
    write(revisionId, config = {}) {
      return writeBytes(revisionId, canonicalize(config));
    },
    writeBytes,
  };
}
