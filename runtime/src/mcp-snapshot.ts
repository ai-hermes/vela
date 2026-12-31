import { createHash } from "node:crypto";
import { z } from "zod";
import { CONFIG_DIGEST, loadConfigBytes } from "./adapters/pi-durable/submission-config.js";
import { HttpError } from "./harness/adapter.js";
import {
  MCP_DEFAULT_TIMEOUT_MS, MCP_MAX_SERVERS, MCP_MAX_TIMEOUT_MS, normalizeMcpToolSegment,
} from "./mcp.js";

const DNS_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
const TOOL_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;
const MAX_CONFIG_BYTES = 128 * 1024;
const MAX_CONFIG_BASE64 = 4 * Math.ceil(MAX_CONFIG_BYTES / 3);
const CONFIG_DIR = "/run/vela/config";

function nonSecret(value: string): boolean {
  return !/^(?:bearer[ \t]|(?:sk-|sk_live_|sk_test_|ghp_|github_pat_|xoxb-)[a-z0-9_-]{16})/i.test(value.trim())
    && !/^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/.test(value);
}

function isMcpUrl(value: string): boolean {
  const match = /^https:\/\/([a-z0-9.-]{1,253})(?::([1-9][0-9]{0,4}))?(\/[A-Za-z0-9._~/-]*)$/.exec(value);
  if (!match || value.length > 2048) return false;
  const [, host, port, path] = match;
  const labels = host.split(".");
  if (labels.length < 2 || !/^[a-z]/.test(labels[labels.length - 1]) || Number(port ?? 443) > 65535) {
    return false;
  }
  return labels.every((label) => DNS_LABEL.test(label) && nonSecret(label))
    && (path === "/" || path.slice(1).split("/").every((segment) =>
      segment !== "" && segment !== "." && segment !== ".." && nonSecret(segment)));
}

const serverLabel = z.string().regex(DNS_LABEL).refine(nonSecret);
const authConfig = z.union([
  z.strictObject({
    credentialRef: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/).refine(nonSecret),
  }).readonly(),
  z.strictObject({
    audience: z.string().refine((value) => value.startsWith("provider:")
      && serverLabel.safeParse(value.slice("provider:".length)).success),
  }).readonly(),
]);
const serverConfig = z.strictObject({
  transport: z.literal("http"),
  url: z.string().refine(isMcpUrl),
  auth: authConfig.optional(),
  timeoutMs: z.number().int().min(1).max(MCP_MAX_TIMEOUT_MS).default(MCP_DEFAULT_TIMEOUT_MS),
  maxRetries: z.union([z.literal(0), z.literal(1)]).default(0),
});

export type McpSnapshotServer = Readonly<z.output<typeof serverConfig> & { name: string }>;
export type McpServerSelection =
  | Readonly<{ kind: "inherit_env" }>
  | Readonly<{ kind: "empty" }>
  | Readonly<{ kind: "declared_servers"; servers: readonly McpSnapshotServer[] }>;

const scopeFields = {
  tenantId: z.string().min(1),
  agentId: z.string().min(1),
  configDigest: z.string().regex(CONFIG_DIGEST),
};
const refFields = { ...scopeFields, revisionId: z.string().min(1) };
const snapshotRef = z.strictObject(refFields).readonly();
const pinSchema = z.strictObject({
  ...refFields,
  configBytesBase64: z.string().max(MAX_CONFIG_BASE64),
}).readonly();

export type McpSnapshotRef = z.output<typeof snapshotRef>;
export type McpSnapshotScope = Omit<McpSnapshotRef, "revisionId">;
type McpSnapshotPin = z.output<typeof pinSchema>;

export interface McpSnapshot {
  readonly pin: McpSnapshotPin;
  readonly selection: McpServerSelection;
}

/** A verified config whose declared MCP path must be disabled. */
export class InvalidMcpServersError extends Error {
  constructor() {
    super("invalid mcpServers");
    this.name = "InvalidMcpServersError";
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function jcsString(value: string): string {
  if (/[\uD800-\uDFFF]/u.test(value)) throw new Error("invalid Unicode");
  return JSON.stringify(value);
}

function canonicalize(value: unknown): string {
  if (typeof value === "string") return jcsString(value);
  if (typeof value === "number" && !Number.isFinite(value)) throw new Error("invalid number");
  if (Array.isArray(value)) return `[${value.map(canonicalize).join(",")}]`;
  if (isObject(value)) {
    // Emit keys directly to retain UTF-16 order for integer-like keys.
    return `{${Object.keys(value).sort().map((key) =>
      `${jcsString(key)}:${canonicalize(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

function selectServers(config: Record<string, unknown>): McpServerSelection {
  if (!Object.hasOwn(config, "mcpServers")) return Object.freeze({ kind: "inherit_env" });
  if (!isObject(config.mcpServers)) throw new InvalidMcpServersError();
  const entries = Object.entries(config.mcpServers);
  if (entries.length === 0) return Object.freeze({ kind: "empty" });
  if (entries.length > MCP_MAX_SERVERS) throw new InvalidMcpServersError();
  const servers = entries.map(([name, value]) => {
    const server = serverConfig.safeParse(value);
    if (!serverLabel.safeParse(name).success || !server.success) throw new InvalidMcpServersError();
    return Object.freeze({ name, ...server.data });
  });
  return Object.freeze({ kind: "declared_servers", servers: Object.freeze(servers) });
}

function resolvePin(pin: McpSnapshotPin): McpSnapshot {
  let config: Record<string, unknown>;
  try {
    const bytes = Buffer.from(pin.configBytesBase64, "base64");
    if (bytes.length > MAX_CONFIG_BYTES || bytes.toString("base64") !== pin.configBytesBase64 ||
        `sha256:${createHash("sha256").update(bytes).digest("hex")}` !== pin.configDigest) {
      throw new Error("invalid pin bytes");
    }
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    const value: unknown = JSON.parse(text);
    // Equality also rejects duplicate keys and noncanonical numeric spellings.
    if (!isObject(value) || canonicalize(value) !== text) throw new Error("invalid JCS");
    config = value;
  } catch {
    throw new HttpError(409, "config mismatch");
  }
  return Object.freeze({ pin, selection: selectServers(config) });
}

/** Load only for a new verify admission, after requestId deduplication. */
export async function loadVerifiedMcpSnapshot(
  ref: McpSnapshotRef,
  configDir = process.env.VELA_CONFIG_DIR || CONFIG_DIR,
): Promise<McpSnapshot> {
  const parsed = snapshotRef.safeParse(ref);
  if (!parsed.success) throw new HttpError(400, "invalid config");
  const identity = parsed.data;
  let configBytesBase64: string;
  try {
    configBytesBase64 = await loadConfigBytes(configDir, identity.configDigest);
  } catch {
    throw new HttpError(409, "config mismatch");
  }
  return resolvePin(Object.freeze({ ...identity, configBytesBase64 }));
}

export function serializeMcpSnapshot(snapshot: McpSnapshot): string {
  return JSON.stringify(snapshot.pin);
}

/** Restore the admission pin from trusted submission storage, without reading the mount. */
export function restoreMcpSnapshot(serialized: string): McpSnapshot {
  let pin: McpSnapshotPin;
  try {
    pin = pinSchema.parse(JSON.parse(serialized));
  } catch {
    throw new HttpError(409, "config mismatch");
  }
  return resolvePin(pin);
}

export interface McpDiscoveredTool {
  readonly server: string;
  readonly rawName: string;
  readonly providerAlias?: string;
}

export interface McpRegisteredTool extends McpDiscoveredTool {
  readonly canonicalName: string;
}

interface McpDiscovery<Sessions> {
  readonly sessions: Sessions;
  readonly tools: readonly McpDiscoveredTool[];
}

export interface McpRegistry<Sessions> {
  readonly sessions: Sessions;
  readonly tools: readonly McpRegisteredTool[];
  getTool(name: string): McpRegisteredTool | undefined;
}

function registerTools<Sessions>({ sessions, tools }: McpDiscovery<Sessions>): McpRegistry<Sessions> {
  const byName = new Map<string, McpRegisteredTool>();
  const registered = tools.map(({ server, rawName, providerAlias }) => {
    const segment = normalizeMcpToolSegment(rawName);
    if (!DNS_LABEL.test(server) || !TOOL_NAME.test(segment) ||
        (providerAlias !== undefined && !TOOL_NAME.test(providerAlias))) {
      throw new Error("invalid MCP tool name");
    }
    const canonicalName = `mcp:${server}/${segment}`;
    if (byName.has(canonicalName) || (providerAlias !== undefined && byName.has(providerAlias))) {
      throw new Error("MCP tool name collision");
    }
    const tool = Object.freeze({ server, rawName, providerAlias, canonicalName });
    byName.set(canonicalName, tool);
    if (providerAlias !== undefined) byName.set(providerAlias, tool);
    return tool;
  });
  return Object.freeze({ sessions, tools: Object.freeze(registered), getTool: (name: string) => byName.get(name) });
}

interface PoolEntry<Sessions> {
  readonly registry: Promise<McpRegistry<Sessions>>;
  references: number;
}

export class McpSnapshotPool<Sessions> {
  private readonly entries = new Map<string, PoolEntry<Sessions>>();

  /** Hold the lease for the entire use of the registry and its sessions. */
  async acquire(scope: McpSnapshotScope, discover: () => Promise<McpDiscovery<Sessions>>) {
    const key = JSON.stringify([scope.tenantId, scope.agentId, scope.configDigest]);
    let entry = this.entries.get(key);
    if (!entry) {
      // Publish the entry before invoking discovery so concurrent waiters share initialization.
      const registry = Promise.resolve().then(discover).then(registerTools).catch((error: unknown) => {
        this.entries.delete(key);
        throw error;
      });
      entry = { registry, references: 0 };
      this.entries.set(key, entry);
    }
    entry.references += 1;
    const leasedEntry = entry;
    const registry = await leasedEntry.registry;
    let released = false;
    return {
      registry,
      release: () => {
        if (released) return;
        released = true;
        leasedEntry.references -= 1;
        if (leasedEntry.references === 0) this.entries.delete(key);
      },
    };
  }
}
