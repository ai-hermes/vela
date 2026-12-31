import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { join } from "node:path";

const MAX_TABLE_BYTES = 65_536;
const VERSION = /^[a-z0-9][a-z0-9-]{0,63}$/;
const DIGEST = /^sha256:[0-9a-f]{64}$/;

export type PricingRef = { version: string; digest: string };
export type PricingRates = {
  inputNanoUsdPerMillion: number;
  outputNanoUsdPerMillion: number;
  cachedInputNanoUsdPerMillion?: number;
};
export type PricingTable = {
  schemaVersion: 1;
  providers: Record<string, Record<string, PricingRates>>;
};
export type PricingSnapshotResult =
  | { ok: true; table: PricingTable; bytes: Buffer }
  | { ok: false; reason: string };

export function validatePricingRef(value: unknown): value is PricingRef {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  if (!Object.hasOwn(value, "version") || !Object.hasOwn(value, "digest")) return false;
  const { version, digest } = value as Record<string, unknown>;
  return typeof version === "string" && VERSION.test(version)
    && typeof digest === "string" && DIGEST.test(digest);
}

export async function loadPricingSnapshot(
  ref: unknown,
  { configDir = process.env.VELA_CONFIG_DIR || "/run/vela/config" }: { configDir?: string } = {},
): Promise<PricingSnapshotResult> {
  try {
    if (!validatePricingRef(ref)) throw new Error("invalid pricing reference");
    const { version, digest } = ref;
    const path = join(configDir, "pricing", version, `sha256-${digest.slice(7)}`, "table.json");
    const bytes = await readTableBytes(path);
    const source = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
    if (source.startsWith("\uFEFF")) throw new Error("pricing table has a BOM");
    const table = parseTable(source);
    if (!bytes.equals(Buffer.from(canonicalize(table)))) throw new Error("pricing table is not JCS");
    if (`sha256:${createHash("sha256").update(bytes).digest("hex")}` !== digest) {
      throw new Error("pricing table digest mismatch");
    }
    return { ok: true, table, bytes };
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : String(error) };
  }
}

async function readTableBytes(path: string): Promise<Buffer> {
  // A nonblocking open lets us reject non-regular files such as FIFOs without waiting on a writer.
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    if (!(await file.stat()).isFile()) throw new Error("pricing table is not a regular file");
    const buffer = Buffer.alloc(MAX_TABLE_BYTES + 1);
    let length = 0;
    while (length < buffer.length) {
      const { bytesRead } = await file.read(buffer, length, buffer.length - length);
      if (bytesRead === 0) return buffer.subarray(0, length);
      length += bytesRead;
    }
    throw new Error("pricing table exceeds 64 KiB");
  } finally {
    await file.close();
  }
}

export function lookupPrice(table: PricingTable, provider: string, model: string): Required<PricingRates> | undefined {
  if (!Object.hasOwn(table.providers, provider)) return undefined;
  const models = table.providers[provider];
  if (!Object.hasOwn(models, model)) return undefined;
  const price = models[model];
  return { ...price, cachedInputNanoUsdPerMillion: price.cachedInputNanoUsdPerMillion ?? price.inputNanoUsdPerMillion };
}

function parseTable(source: string): PricingTable {
  const parser = new PricingParser(source);
  let modelCount = 0;
  const root = parser.object<1 | PricingTable["providers"]>((key) => {
    if (key === "schemaVersion") {
      if (parser.integer() !== 1) throw new Error("invalid pricing schemaVersion");
      return 1;
    }
    if (key !== "providers") throw new Error("unknown pricing table field");
    let providerCount = 0;
    return parser.object((provider) => {
      if (++providerCount > 64) throw new Error("too many pricing providers");
      checkId(provider, "provider", 64);
      const models = parser.object((model) => {
        if (++modelCount > 512) throw new Error("too many pricing models");
        checkId(model, "model", 256);
        return readRates(parser);
      });
      if (Object.keys(models).length === 0) throw new Error("empty pricing provider");
      return models;
    });
  });
  parser.end();
  if (root.schemaVersion !== 1 || typeof root.providers !== "object") {
    throw new Error("missing pricing table fields");
  }
  return { schemaVersion: 1, providers: root.providers };
}

function readRates(parser: PricingParser): PricingRates {
  const rates = parser.object((key) => {
    if (key !== "inputNanoUsdPerMillion" && key !== "outputNanoUsdPerMillion"
      && key !== "cachedInputNanoUsdPerMillion") throw new Error("unknown pricing rate field");
    return parser.integer();
  });
  const { inputNanoUsdPerMillion, outputNanoUsdPerMillion, cachedInputNanoUsdPerMillion } = rates;
  if (inputNanoUsdPerMillion === undefined || outputNanoUsdPerMillion === undefined) {
    throw new Error("missing input or output price");
  }
  const price: PricingRates = { inputNanoUsdPerMillion, outputNanoUsdPerMillion };
  if (cachedInputNanoUsdPerMillion !== undefined) price.cachedInputNanoUsdPerMillion = cachedInputNanoUsdPerMillion;
  return price;
}

function checkId(id: string, kind: "provider" | "model", maxBytes: number): void {
  if (id.length === 0 || Buffer.byteLength(id) > maxBytes) throw new Error(`invalid pricing ${kind} ID length`);
}

// The schema determines the value type at each position, so nesting is bounded by the table shape.
class PricingParser {
  private offset = 0;
  private readonly whitespace = /[ \t\r\n]*/y;

  constructor(private readonly source: string) {}

  object<T>(readValue: (key: string) => T): Record<string, T> {
    this.expect("{");
    const fields: Record<string, T> = Object.create(null);
    if (this.take("}")) return fields;
    do {
      const token = this.match(/"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"/y);
      if (token === undefined) throw new Error("expected pricing property name");
      const key: string = JSON.parse(token);
      if (/[\uD800-\uDFFF]/u.test(key)) throw new Error("unpaired surrogate in pricing property name");
      if (Object.hasOwn(fields, key)) throw new Error("duplicate pricing property");
      this.expect(":");
      fields[key] = readValue(key);
    } while (this.take(","));
    this.expect("}");
    return fields;
  }

  integer(): number {
    const token = this.match(/(?:0|[1-9][0-9]*)(?=[ \t\r\n,}])/y);
    if (token === undefined) throw new Error("expected nonnegative pricing integer");
    const value = Number(token);
    if (!Number.isSafeInteger(value)) throw new Error("pricing integer exceeds 2^53-1");
    return value;
  }

  end(): void {
    this.skipWhitespace();
    if (this.offset !== this.source.length) throw new Error("unexpected data after pricing table");
  }

  private expect(token: string): void {
    if (!this.take(token)) throw new Error(`expected '${token}' in pricing table`);
  }

  private take(token: string): boolean {
    this.skipWhitespace();
    if (this.source[this.offset] !== token) return false;
    this.offset++;
    return true;
  }

  private match(pattern: RegExp): string | undefined {
    this.skipWhitespace();
    pattern.lastIndex = this.offset;
    const result = pattern.exec(this.source);
    if (!result) return undefined;
    this.offset = pattern.lastIndex;
    return result[0];
  }

  private skipWhitespace(): void {
    this.whitespace.lastIndex = this.offset;
    this.whitespace.exec(this.source);
    this.offset = this.whitespace.lastIndex;
  }
}

type PricingJson = number | { [key: string]: PricingJson };

// RFC 8785 for the validated table types. Emit properties directly to preserve UTF-16 ordering
// for numeric IDs, which JSON.stringify(object) enumerates in numeric order.
function canonicalize(value: PricingJson): string {
  if (typeof value === "number") return JSON.stringify(value);
  return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonicalize(value[key])}`).join(",")}}`;
}
