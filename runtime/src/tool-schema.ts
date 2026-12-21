/**
 * Tool parameter schema canonicalization for pi-durable.
 *
 * pi-ai's `declarationsEqual` compares `JSON.stringify(toToolDeclaration(tool))`, so object key
 * order inside `parameters` is significant. PostgreSQL JSONB does not preserve input key order:
 * it orders object keys by UTF-8 byte length, then bytewise (`memcmp`). If a declaration is stored
 * in a JSONB column and read back on reopen, its schema keys come back in that JSONB order while
 * the registry's in-memory schema still has its original order, causing spurious
 * `toolsRemoved`/`toolsAdded` entries on every reopen.
 *
 * Canonicalizing registry schemas to the same deterministic order PostgreSQL JSONB uses makes the
 * desired declaration serialize identically to the stored one after a JSONB round-trip, without
 * changing any schema keyword or value. Arrays (including `required`, `enum`, `oneOf`, etc.) keep
 * their order; primitives, booleans and nulls are returned unchanged.
 */

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

type KeyEntry = {
  readonly key: string;
  readonly bytes: Buffer;
  readonly value: unknown;
};

function compareJsonbKeys(a: KeyEntry, b: KeyEntry): number {
  if (a.bytes.length !== b.bytes.length) return a.bytes.length - b.bytes.length;
  return Buffer.compare(a.bytes, b.bytes);
}

/**
 * Recursively rebuild a JSON Schema value with plain-object keys in PostgreSQL JSONB order.
 * Returns a fresh structure for objects/arrays and does not mutate `value`. Idempotent.
 */
export function canonicalizeJsonSchema<T>(value: T): T {
  if (Array.isArray(value)) {
    return value.map((item) => canonicalizeJsonSchema(item)) as T;
  }
  if (!isPlainObject(value)) return value;
  const entries: KeyEntry[] = Object.keys(value).map((key) => ({
    key,
    bytes: Buffer.from(key, "utf8"),
    value: canonicalizeJsonSchema(value[key]),
  }));
  entries.sort(compareJsonbKeys);
  const out: Record<string, unknown> = {};
  for (const entry of entries) out[entry.key] = entry.value;
  return out as T;
}

/** Return a shallow tool copy with canonical `parameters`; the input tool is not mutated. */
export function canonicalizeToolParameters<T extends { readonly parameters: object }>(tool: T): T {
  return { ...tool, parameters: canonicalizeJsonSchema(tool.parameters) };
}

/**
 * Return an extension copy whose tools have canonical `parameters`. Wraps are preserved unchanged;
 * wrapped tools in this runtime spread their base tool, so they inherit the canonical parameters.
 */
export function canonicalizeExtensionToolSchemas<
  T extends { readonly tools?: readonly { readonly parameters: object }[] },
>(extension: T): T {
  if (extension.tools === undefined || extension.tools.length === 0) return extension;
  return {
    ...extension,
    tools: extension.tools.map((tool) => canonicalizeToolParameters(tool)),
  };
}
