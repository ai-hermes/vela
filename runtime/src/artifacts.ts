/**
 * Shared Runtime Protocol v2 §7.2 artifact-reference validation and rendering.
 *
 * `artifacts[]` carries references only: a required non-empty `uri` plus optional
 * `mediaType`/`name`/`size`/`digest`. One serialized item is bounded to `ARTIFACT_REF_MAX_BYTES`
 * UTF-8 bytes and a list to `ARTIFACTS_MAX_ITEMS` entries. The HTTP envelope and both adapters use
 * this module so ingress validation and GET exposure agree.
 */

import {
  ARTIFACT_REF_MAX_BYTES,
  ARTIFACTS_MAX_ITEMS,
  type ArtifactRef,
  type ProtocolJson,
} from "./protocol.js";

export interface ArtifactValidationResult {
  artifacts?: ArtifactRef[];
  error?: string;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

const ARTIFACT_FIELDS = new Set(["uri", "mediaType", "name", "size", "digest"]);

/**
 * Validate a §7.2 `artifacts[]` value. `context` prefixes error messages (`payload.artifacts` for
 * the `/input kind:"result"` payload, `artifacts` elsewhere). Returns normalized refs containing
 * only the allowed wire fields.
 */
export function validateArtifacts(value: unknown, context = "artifacts"): ArtifactValidationResult {
  if (!Array.isArray(value)) return { error: `${context} must be an array` };
  if (value.length > ARTIFACTS_MAX_ITEMS) {
    return { error: `${context} must contain at most ${ARTIFACTS_MAX_ITEMS} items` };
  }
  const artifacts: ArtifactRef[] = [];
  for (let index = 0; index < value.length; index += 1) {
    const item = value[index];
    const path = `${context}[${index}]`;
    if (!isPlainObject(item)) return { error: `${path} must be an object` };
    for (const key of Object.keys(item)) {
      if (!ARTIFACT_FIELDS.has(key)) return { error: `Unknown ${path} field: ${key}` };
    }
    if (typeof item.uri !== "string" || item.uri.length === 0) {
      return { error: `${path}.uri must be a non-empty string` };
    }
    for (const field of ["mediaType", "name", "digest"] as const) {
      if (item[field] !== undefined && typeof item[field] !== "string") {
        return { error: `${path}.${field} must be a string` };
      }
    }
    if (
      item.size !== undefined
      && (typeof item.size !== "number" || !Number.isFinite(item.size) || item.size < 0)
    ) {
      return { error: `${path}.size must be a non-negative number` };
    }
    let serialized: string | undefined;
    try {
      serialized = JSON.stringify(item);
    } catch {
      return { error: `${path} must be JSON-serializable` };
    }
    if (serialized === undefined) return { error: `${path} must be JSON-serializable` };
    if (Buffer.byteLength(serialized, "utf8") > ARTIFACT_REF_MAX_BYTES) {
      return { error: `${path} exceeds ${ARTIFACT_REF_MAX_BYTES} bytes when serialized` };
    }
    const ref: ArtifactRef = { uri: item.uri };
    if (item.mediaType !== undefined) ref.mediaType = item.mediaType as string;
    if (item.name !== undefined) ref.name = item.name as string;
    if (item.size !== undefined) ref.size = item.size as number;
    if (item.digest !== undefined) ref.digest = item.digest as string;
    artifacts.push(ref);
  }
  return { artifacts };
}

/** Validate stored/exposed artifacts; empty or invalid lists yield `undefined` so GET omits them. */
export function validatedArtifacts(value: unknown, context = "artifacts"): ArtifactRef[] | undefined {
  const result = validateArtifacts(value, context);
  if (result.error !== undefined || result.artifacts === undefined || result.artifacts.length === 0) {
    return undefined;
  }
  return result.artifacts;
}

/** Validate the optional §7.2 `artifacts` field of a `/input kind:"result"` payload. */
export function validateResultInputArtifacts(payload: unknown): ArtifactValidationResult {
  if (!isPlainObject(payload) || !Object.hasOwn(payload, "artifacts")) return {};
  return validateArtifacts(payload.artifacts, "payload.artifacts");
}

/** Validate the optional §4.5/§7.2 `artifacts` field of `call_agent` arguments. */
export function callAgentArtifactsError(args: unknown): string | undefined {
  if (!isPlainObject(args) || !Object.hasOwn(args, "artifacts")) return undefined;
  return validateArtifacts(args.artifacts, "artifacts").error;
}

/**
 * Render a `kind:"result"` `payload.output` for the model, preserving `artifacts[]` refs alongside
 * the output when present (they must not disappear from the model-visible tool result).
 */
export function renderResultOutputText(output: unknown, artifacts?: readonly ArtifactRef[]): string {
  if (artifacts !== undefined && artifacts.length > 0) {
    try {
      return JSON.stringify({ output, artifacts });
    } catch {
      return `${String(output)}\n${JSON.stringify(artifacts)}`;
    }
  }
  if (typeof output === "string") return output;
  try {
    const serialized = JSON.stringify(output);
    return serialized === undefined ? "null" : serialized;
  } catch {
    return String(output);
  }
}

/** Extract validated artifacts from a terminal result object (`{ artifacts: [...] }`), if any. */
export function extractResultArtifacts(value: unknown): ArtifactRef[] | undefined {
  let candidate = value;
  if (typeof candidate === "string") {
    try {
      candidate = JSON.parse(candidate);
    } catch {
      return undefined;
    }
  }
  if (!isPlainObject(candidate) || !Object.hasOwn(candidate, "artifacts")) return undefined;
  return validatedArtifacts(candidate.artifacts);
}

function artifactKey(ref: ArtifactRef): string {
  return JSON.stringify([
    ref.uri,
    ref.mediaType ?? null,
    ref.name ?? null,
    ref.size ?? null,
    ref.digest ?? null,
  ]);
}

/**
 * §7.2 aggregation: merge validated refs in arrival order, deduplicate identical refs, and keep
 * the first `ARTIFACTS_MAX_ITEMS` distinct refs. Invalid stored lists are ignored rather than
 * re-exposed; callers validate ingress before merging.
 */
export function mergeArtifacts(
  existing: unknown,
  incoming: readonly ArtifactRef[] | undefined,
): ArtifactRef[] {
  const merged: ArtifactRef[] = [];
  const seen = new Set<string>();
  const add = (ref: ArtifactRef): void => {
    if (merged.length >= ARTIFACTS_MAX_ITEMS) return;
    const key = artifactKey(ref);
    if (seen.has(key)) return;
    seen.add(key);
    merged.push(ref);
  };
  for (const ref of validatedArtifacts(existing) ?? []) add(ref);
  for (const ref of incoming ?? []) add(ref);
  return merged;
}

/**
 * Shape a submission view for `GET /submissions/:id`: expose only validated refs, omit when the
 * producer does not declare `features.artifacts`, and omit empty/invalid lists.
 */
export function projectArtifactsForResponse(
  record: Record<string, unknown>,
  supported: boolean,
): Record<string, unknown> {
  if (!isPlainObject(record) || !Object.hasOwn(record, "artifacts")) return record;
  const { artifacts: raw, ...rest } = record;
  if (!supported) return rest;
  const artifacts = validatedArtifacts(raw);
  return artifacts === undefined ? rest : { ...rest, artifacts };
}

/** Type-only helper so callers can keep `ProtocolJson` payloads readable. */
export type ArtifactJson = ProtocolJson;
