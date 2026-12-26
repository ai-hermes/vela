/**
 * Shared Runtime Protocol v2 §7.2 artifact-reference validation and rendering.
 *
 * `artifacts[]` carries references only: a required non-empty `uri` plus optional
 * `mediaType`/`name`/`size`/`digest`. One serialized item is bounded to `ARTIFACT_REF_MAX_BYTES`
 * UTF-8 bytes and a list to `ARTIFACTS_MAX_ITEMS` entries.
 *
 * Per decision L as revised by Q25 (`docs/agent-artifacts.md` §4), a producer may declare
 * `features.artifacts` only when `GET /submissions/:id` lists the artifacts that submission itself
 * published through `publish_artifact` and serves their bytes on the §4.2 content route. Refs
 * passed through `/input kind:"result"` and `call_agent` are validated here too, but they are
 * never aggregated into that published list, and model free text is never parsed as refs.
 */

import {
  ARTIFACT_REF_MAX_BYTES,
  ARTIFACTS_MAX_ITEMS,
  type ArtifactRef,
  type ProtocolJson,
  type ProtocolObject,
} from "./protocol.js";

export interface ArtifactValidationResult {
  artifacts?: ArtifactRef[];
  error?: string;
}

export interface ValidateArtifactsOptions {
  /**
   * Drop unknown item fields instead of rejecting them. Used for `call_agent` arguments so the
   * runtime is not stricter than the fixed §4.5 schema (which does not forbid extra item fields).
   */
  allowUnknownFields?: boolean;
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
export function validateArtifacts(
  value: unknown,
  context = "artifacts",
  options: ValidateArtifactsOptions = {},
): ArtifactValidationResult {
  if (!Array.isArray(value)) return { error: `${context} must be an array` };
  if (value.length > ARTIFACTS_MAX_ITEMS) {
    return { error: `${context} must contain at most ${ARTIFACTS_MAX_ITEMS} items` };
  }
  const artifacts: ArtifactRef[] = [];
  for (let index = 0; index < value.length; index += 1) {
    const item = value[index];
    const path = `${context}[${index}]`;
    if (!isPlainObject(item)) return { error: `${path} must be an object` };
    if (options.allowUnknownFields !== true) {
      for (const key of Object.keys(item)) {
        if (!ARTIFACT_FIELDS.has(key)) return { error: `Unknown ${path} field: ${key}` };
      }
    }
    if (typeof item.uri !== "string" || item.uri.length === 0) {
      return { error: `${path}.uri must be a non-empty string` };
    }
    const permissive = options.allowUnknownFields === true;
    for (const field of ["mediaType", "name", "digest"] as const) {
      if (item[field] !== undefined && typeof item[field] !== "string" && !permissive) {
        return { error: `${path}.${field} must be a string` };
      }
    }
    if (
      item.size !== undefined
      && (typeof item.size !== "number" || !Number.isFinite(item.size) || item.size < 0)
      && !permissive
    ) {
      return { error: `${path}.size must be a non-negative number` };
    }
    const ref: ArtifactRef = { uri: item.uri };
    if (typeof item.mediaType === "string") ref.mediaType = item.mediaType;
    if (typeof item.name === "string") ref.name = item.name;
    if (typeof item.size === "number" && Number.isFinite(item.size) && item.size >= 0) {
      ref.size = item.size;
    }
    if (typeof item.digest === "string") ref.digest = item.digest;
    let serialized: string | undefined;
    try {
      // Measure the normalized ref so dropped unknown fields can never trigger the size bound.
      serialized = JSON.stringify(ref);
    } catch {
      return { error: `${path} must be JSON-serializable` };
    }
    if (serialized === undefined) return { error: `${path} must be JSON-serializable` };
    if (Buffer.byteLength(serialized, "utf8") > ARTIFACT_REF_MAX_BYTES) {
      return { error: `${path} exceeds ${ARTIFACT_REF_MAX_BYTES} bytes when serialized` };
    }
    artifacts.push(ref);
  }
  return { artifacts };
}

/** Validate the optional §7.2 `artifacts` field of a `/input kind:"result"` payload. */
export function validateResultInputArtifacts(payload: unknown): ArtifactValidationResult {
  if (!isPlainObject(payload) || !Object.hasOwn(payload, "artifacts")) return {};
  return validateArtifacts(payload.artifacts, "payload.artifacts");
}

const PUBLISHED_URI_PATTERN = /^vela-runtime-artifact:[A-Za-z0-9_-]{1,64}$/;
const SHA256_DIGEST_PATTERN = /^sha256:[0-9a-f]{64}$/;

/**
 * Validate the artifacts a runtime exposes on `GET /submissions/:id` (D3a §4.1). Unlike a passed
 * through reference, a published runtime artifact always carries the measured `size` and
 * `digest`, and its `uri` uses the runtime-local scheme that the content endpoint resolves.
 */
export function validatePublishedArtifacts(value: unknown): ArtifactValidationResult {
  const checked = validateArtifacts(value, "artifacts");
  if (checked.error !== undefined) return checked;
  const artifacts = checked.artifacts ?? [];
  for (let index = 0; index < artifacts.length; index += 1) {
    const ref = artifacts[index]!;
    const path = `artifacts[${index}]`;
    if (ref.size === undefined || !Number.isSafeInteger(ref.size) || ref.size < 0) {
      return { error: `${path}.size must be a non-negative integer` };
    }
    if (ref.digest === undefined || !SHA256_DIGEST_PATTERN.test(ref.digest)) {
      return { error: `${path}.digest must be sha256:<64 lowercase hex>` };
    }
    if (!PUBLISHED_URI_PATTERN.test(ref.uri)) {
      return { error: `${path}.uri must use the vela-runtime-artifact scheme` };
    }
  }
  return { artifacts };
}

export interface CallAgentArgumentsResult {
  error?: string;
  /** Present when `arguments.artifacts` was supplied and normalized to §7.2 ref fields. */
  normalizedArguments?: ProtocolObject;
}

/**
 * Validate and normalize optional `call_agent` `arguments.artifacts`. Unlike `/input kind:"result"`,
 * extra item fields allowed by the fixed §4.5 schema are dropped rather than failing the tool call.
 */
export function normalizeCallAgentArguments(args: unknown): CallAgentArgumentsResult {
  if (!isPlainObject(args) || !Object.hasOwn(args, "artifacts")) return {};
  const checked = validateArtifacts(args.artifacts, "artifacts", { allowUnknownFields: true });
  if (checked.error !== undefined) return { error: checked.error };
  return {
    normalizedArguments: {
      ...(args as ProtocolObject),
      artifacts: (checked.artifacts ?? []) as unknown as ProtocolJson,
    },
  };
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
