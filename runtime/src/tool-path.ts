/**
 * Normalize a model-supplied file path exactly as pi-durable's base tools do, so every guard sees
 * the same path the tool will open. Kept beside the workspace boundary helpers because both the
 * coding-tool guard and `publish_artifact` must agree on it.
 */

const TOOL_UNICODE_SPACES = /[\u00A0\u2000-\u200A\u202F\u205F\u3000]/g;

export function normalizeToolPathInput(path: string): string {
  const normalized = path.replace(TOOL_UNICODE_SPACES, " ");
  return normalized.startsWith("@") ? normalized.slice(1) : normalized;
}
