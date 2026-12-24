import type { RuntimeCapabilities } from '../api/types.ts';

/**
 * Runtime cancel support, following Runtime Protocol v2 §8 and Console:
 * `true` (v1), `"cooperative"` or `"abort"` mean supported; any other value,
 * missing capabilities, or a failed lookup fail closed.
 */
export function isCancelSupported(
  capabilities: RuntimeCapabilities | null | undefined,
): boolean {
  const cancel = capabilities?.features?.cancel;
  return cancel === true || cancel === 'cooperative' || cancel === 'abort';
}
