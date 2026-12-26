/** Largest integer the control plane accepts for the two 32-bit dimensions. */
export const MAX_INT_QUOTA = 2_147_483_647;

/** JS safe integer bound for the bigint dailyTokens dimension. */
export const MAX_DAILY_TOKENS = Number.MAX_SAFE_INTEGER;

export type ParsedQuotaOverride =
  | { ok: true; value: number | null }
  | { ok: false; error: string };

/**
 * Parses one override input. An empty field resets the override to the global
 * default (null); otherwise the value must be a non-negative integer within
 * the control-plane limit.
 */
export function parseQuotaOverride(value: string, max: number): ParsedQuotaOverride {
  const trimmed = value.trim();
  if (trimmed === '') return { ok: true, value: null };
  if (!/^\d+$/.test(trimmed)) {
    return { ok: false, error: '请输入非负整数，留空表示恢复全局默认' };
  }
  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed > max) {
    return { ok: false, error: `请输入 0 到 ${max.toLocaleString('zh-CN')} 之间的整数` };
  }
  return { ok: true, value: parsed };
}

/** Usage ratio in percent, clamped to 100; null when the dimension is unlimited. */
export function quotaUsagePercent(used: number, limit: number): number | null {
  if (!Number.isFinite(limit) || limit <= 0) return null;
  return Math.min(100, (used / limit) * 100);
}

export function formatQuotaNumber(value: number): string {
  return value.toLocaleString('zh-CN');
}
