import type { PendingInput, RunBudgetLimit, RunBudgetWait } from '../api/types.ts';
import type { ActionBuildResult } from './pendingInputs.ts';

export const budgetDimensions = [
  { charge: 'tokens', key: 'maxTokens', label: 'Token', unit: 'tokens' },
  { charge: 'costNanoUsd', key: 'maxCostNanoUsd', label: '成本', unit: 'nanoUSD' },
] as const;

export function formatBudgetAmount(key: keyof RunBudgetLimit, value?: number): string {
  if (value === undefined || !Number.isSafeInteger(value) || value < 0) return '—';
  const exact = value.toLocaleString('en-US');
  if (key === 'maxTokens') return `${exact} tokens`;
  const nano = BigInt(value);
  const dollars = (nano / 1_000_000_000n).toLocaleString('en-US');
  const fraction = String(nano % 1_000_000_000n).padStart(9, '0').replace(/0+$/, '');
  return `$${[dollars, fraction].filter(Boolean).join('.')} (${exact} nanoUSD)`;
}

type BudgetField = (typeof budgetDimensions)[number] & {
  limited: boolean;
  current: number;
  ceiling: number;
  minimum: number;
};

export function budgetFields(value: unknown): BudgetField[] | null {
  const wait = value as Partial<RunBudgetWait> | null;
  if (!Array.isArray(wait?.dimensions) || !wait.dimensions.length ||
      wait.dimensions.some((key) => !budgetDimensions.some(({ charge }) => charge === key))) return null;
  const fields: BudgetField[] = [];
  for (const dimension of budgetDimensions) {
    const { charge, key } = dimension;
    const limited = wait.dimensions.includes(charge);
    const current = wait.limit?.[key];
    const ceiling = wait.ceiling?.[key];
    const minimum = wait.minimum?.[key];
    if (!limited && current === undefined && ceiling === undefined && minimum === undefined) continue;
    if (current === undefined || !Number.isSafeInteger(current) || current <= 0 ||
        ceiling === undefined || !Number.isSafeInteger(ceiling) || ceiling < current ||
        (limited && (minimum === undefined || ceiling === current)) ||
        (minimum !== undefined && (!Number.isSafeInteger(minimum) || minimum <= 0 || minimum > ceiling))) return null;
    fields.push({ ...dimension, limited, current, ceiling, minimum: minimum ?? current });
  }
  return fields;
}

export function buildBudgetApproveAction(
  input: PendingInput,
  fields: BudgetField[],
  values: Partial<Record<keyof RunBudgetLimit, string>>,
): ActionBuildResult {
  if (!fields.some(({ key }) => values[key]?.trim())) return { ok: false, error: '请输入至少一个新上限。' };
  const limits: Partial<Record<keyof RunBudgetLimit, number>> = {};
  for (const { key, label, current, ceiling, minimum } of fields) {
    const text = values[key]?.trim();
    const selected = text ? Number(text) : current;
    if (text && (!/^\d+$/.test(text) || !Number.isSafeInteger(selected) || selected <= current)) {
      return { ok: false, error: `${label}新上限须为高于当前上限的整数。` };
    }
    if (selected < minimum || selected > ceiling) {
      return { ok: false, error: `${label}新上限须达到最小批准额度且不超过固定上界。` };
    }
    if (text) limits[key] = selected;
  }
  return { ok: true, action: { input, target: input.id, kind: 'approve', payload: { arguments: limits } } };
}
