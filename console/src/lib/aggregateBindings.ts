import { ApiError } from '../api/client.ts';
import type { AggregateBindingState, IsolationPolicy } from '../api/types.ts';

export type BadgeVariant =
  | 'default'
  | 'secondary'
  | 'outline'
  | 'success'
  | 'warning'
  | 'destructive';

export interface AggregateBindingStateMeta {
  label: string;
  variant: BadgeVariant;
}

const STATE_META: Record<AggregateBindingState, AggregateBindingStateMeta> = {
  provisioning: { label: 'provisioning', variant: 'warning' },
  active: { label: 'active', variant: 'success' },
  suspended: { label: 'suspended', variant: 'outline' },
  deleting: { label: 'deleting', variant: 'outline' },
  failed: { label: 'failed', variant: 'destructive' },
  retired: { label: 'retired', variant: 'outline' },
};

/** Map a binding state to badge text/variant; unknown states degrade to outline. */
export function aggregateBindingStateMeta(state: string): AggregateBindingStateMeta {
  return STATE_META[state as AggregateBindingState] ?? { label: state || 'unknown', variant: 'outline' };
}

/** Treat missing or unknown isolationPolicy values as `shared`. */
export function normalizeIsolationPolicy(value: string | undefined | null): IsolationPolicy {
  return value === 'dedicated' ? 'dedicated' : 'shared';
}

/** Human-readable error message for the aggregate bindings admin endpoint. */
export function describeAggregateBindingsError(error: unknown): string {
  if (error instanceof ApiError && error.status === 401) {
    return '加载 aggregate bindings 失败：管理员 token 无效或未授权（401）';
  }
  if (error instanceof ApiError && error.status === 404) {
    return '加载 aggregate bindings 失败：Agent 不存在或不属于该租户（404）';
  }
  const message = error instanceof Error ? error.message : String(error);
  return `加载 aggregate bindings 失败：${message}`;
}
