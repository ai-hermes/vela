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


export type AggregateBindingAction = 'suspend' | 'resume' | 'retire' | 'reset';

const ACTION_LABELS: Record<AggregateBindingAction, string> = {
  suspend: 'Suspend',
  resume: 'Resume',
  retire: 'Retire',
  reset: 'Reset',
};

export function bindingActionLabel(action: AggregateBindingAction): string {
  return ACTION_LABELS[action];
}

/** Actions that are safe/meaningful for a binding state (empty = in progress). */
export function availableBindingActions(state: string): AggregateBindingAction[] {
  switch (state) {
    case 'active':
      return ['suspend', 'retire', 'reset'];
    case 'suspended':
      return ['resume', 'retire', 'reset'];
    case 'failed':
      return ['retire', 'reset'];
    case 'retired':
      return ['reset'];
    default:
      return [];
  }
}

export function bindingActionDisabledReason(state: string): string {
  if (state === 'provisioning' || state === 'deleting') {
    return `aggregate 正在 ${state}，暂不可执行生命周期操作`;
  }
  return '当前状态不可执行该操作';
}

export function bindingActionConfirm(
  action: AggregateBindingAction,
  binding: { aggregateId: string; state: string },
): string {
  switch (action) {
    case 'suspend':
      return `确定 Suspend aggregate「${binding.aggregateId}」？Suspend 要求没有在途请求（queued/admitted），会先 prepare-sleep 再挂起 Actor，后续请求会自动唤醒。`;
    case 'resume':
      return `确定 Resume aggregate「${binding.aggregateId}」？会重新唤醒 Actor 并校验 UID/Harness。`;
    case 'retire':
      return `确定 Retire aggregate「${binding.aggregateId}」？会删除 Substrate Actor 并保留 binding 历史；此操作不可撤销（可之后 Reset 重新 provision）。`;
    case 'reset':
      return `确定 Reset aggregate「${binding.aggregateId}」？会删除旧 Actor、递增 generation 并使用全新 harness 命名空间重新 provision；历史 binding 会保留。`;
  }
}

export function describeBindingActionError(
  action: AggregateBindingAction,
  error: unknown,
): string {
  const prefix = `${bindingActionLabel(action)} 失败`;
  if (error instanceof ApiError) {
    if (error.status === 401) {
      return `${prefix}：管理员会话无效或已过期（401），请重新登录 Admin`;
    }
    if (error.status === 403) {
      return `${prefix}：CSRF 校验失败或未授权（403）`;
    }
    if (error.status === 404) {
      return `${prefix}：Agent 或 aggregate 不存在（404）`;
    }
    if (error.status === 409) {
      if (error.message === 'aggregate has in-flight requests') {
        return `${prefix}：存在在途请求（queued/admitted），请等待完成后重试（409）`;
      }
      if (error.message === 'aggregate is not active') {
        return `${prefix}：aggregate 当前不是 active 状态（409）`;
      }
      if (error.message === 'aggregate is not suspended') {
        return `${prefix}：aggregate 当前不是 suspended 状态（409）`;
      }
      if (error.message === 'actor is busy') {
        return `${prefix}：Actor 仍在处理工作（actor is busy），请稍后重试（409）`;
      }
      if (error.message === 'aggregate state changed concurrently') {
        return `${prefix}：aggregate 状态已并发变化，请刷新后重试（409）`;
      }
      return `${prefix}：${error.message}（409）`;
    }
    if (error.status === 503) {
      return `${prefix}：服务暂不可用（503），请稍后重试`;
    }
    return `${prefix}（HTTP ${error.status}）：${error.message}`;
  }
  const message = error instanceof Error ? error.message : String(error);
  return `${prefix}：${message}`;
}
