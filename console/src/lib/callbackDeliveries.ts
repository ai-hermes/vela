import { ApiError } from '../api/client.ts';
import type { CallbackDelivery, CallbackDeliveryStatus } from '../api/types.ts';

export type CallbackDeliveryBadgeVariant =
  | 'default'
  | 'secondary'
  | 'outline'
  | 'success'
  | 'warning'
  | 'destructive';

const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isCallbackDeliveryUUID(value: string): boolean {
  return UUID_PATTERN.test(value.trim());
}

export function validateCallbackDeliveryFilters(filters: {
  requestId?: string;
  endpointId?: string;
}): string | null {
  const requestId = filters.requestId?.trim() ?? '';
  if (requestId && !isCallbackDeliveryUUID(requestId)) {
    return 'requestId 必须是 UUID';
  }
  const endpointId = filters.endpointId?.trim() ?? '';
  if (endpointId && !isCallbackDeliveryUUID(endpointId)) {
    return 'endpointId 必须是 UUID';
  }
  return null;
}

export function callbackDeliveryStatusMeta(status: CallbackDeliveryStatus | string): {
  label: string;
  variant: CallbackDeliveryBadgeVariant;
} {
  switch (status) {
    case 'pending':
      return { label: 'pending', variant: 'warning' };
    case 'delivering':
      return { label: 'delivering', variant: 'secondary' };
    case 'delivered':
      return { label: 'delivered', variant: 'success' };
    case 'dead':
      return { label: 'dead', variant: 'destructive' };
    default:
      return { label: status || 'unknown', variant: 'outline' };
  }
}

export function describeCallbackDeliveriesError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401 || error.status === 403) {
      return '会话无效或已过期，请重新登录';
    }
    if (error.status === 400) {
      return `过滤参数无效（400）：${error.message}`;
    }
    if (error.status === 503) {
      return `回调投递服务暂不可用（503）：${error.message}`;
    }
    return `HTTP ${error.status}：${error.message}`;
  }
  if (error instanceof Error) return error.message;
  return String(error);
}

export function describeCallbackRedriveError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 409) {
      const message = error.message.toLowerCase();
      if (message.includes('disabled')) {
        return '重投失败：回调 endpoint 已禁用（409），请先在 admin 启用 endpoint';
      }
      if (message.includes('deleted')) {
        return '重投失败：回调 endpoint 已删除（409）';
      }
      if (message.includes('not dead')) {
        return '重投失败：该投递不是 dead 状态（409），请刷新列表';
      }
      return `重投失败（409）：${error.message}`;
    }
    if (error.status === 404) {
      return '重投失败：投递不存在或不属于当前租户（404）';
    }
    if (error.status === 403) {
      return '重投失败：CSRF 校验失败（403），请刷新会话后重试';
    }
    if (error.status === 401) {
      return '重投失败：会话无效或已过期（401），请重新登录';
    }
    if (error.status === 503) {
      return `重投失败：回调投递服务暂不可用（503）：${error.message}`;
    }
    return `重投失败（HTTP ${error.status}）：${error.message}`;
  }
  if (error instanceof Error) return `重投失败：${error.message}`;
  return `重投失败：${String(error)}`;
}

export function callbackRedriveConfirm(delivery: Pick<CallbackDelivery, 'id' | 'event' | 'requestId'>): string {
  return `确定重投回调投递 ${delivery.id}（${delivery.event} / request ${delivery.requestId}）？重投将保持同一 delivery id 并重置尝试次数。`;
}
