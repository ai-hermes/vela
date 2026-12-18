import { Badge, type BadgeProps } from './ui/badge';
import type { RequestStatus } from '../api/types';

const STATUS_LABEL: Record<RequestStatus, string> = {
  queued: '排队中',
  admitted: '运行中',
  completed: '已完成',
  failed: '失败',
};

const STATUS_VARIANT: Record<RequestStatus, NonNullable<BadgeProps['variant']>> = {
  queued: 'warning',
  admitted: 'secondary',
  completed: 'success',
  failed: 'destructive',
};

export function statusLabel(status: RequestStatus | string): string {
  return STATUS_LABEL[status as RequestStatus] ?? status;
}

export function StatusBadge({ status }: { status: RequestStatus | string }) {
  const variant = STATUS_VARIANT[status as RequestStatus] ?? 'outline';
  return <Badge variant={variant}>{statusLabel(status)}</Badge>;
}
