import type { ReactNode } from 'react';
import { cn } from 'cn';
import {
  Empty,
  EmptyContent,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';

/** 统一的空态插画：浅灰圆 + 星星点缀，替代原来只有 Inbox 图标的空态 */
export function EmptyIllustration({ className }: { className?: string }) {
  return (
    <svg
      width="120"
      height="120"
      viewBox="0 0 120 120"
      fill="none"
      aria-hidden
      className={cn('text-muted-foreground', className)}
    >
      <circle cx="60" cy="64" r="30" fill="var(--fill-2)" />
      <circle cx="60" cy="64" r="30" stroke="var(--line-2)" strokeDasharray="3 4" />
      <circle cx="50" cy="60" r="3" fill="var(--text-3)" />
      <circle cx="70" cy="60" r="3" fill="var(--text-3)" />
      <path d="M50 72c5 4 15 4 20 0" stroke="var(--text-3)" strokeWidth="2" strokeLinecap="round" />
      <path d="M88 32l2 6 6 2-6 2-2 6-2-6-6-2 6-2z" fill="var(--chart-4)" opacity="0.7" />
      <path d="M28 36l1.5 4.5L34 42l-4.5 1.5L28 48l-1.5-4.5L22 42l4.5-1.5z" fill="var(--primary)" opacity="0.5" />
    </svg>
  );
}

interface EmptyStateProps {
  title: ReactNode;
  action?: ReactNode;
  className?: string;
}

/** 页面级空态：插画 + 文案 + 可选操作 */
export function EmptyState({ title, action, className }: EmptyStateProps) {
  return (
    <Empty className={cn('py-10', className)}>
      <EmptyHeader>
        <EmptyMedia>
          <EmptyIllustration />
        </EmptyMedia>
        <EmptyTitle className="text-sm font-normal text-muted-foreground">{title}</EmptyTitle>
      </EmptyHeader>
      {action && <EmptyContent>{action}</EmptyContent>}
    </Empty>
  );
}
