import type { ReactNode } from 'react';
import { cn } from 'cn';
import {
  Empty,
  EmptyContent,
  EmptyHeader,
  EmptyMedia,
  EmptyTitle,
} from '@/components/ui/empty';

import { EmptyIllustration } from './studio-icons';
export { EmptyIllustration } from './studio-icons';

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
