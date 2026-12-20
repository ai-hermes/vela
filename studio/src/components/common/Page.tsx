import type { ReactNode } from 'react';
import { cn } from 'cn';

/** 列表页统一容器：24/40/32 padding + 1600px 居中列 */
export function PageContainer({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={cn('page', className)}>
      <div className="mx-auto flex w-full max-w-[1600px] flex-col gap-6">{children}</div>
    </div>
  );
}

export function PageHeader({
  title,
  subtitle,
  actions,
}: {
  title: string;
  subtitle?: ReactNode;
  actions?: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-start justify-between gap-4">
      <div className="flex flex-col gap-3">
        <h1 className="page-title">{title}</h1>
        {subtitle && <div className="page-subtitle flex flex-wrap items-center gap-2">{subtitle}</div>}
      </div>
      {actions}
    </div>
  );
}

export { EmptyState } from './EmptyState';
