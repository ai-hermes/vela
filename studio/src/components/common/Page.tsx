import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';

/** 列表页统一容器：24/40/32 padding + 1600px 居中列 */
export function PageContainer({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={cn('vs-page', className)}>
      <div className="mx-auto flex w-full max-w-[1600px] flex-col gap-[24px]">{children}</div>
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
    <div className="flex items-start justify-between gap-[16px]">
      <div className="flex flex-col gap-[12px]">
        <h1 className="vs-title">{title}</h1>
        {subtitle && <div className="vs-subtitle flex items-center gap-[8px]">{subtitle}</div>}
      </div>
      {actions}
    </div>
  );
}

export function EmptyState({
  title,
  action,
}: {
  title: ReactNode;
  action?: ReactNode;
}) {
  return (
    <div className="flex flex-col items-center gap-[14px] py-[40px]">
      <svg width="100" height="100" viewBox="0 0 100 100" fill="none" aria-hidden>
        <circle cx="50" cy="54" r="26" fill="#f1f3f5" />
        <circle cx="50" cy="54" r="26" stroke="#dde2e9" strokeDasharray="3 4" />
        <circle cx="42" cy="50" r="3" fill="#737a87" />
        <circle cx="58" cy="50" r="3" fill="#737a87" />
        <path d="M42 62c4 4 12 4 16 0" stroke="#737a87" strokeWidth="2" strokeLinecap="round" />
        <path d="M74 26l2 6 6 2-6 2-2 6-2-6-6-2 6-2z" fill="#0ac2cc" opacity="0.7" />
        <path d="M24 30l1.5 4.5L30 36l-4.5 1.5L24 42l-1.5-4.5L18 36l4.5-1.5z" fill="#3772ff" opacity="0.5" />
      </svg>
      <div className="flex items-center gap-[4px] text-[14px] leading-[24px] text-[#8c8f8f]">{title}</div>
      {action}
    </div>
  );
}
