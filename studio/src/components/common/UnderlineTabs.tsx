import { useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { cn } from '@/lib/utils';

export interface UnderlineTabItem {
  value: string;
  label: ReactNode;
}

interface UnderlineTabsProps {
  items: UnderlineTabItem[];
  value: string;
  onValueChange: (value: string) => void;
  /** full：墨条与标签等宽（首页模板区）；fixed：固定 20px（列表页） */
  ink?: 'full' | 'fixed';
  className?: string;
}

/** 带滑动墨条的 Tabs */
export function UnderlineTabs({
  items,
  value,
  onValueChange,
  ink = 'full',
  className,
}: UnderlineTabsProps) {
  const listRef = useRef<HTMLDivElement>(null);
  const [rect, setRect] = useState({ left: 0, width: 20 });

  useLayoutEffect(() => {
    const active = listRef.current?.querySelector<HTMLElement>('[data-state="active"]');
    if (!active) return;
    setRect({
      left: active.offsetLeft,
      width: ink === 'full' ? active.offsetWidth : 20,
    });
  }, [value, items, ink]);

  return (
    <Tabs value={value} onValueChange={onValueChange}>
      <TabsList ref={listRef} className={cn('gap-[24px]', className)}>
        {items.map((item) => (
          <TabsTrigger key={item.value} value={item.value}>
            {item.label}
          </TabsTrigger>
        ))}
        <span
          className="vs-ink"
          style={{ transform: `translateX(${rect.left}px)`, width: rect.width }}
        />
      </TabsList>
    </Tabs>
  );
}
