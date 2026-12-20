import { useLayoutEffect, useRef, useState, type ReactNode } from 'react';
import { cn } from 'cn';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';

export interface UnderlineTabItem {
  value: string;
  label: ReactNode;
}

interface UnderlineTabsProps {
  items: UnderlineTabItem[];
  value: string;
  onValueChange: (value: string) => void;
  /** full：墨条与标签等宽；fixed：固定 20px */
  ink?: 'full' | 'fixed';
  className?: string;
}

/** 带滑动墨条的 Tabs（Radix Tabs + 自绘指示条） */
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
      <TabsList
        ref={listRef}
        className={cn('relative h-auto w-auto gap-6 bg-transparent p-0', className)}
      >
        {items.map((item) => (
          <TabsTrigger
            key={item.value}
            value={item.value}
            className="h-auto rounded-none border-0 bg-transparent px-0 py-2 text-[16px] leading-[24px] font-medium text-[var(--text-4)] shadow-none transition-colors hover:text-foreground data-[state=active]:bg-transparent data-[state=active]:text-foreground data-[state=active]:shadow-none"
          >
            {item.label}
          </TabsTrigger>
        ))}
        <span
          aria-hidden
          className="pointer-events-none absolute bottom-0 left-0 h-[3px] rounded-[10px] bg-foreground transition-all duration-200"
          style={{ transform: `translateX(${rect.left}px)`, width: rect.width }}
        />
      </TabsList>
    </Tabs>
  );
}
