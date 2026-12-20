import type { Agent } from '@/data/types';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';

interface HeroProps {
  agent: Agent;
}

/** 首页 Hero：装饰星点 + 72px 头像 + 24px/32px 轻字重标题 + 14px/22px 副标题 */
export function Hero({ agent }: HeroProps) {
  return (
    <div className="flex flex-col items-center">
      <div className="relative mb-3 flex h-[117px] w-[223px] items-start justify-center pt-[45px]">
        <svg
          className="pointer-events-none absolute top-[8px] left-[18px] text-[var(--chart-4)]"
          width="14"
          height="14"
          viewBox="0 0 14 14"
          fill="none"
          aria-hidden
        >
          <path
            d="M7 0l1.4 4.2L12.6 5.6 8.9 7.9 10.2 12.4 7 9.8 3.8 12.4 5.1 7.9 1.4 5.6 5.6 4.2z"
            fill="currentColor"
            opacity="0.55"
          />
        </svg>
        <svg
          className="pointer-events-none absolute top-[26px] right-[14px] text-[var(--text-disabled)]"
          width="16"
          height="16"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden
        >
          <path
            d="M8 1l1.6 4.8L14.4 7.4 10.2 9.9 11.6 14.6 8 11.8 4.4 14.6 5.8 9.9 1.6 7.4 6.4 5.8z"
            stroke="currentColor"
            strokeWidth="1"
          />
        </svg>
        <Avatar className="size-[72px] border border-black/10">
          <AvatarFallback
            className="text-[28px] font-medium text-white"
            style={{ backgroundColor: agent.accent }}
          >
            {agent.avatarText}
          </AvatarFallback>
        </Avatar>
      </div>

      <h1 className="flex w-full items-center justify-center px-[100px] text-[24px] leading-[32px] font-light text-foreground">
        <span className="truncate">{agent.name}</span>
      </h1>
      <p className="mt-1 text-[14px] leading-[22px] font-light text-muted-foreground">
        {agent.description}
      </p>
    </div>
  );
}
