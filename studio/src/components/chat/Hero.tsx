import type { Agent } from '@/data/types';

interface HeroProps {
  agent: Agent;
}

/** 首页 Hero：装饰星点 + 72px 头像 + 24px/32px w300 标题 + 14px/22px 副标题 */
export function Hero({ agent }: HeroProps) {
  return (
    <div className="flex flex-col items-center">
      <div className="relative mb-[12px] flex h-[117px] w-[223px] items-start justify-center pt-[45px]">
        {/* 装饰星点 */}
        <svg
          className="pointer-events-none absolute top-[8px] left-[18px] text-[#0e7490]"
          width="14"
          height="14"
          viewBox="0 0 14 14"
          fill="none"
        >
          <path
            d="M7 0l1.4 4.2L12.6 5.6 8.9 7.9 10.2 12.4 7 9.8 3.8 12.4 5.1 7.9 1.4 5.6 5.6 4.2z"
            fill="currentColor"
            opacity="0.55"
          />
        </svg>
        <svg
          className="pointer-events-none absolute top-[26px] right-[14px] text-[#5f6672]"
          width="16"
          height="16"
          viewBox="0 0 16 16"
          fill="none"
        >
          <path
            d="M8 1l1.6 4.8L14.4 7.4 10.2 9.9 11.6 14.6 8 11.8 4.4 14.6 5.8 9.9 1.6 7.4 6.4 5.8z"
            stroke="currentColor"
            strokeWidth="1"
          />
        </svg>
        <div className="h-[72px] w-[72px] shrink-0 overflow-hidden rounded-full border-[0.5px] border-black/10 bg-white">
          <div
            className="flex h-full w-full items-center justify-center text-[28px] font-medium text-white"
            style={{ backgroundColor: agent.accent }}
          >
            {agent.avatarText}
          </div>
        </div>
      </div>

      <div className="flex w-full items-center justify-center px-[100px] text-[24px] leading-[32px] font-light text-[#0c0d0e]">
        <span className="truncate">{agent.name}</span>
      </div>
      <p className="mt-[4px] text-[14px] leading-[22px] font-light text-[#5f6672]">
        {agent.description}
      </p>
    </div>
  );
}
