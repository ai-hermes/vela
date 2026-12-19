import { useLocation } from 'react-router-dom';
import { ChevronDown, Pencil, Share2, SlidersHorizontal, Users } from 'lucide-react';
import { AGENTS } from '@/data/mock';
import { useUiStore } from '@/stores/ui';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';

/**
 * 50px 顶部栏：仅在对话类页面（首页 / 会话页）出现，列表页不显示。
 */
export function AppHeader() {
  const location = useLocation();
  const agentId = useUiStore((s) => s.agentId);
  const agent = AGENTS.find((a) => a.id === agentId) ?? AGENTS[0];

  const isChatRoute = location.pathname === '/' || location.pathname.startsWith('/session/');
  if (!isChatRoute) return null;

  const isSession = location.pathname.startsWith('/session/');

  return (
    <header className="vs-header">
      <TooltipProvider delayDuration={200}>
        <div className="flex min-w-0 flex-1 items-center gap-[10px]">
          <button type="button" className="vs-header-pill" title={agent.name}>
            <span className="truncate">{agent.name}</span>
            <ChevronDown className="h-[14px] w-[14px] text-[#5f6672]" />
          </button>
          <Tooltip>
            <TooltipTrigger asChild>
              <button type="button" className="vs-header-pill" aria-label="编辑智能体">
                <Pencil className="h-4 w-4" />
              </button>
            </TooltipTrigger>
            <TooltipContent>编辑智能体</TooltipContent>
          </Tooltip>
          <Tooltip>
            <TooltipTrigger asChild>
              <button type="button" className="vs-header-pill" aria-label="协作成员">
                <Users className="h-4 w-4" />
              </button>
            </TooltipTrigger>
            <TooltipContent>协作成员</TooltipContent>
          </Tooltip>
          <Tooltip>
            <TooltipTrigger asChild>
              <button type="button" className="vs-header-pill" aria-label="会话设置">
                <SlidersHorizontal className="h-4 w-4" />
              </button>
            </TooltipTrigger>
            <TooltipContent>会话设置</TooltipContent>
          </Tooltip>
        </div>

        {isSession && (
          <button type="button" className="vs-header-pill px-[12px]">
            <Share2 className="h-4 w-4" />
            <span>分享</span>
          </button>
        )}
      </TooltipProvider>
    </header>
  );
}
