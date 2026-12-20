import { useLocation, useNavigate } from 'react-router-dom';
import { ChevronDown, Pencil, Share2, SlidersHorizontal, Users } from 'lucide-react';
import { cn } from 'cn';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { Button } from '@/components/ui/button';
import { Badge } from '@/components/ui/badge';
import { SidebarTrigger } from '@/components/ui/sidebar';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { ThemeToggle } from '@/components/theme-toggle';

/**
 * 顶部栏：对话类页面（首页 / 会话页）显示智能体操作；列表页在桌面端隐藏，
 * 只在移动端保留侧栏开关与主题切换。
 */
export function AppHeader() {
  const location = useLocation();
  const navigate = useNavigate();
  const agentId = useUiStore((s) => s.agentId);
  const agents = useChatStore((s) => s.agents);
  const agent = agents.find((a) => a.id === agentId) ?? agents[0];

  const isChatRoute = location.pathname === '/' || location.pathname.startsWith('/session/');
  const isSession = location.pathname.startsWith('/session/');

  return (
    <header className={cn('app-header flex shrink-0 items-center gap-2.5', !isChatRoute && 'md:hidden')}>
      <SidebarTrigger className="md:hidden" aria-label="展开侧栏" />

      {isChatRoute && (
        <TooltipProvider delayDuration={200}>
          <div className="flex min-w-0 flex-1 items-center gap-2.5">
            <Button variant="outline" size="pill" className="max-w-[220px]" title={agent.name}>
              <span className="truncate">{agent.name}</span>
              {agent.isolationPolicy && (
                <Badge variant="secondary" className="text-[10px]">
                  {agent.isolationPolicy === 'dedicated' ? '独立 Actor' : '共享 Actor'}
                </Badge>
              )}
              <ChevronDown className="size-3.5 opacity-70" />
            </Button>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="outline"
                  size="icon-sm"
                  aria-label="编辑智能体"
                  onClick={() => navigate('/')}
                >
                  <Pencil className="size-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>编辑智能体</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="outline"
                  size="icon-sm"
                  aria-label="协作成员"
                  onClick={() => navigate('/skills')}
                >
                  <Users className="size-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>协作成员</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="outline"
                  size="icon-sm"
                  aria-label="会话设置"
                  onClick={() => navigate('/scheduled')}
                >
                  <SlidersHorizontal className="size-4" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>会话设置</TooltipContent>
            </Tooltip>
          </div>
        </TooltipProvider>
      )}

      <div className="ml-auto flex items-center gap-2">
        {isSession && (
          <Button variant="outline" size="pill">
            <Share2 className="size-4" />
            分享
          </Button>
        )}
        <ThemeToggle />
      </div>
    </header>
  );
}
