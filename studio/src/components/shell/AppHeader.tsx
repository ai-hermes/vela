import { useLocation } from 'react-router-dom';
import { cn } from 'cn';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { Badge } from '@/components/ui/badge';
import { SidebarTrigger } from '@/components/ui/sidebar';
import { ThemeToggle } from '@/components/theme-toggle';

/**
 * 顶部栏：对话类页面（首页 / 会话页）显示当前智能体；列表页在桌面端隐藏，
 * 只在移动端保留侧栏开关与主题切换。
 */
export function AppHeader() {
  const location = useLocation();
  const agentId = useUiStore((s) => s.agentId);
  const agents = useChatStore((s) => s.agents);
  const agent = agents.find((a) => a.id === agentId) ?? agents[0];

  const isChatRoute = location.pathname === '/' || location.pathname.startsWith('/session/');

  return (
    <header className={cn('app-header flex shrink-0 items-center gap-2.5', !isChatRoute && 'md:hidden')}>
      <SidebarTrigger className="md:hidden" aria-label="展开侧栏" />

      {isChatRoute && (
        <div className="flex min-w-0 flex-1 items-center gap-2.5">
          <span className="inline-flex h-8 max-w-[220px] items-center gap-1.5 rounded-full border border-[var(--line-2)] bg-card px-3 text-sm text-foreground">
            <span className="truncate">{agent?.name ?? 'Vela Studio'}</span>
            {agent?.isolationPolicy && (
              <Badge variant="secondary" className="text-[10px]">
                {agent.isolationPolicy === 'dedicated' ? '独立 Actor' : '共享 Actor'}
              </Badge>
            )}
          </span>
        </div>
      )}

      <div className="ml-auto flex items-center gap-2">
        <ThemeToggle />
      </div>
    </header>
  );
}
