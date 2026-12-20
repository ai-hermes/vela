import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Bot, ChevronRight, Clock3, Languages, LogOut, Settings2, Sparkles } from 'lucide-react';
import { toast } from 'sonner';
import { useAuthStore } from '@/stores/auth';
import { useChatStore } from '@/stores/chat';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { AccountDialog } from './AccountDialog';

interface UserFooterProps {
  collapsed?: boolean;
}

/** Compact footer: account menu on the left, consistently sized shortcuts on the right. */
export function UserFooter({ collapsed = false }: UserFooterProps) {
  const [accountOpen, setAccountOpen] = useState(false);
  const [loggingOut, setLoggingOut] = useState(false);
  const displayName = useAuthStore((s) => s.displayName);
  const email = useAuthStore((s) => s.email);
  const tenantId = useAuthStore((s) => s.tenantSession?.tenantId);
  const logout = useAuthStore((s) => s.logout);
  const navigate = useNavigate();

  const signOut = async () => {
    setLoggingOut(true);
    try {
      await logout('tenant');
      useChatStore.getState().abort();
      useChatStore.setState({ agents: [], sessions: [], error: '请先登录。' });
      navigate('/');
      toast.success('已退出账号');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '退出失败，请重试');
    } finally {
      setLoggingOut(false);
    }
  };

  const shortcutClass = 'size-8 shrink-0 rounded-lg p-0 text-muted-foreground hover:text-foreground [&_svg]:size-[18px]';

  return (
    <>
      <div data-testid="user-footer" className="flex h-12 w-full min-w-0 items-center gap-1">
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <button
              type="button"
              aria-label="账号菜单"
              className={`flex h-10 min-w-0 items-center gap-2 rounded-xl px-2 text-left transition-colors hover:bg-sidebar-accent data-[state=open]:bg-sidebar-accent ${collapsed ? 'w-10 shrink-0 justify-center px-0' : 'flex-1'}`}
            >
              <Avatar className="size-6 shrink-0">
                <AvatarFallback className="bg-[var(--brand-extra-light)] text-xs font-medium text-primary">
                  <Bot className="size-4" aria-hidden="true" />
                </AvatarFallback>
              </Avatar>
              {!collapsed && <span className="truncate text-sm">{displayName ?? tenantId ?? '登录账号'}</span>}
            </button>
          </DropdownMenuTrigger>
          <DropdownMenuContent
            side={collapsed ? 'right' : 'top'}
            align="start"
            sideOffset={8}
            className="w-[min(280px,calc(100vw-24px))] rounded-2xl p-2 shadow-lg"
          >
            <DropdownMenuLabel className="mb-2 rounded-xl border border-border bg-muted/50 px-3 py-3 font-normal">
              <div className="truncate text-base font-semibold text-foreground">{displayName ?? tenantId ?? '尚未登录'}</div>
              <div className="mt-1 text-xs text-muted-foreground">{email ?? (tenantId ? `租户 ${tenantId} · Vela Studio` : '登录后使用真实 Agent 与对话历史')}</div>
            </DropdownMenuLabel>
            <DropdownMenuItem onSelect={() => setAccountOpen(true)} className="gap-3 rounded-lg py-2.5">
              <Settings2 className="size-4" />数据源与账号
              <ChevronRight className="ml-auto size-4" />
            </DropdownMenuItem>
            <DropdownMenuSub>
              <DropdownMenuSubTrigger className="gap-3 rounded-lg py-2.5">
                <Languages className="size-4" />切换语言
              </DropdownMenuSubTrigger>
              <DropdownMenuSubContent className="rounded-xl p-1">
                <DropdownMenuItem>简体中文 · 当前</DropdownMenuItem>
                <DropdownMenuItem disabled>English（暂未支持）</DropdownMenuItem>
              </DropdownMenuSubContent>
            </DropdownMenuSub>
            <DropdownMenuSeparator />
            <DropdownMenuItem onSelect={() => navigate('/skills')} className="gap-3 rounded-lg py-2.5">
              <Sparkles className="size-4" />技能市场
            </DropdownMenuItem>
            <DropdownMenuItem onSelect={() => navigate('/scheduled')} className="gap-3 rounded-lg py-2.5">
              <Clock3 className="size-4" />定时任务
            </DropdownMenuItem>
            {tenantId && (
              <>
                <DropdownMenuSeparator />
                <DropdownMenuItem
                  disabled={loggingOut}
                  onSelect={() => void signOut()}
                  className="gap-3 rounded-lg py-2.5 text-destructive focus:text-destructive"
                >
                  <LogOut className="size-4" />{loggingOut ? '正在退出…' : '退出账号'}
                </DropdownMenuItem>
              </>
            )}
          </DropdownMenuContent>
        </DropdownMenu>

        {!collapsed && (
          <div className="flex shrink-0 items-center gap-1">
            <Tooltip>
              <TooltipTrigger asChild>
                <Button variant="ghost" aria-label="技能市场" onClick={() => navigate('/skills')} className={shortcutClass}>
                  <Sparkles />
                </Button>
              </TooltipTrigger>
              <TooltipContent>技能市场</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button variant="ghost" aria-label="定时任务" onClick={() => navigate('/scheduled')} className={shortcutClass}>
                  <Clock3 />
                </Button>
              </TooltipTrigger>
              <TooltipContent>定时任务</TooltipContent>
            </Tooltip>
            <Tooltip>
              <TooltipTrigger asChild>
                <Button variant="ghost" aria-label="数据源与账号" onClick={() => setAccountOpen(true)} className={shortcutClass}>
                  <Settings2 />
                </Button>
              </TooltipTrigger>
              <TooltipContent>数据源与账号</TooltipContent>
            </Tooltip>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="ghost" aria-label="切换语言" className={`${shortcutClass} text-sm font-medium`}>CN</Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent side="top" align="end" className="rounded-xl">
                <DropdownMenuItem>简体中文 · 当前</DropdownMenuItem>
                <DropdownMenuItem disabled>English（暂未支持）</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        )}
      </div>
      <AccountDialog open={accountOpen} onOpenChange={setAccountOpen} />
    </>
  );
}
