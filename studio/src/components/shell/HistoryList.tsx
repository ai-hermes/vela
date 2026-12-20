import { useState } from 'react';
import { NavLink, useLocation } from 'react-router-dom';
import { Filter, Loader2, MoreHorizontal, Trash2 } from 'lucide-react';
import { HISTORY_FILTERS } from '@/data/options';
import type { Session } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  SidebarGroup,
  SidebarGroupLabel,
  SidebarMenu,
  SidebarMenuAction,
  SidebarMenuButton,
  SidebarMenuItem,
} from '@/components/ui/sidebar';

interface HistoryListProps {
  sessions: Session[];
}

export function HistoryList({ sessions }: HistoryListProps) {
  const filter = useUiStore((s) => s.historyFilter);
  const setFilter = useUiStore((s) => s.setHistoryFilter);
  const removeSession = useChatStore((s) => s.removeSession);
  const location = useLocation();
  const [pendingDelete, setPendingDelete] = useState<Session | null>(null);

  const visible = sessions.filter((session) => {
    if (filter === '进行中') return session.status === 'running';
    if (filter === '失败') return session.status === 'failed';
    return true;
  });

  return (
    <SidebarGroup className="min-h-0 flex-1 px-2 pt-2 group-data-[collapsible=icon]:hidden">
      <SidebarGroupLabel className="h-7 px-2 text-[12px] text-[var(--text-4)]">
        <span>历史对话</span>
        <span className="ml-auto flex items-center gap-1">
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="ghost" size="xs" className="h-6 px-2 text-[12px] font-normal">
                {filter}
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="min-w-[96px]">
              {HISTORY_FILTERS.map((item) => (
                <DropdownMenuItem key={item} onSelect={() => setFilter(item)}>
                  {item}
                </DropdownMenuItem>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
          <Button
            variant="ghost"
            size="icon-xs"
            aria-label="来源筛选"
            onClick={() => setFilter(filter === '全部' ? '进行中' : '全部')}
          >
            <Filter className="size-4" />
          </Button>
        </span>
      </SidebarGroupLabel>

      <SidebarMenu className="scrollbar min-h-[150px] flex-1 gap-0 overflow-y-auto">
        {visible.map((session) => (
          <SidebarMenuItem key={session.id} className="group/item relative">
            <SidebarMenuButton
              asChild
              isActive={location.pathname === `/session/${session.id}`}
              tooltip={session.title}
              className="h-[34px] pr-8"
            >
              <NavLink to={`/session/${session.id}`}>
                <span className="truncate">{session.title}</span>
                {session.status === 'failed' && (
                  <span
                    role="img"
                    aria-label="失败"
                    title="失败"
                    className="ml-auto flex size-4 shrink-0 items-center justify-center rounded-full bg-destructive text-[10px] leading-none font-bold text-white"
                  >
                    !
                  </span>
                )}
                {session.status === 'running' && (
                  <span className="ml-auto flex items-center gap-1 text-[11px] text-[var(--chart-4)]">
                    <Loader2 className="size-3.5 animate-spin" aria-hidden />
                    <span className="sr-only">进行中</span>
                  </span>
                )}
              </NavLink>
            </SidebarMenuButton>

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <SidebarMenuAction showOnHover aria-label="更多操作">
                  <MoreHorizontal className="size-4" />
                </SidebarMenuAction>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onSelect={() => setPendingDelete(session)}>
                  <Trash2 className="size-4" />
                  删除会话
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </SidebarMenuItem>
        ))}

        {visible.length === 0 && (
          <li className="px-2 py-3 text-[12px] leading-[18px] text-muted-foreground">
            没有符合筛选条件的会话
          </li>
        )}
      </SidebarMenu>

      <AlertDialog
        open={pendingDelete !== null}
        onOpenChange={(open) => {
          if (!open) setPendingDelete(null);
        }}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>删除会话？</AlertDialogTitle>
            <AlertDialogDescription>
              「{pendingDelete?.title}」会从当前列表移除，此操作无法撤销。
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>取消</AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (pendingDelete) removeSession(pendingDelete.id);
                setPendingDelete(null);
              }}
            >
              删除
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </SidebarGroup>
  );
}
