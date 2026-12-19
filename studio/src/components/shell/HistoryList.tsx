import { useState } from 'react';
import { NavLink } from 'react-router-dom';
import { Filter, MoreHorizontal, Trash2 } from 'lucide-react';
import { HISTORY_FILTERS } from '@/data/mock';
import type { Session } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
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

interface HistoryListProps {
  sessions: Session[];
}

export function HistoryList({ sessions }: HistoryListProps) {
  const filter = useUiStore((s) => s.historyFilter);
  const setFilter = useUiStore((s) => s.setHistoryFilter);
  const removeSession = useChatStore((s) => s.removeSession);
  const [pendingDelete, setPendingDelete] = useState<Session | null>(null);

  const visible = sessions.filter((session) => {
    if (filter === '进行中') return session.status === 'running';
    if (filter === '失败') return session.status === 'failed';
    return true;
  });

  return (
    <div className="flex min-h-0 flex-1 flex-col pt-[8px]">
      <div className="flex h-[28px] shrink-0 items-center justify-between pr-[12px] pl-[8px] text-[12px] leading-[28px] font-medium text-[#666d77]">
        <span>历史对话</span>
        <span className="flex items-center gap-[4px]">
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button
                type="button"
                className="flex h-[24px] items-center gap-[4px] rounded-[6px] px-[8px] text-[12px] leading-[22px] font-normal text-[#42464e] transition-colors hover:bg-[#f1f1f1]"
              >
                {filter}
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="min-w-[96px]">
              {HISTORY_FILTERS.map((item) => (
                <DropdownMenuItem key={item} onSelect={() => setFilter(item)}>
                  {item}
                </DropdownMenuItem>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
          <button
            type="button"
            aria-label="来源筛选"
            onClick={() => setFilter(filter === '全部' ? '进行中' : '全部')}
            className="flex h-[24px] w-[24px] items-center justify-center rounded-[6px] text-[#42464e] transition-colors hover:bg-[#f1f1f1]"
          >
            <Filter className="h-4 w-4" />
          </button>
        </span>
      </div>

      <div className="vs-scroll mt-[4px] min-h-[150px] flex-1 overflow-y-auto px-[12px]">
        <ul className="flex flex-col">
          {visible.map((session) => (
            <li key={session.id} className="group relative">
              <NavLink to={`/session/${session.id}`} className="vs-history-item">
                <span className="min-w-0 flex-1 truncate">{session.title}</span>
                {session.status === 'failed' && (
                  <span
                    role="img"
                    aria-label="失败"
                    className="flex h-[16px] w-[16px] shrink-0 items-center justify-center rounded-full bg-[#d92d20] text-[10px] leading-none font-bold text-white"
                    title="失败"
                  >
                    !
                  </span>
                )}
                {session.status === 'running' && (
                  <span
                    role="img"
                    aria-label="进行中"
                    className="h-[8px] w-[8px] shrink-0 rounded-full bg-[#0e7490]"
                    title="进行中"
                  />
                )}
              </NavLink>
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button
                    type="button"
                    aria-label="更多操作"
                    className="absolute top-[5px] right-[4px] hidden h-[24px] w-[24px] items-center justify-center rounded-[6px] text-[#5f6672] group-hover:flex group-focus-within:flex hover:bg-[#f1f1f1]"
                  >
                    <MoreHorizontal className="h-4 w-4" />
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  <DropdownMenuItem onSelect={() => setPendingDelete(session)}>
                    <Trash2 className="h-4 w-4" />
                    删除会话
                  </DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
            </li>
          ))}
          {visible.length === 0 && (
            <li className="px-[8px] py-[12px] text-[12px] leading-[18px] text-[#666d77]">
              没有符合筛选条件的会话
            </li>
          )}
        </ul>
      </div>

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
    </div>
  );
}
