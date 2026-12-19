import { useState } from 'react';
import { Bell, Globe, Settings, Sparkles } from 'lucide-react';
import { useAuthStore } from '@/stores/auth';
import { useChatStore } from '@/stores/chat';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { AccountDialog } from './AccountDialog';

interface UserFooterProps {
  collapsed?: boolean;
}

/**
 * 底部用户区：头像 + 姓名 + 数据源标记 + 图标组 + 语言。
 * 点击左侧区域打开「数据源与账号」面板（登录 Vela / 切回演示数据）。
 */
export function UserFooter({ collapsed = false }: UserFooterProps) {
  const [open, setOpen] = useState(false);
  const mode = useChatStore((s) => s.mode);
  const tenantId = useAuthStore((s) => s.tenantSession?.tenantId);

  return (
    <div className="mx-[12px] flex-none pb-[4px]">
      <div className="flex w-full items-center justify-between gap-[8px] rounded-[12px] py-[7px]">
        <button
          type="button"
          onClick={() => setOpen(true)}
          className="flex min-w-0 flex-1 items-center gap-[8px] rounded-[8px] pl-[8px] text-left transition-colors hover:bg-[#f1f1f1]"
          title="数据源与账号"
        >
          <span className="flex h-[24px] w-[24px] shrink-0 items-center justify-center rounded-full bg-[#e5ecff] text-[12px] font-medium text-[#2563eb]">
            我
          </span>
          {!collapsed && (
            <>
              <span className="truncate text-[12px] leading-[36px] text-[#0c0d0e]">Vela 用户</span>
              <span className="vs-tag shrink-0">
                {mode === 'vela' ? (tenantId ?? 'Vela') : '演示数据'}
              </span>
            </>
          )}
        </button>

        {!collapsed && (
          <div className="flex items-center">
            <button type="button" className="vs-footer-btn" aria-label="智能体设置">
              <Sparkles className="h-[18px] w-[18px]" />
            </button>
            <button type="button" className="vs-footer-btn" aria-label="通知">
              <Bell className="h-[18px] w-[18px]" />
            </button>
            <button type="button" className="vs-footer-btn" aria-label="设置">
              <Settings className="h-[18px] w-[18px]" />
            </button>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <button type="button" className="vs-footer-btn" aria-label="语言">
                  <span className="flex items-center gap-[2px] text-[14px] leading-[22px]">
                    <Globe className="h-[18px] w-[18px]" />
                    CN
                  </span>
                </button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuLabel>语言</DropdownMenuLabel>
                <DropdownMenuSeparator />
                <DropdownMenuItem>简体中文</DropdownMenuItem>
                <DropdownMenuItem>English</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        )}
      </div>

      <AccountDialog open={open} onOpenChange={setOpen} />
    </div>
  );
}
