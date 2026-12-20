import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Bell, Globe, Settings, Sparkles } from 'lucide-react';
import { useAuthStore } from '@/stores/auth';
import { useChatStore } from '@/stores/chat';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SidebarMenu, SidebarMenuButton, SidebarMenuItem } from '@/components/ui/sidebar';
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
  const navigate = useNavigate();

  return (
    <>
      <SidebarMenu>
        <SidebarMenuItem>
          <SidebarMenuButton
            onClick={() => setOpen(true)}
            tooltip="数据源与账号"
            aria-label="数据源与账号"
            className="h-9"
          >
            <Avatar className="size-6">
              <AvatarFallback className="bg-[var(--brand-extra-light)] text-[12px] font-medium text-primary">
                我
              </AvatarFallback>
            </Avatar>
            <span className="truncate group-data-[collapsible=icon]:hidden">Vela 用户</span>
            <Badge
              variant="secondary"
              className="ml-auto shrink-0 group-data-[collapsible=icon]:hidden"
            >
              {mode === 'vela' ? (tenantId ?? 'Vela') : '演示数据'}
            </Badge>
          </SidebarMenuButton>
        </SidebarMenuItem>

        {!collapsed && (
          <SidebarMenuItem className="flex items-center justify-end">
            <Button
              variant="ghost"
              size="icon-sm"
              aria-label="智能体设置"
              title="技能市场"
              onClick={() => navigate('/skills')}
            >
              <Sparkles className="size-[18px]" />
            </Button>
            <Button
              variant="ghost"
              size="icon-sm"
              aria-label="通知"
              title="定时任务"
              onClick={() => navigate('/scheduled')}
            >
              <Bell className="size-[18px]" />
            </Button>
            <Button
              variant="ghost"
              size="icon-sm"
              aria-label="设置"
              title="数据源与账号"
              onClick={() => setOpen(true)}
            >
              <Settings className="size-[18px]" />
            </Button>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="ghost" size="icon-sm" aria-label="语言">
                  <Globe className="size-[18px]" />
                  <span className="text-[12px]">CN</span>
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuLabel>语言</DropdownMenuLabel>
                <DropdownMenuSeparator />
                <DropdownMenuItem>简体中文</DropdownMenuItem>
                <DropdownMenuItem>English</DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </SidebarMenuItem>
        )}
      </SidebarMenu>

      <AccountDialog open={open} onOpenChange={setOpen} />
    </>
  );
}
