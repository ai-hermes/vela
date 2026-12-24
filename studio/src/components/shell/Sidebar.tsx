import { useEffect } from 'react';
import { NavLink, useLocation, useNavigate } from 'react-router-dom';
import { ArtifactIcon, ClockIcon, PlusIcon, ZapIcon } from '@/components/common/studio-icons';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { Kbd } from '@/components/ui/kbd';
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarRail,
  SidebarTrigger,
  useSidebar,
} from '@/components/ui/sidebar';
import { AgentSelector } from './AgentSelector';
import { HistoryList } from './HistoryList';
import { UserFooter } from './UserFooter';

const NAV_ITEMS = [
  { to: '/scheduled', label: '定时任务', icon: ClockIcon },
  { to: '/artifacts', label: '产物中心', icon: ArtifactIcon },
  { to: '/skills', label: '本地技能目录', icon: ZapIcon },
] as const;

export function AppSidebar() {
  const { state } = useSidebar();
  const collapsed = state === 'collapsed';
  const agentId = useUiStore((s) => s.agentId);
  const agents = useChatStore((s) => s.agents);
  const sessions = useChatStore((s) => s.sessions);
  const navigate = useNavigate();
  const location = useLocation();

  const agent = agents.find((item) => item.id === agentId) ?? agents[0];

  // ⌘J / Ctrl+J → 新对话并聚焦输入框
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'j') {
        event.preventDefault();
        navigate('/');
        window.dispatchEvent(new CustomEvent('studio:focus-composer'));
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [navigate]);

  return (
    <Sidebar collapsible="icon" className="border-r-0">
      <SidebarHeader className="h-[60px] justify-center px-2">
        <div className="flex w-full items-center gap-1">
          {agent ? (
            <AgentSelector agent={agent} collapsed={collapsed} />
          ) : (
            <div className="flex-1" />
          )}
          <SidebarTrigger
            className="hidden size-9 shrink-0 md:inline-flex"
            aria-label={collapsed ? '展开侧栏' : '收起侧栏'}
          />
        </div>
      </SidebarHeader>

      <SidebarContent className="gap-0">
        <SidebarGroup className="px-2 pb-2">
          <SidebarMenu className="gap-1">
            <SidebarMenuItem>
              <SidebarMenuButton
                asChild
                isActive={location.pathname === '/'}
                tooltip="新对话"
                className="h-9 justify-between"
              >
                <NavLink to="/" end>
                  <span className="flex items-center gap-2">
                    <PlusIcon size={18} />
                    <span className="group-data-[collapsible=icon]:hidden">新对话</span>
                  </span>
                  <Kbd className="group-data-[collapsible=icon]:hidden">⌘ J</Kbd>
                </NavLink>
              </SidebarMenuButton>
            </SidebarMenuItem>

            {NAV_ITEMS.map((item) => {
              const Icon = item.icon;
              return (
                <SidebarMenuItem key={item.to}>
                  <SidebarMenuButton
                    asChild
                    isActive={location.pathname.startsWith(item.to)}
                    tooltip={item.label}
                    className="h-9"
                  >
                    <NavLink to={item.to}>
                      <Icon size={18} />
                      <span className="group-data-[collapsible=icon]:hidden">{item.label}</span>
                    </NavLink>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              );
            })}
          </SidebarMenu>
        </SidebarGroup>

        <HistoryList sessions={sessions} />
      </SidebarContent>

      <SidebarFooter className="p-2">
        <UserFooter collapsed={collapsed} />
      </SidebarFooter>
      <SidebarRail />
    </Sidebar>
  );
}
