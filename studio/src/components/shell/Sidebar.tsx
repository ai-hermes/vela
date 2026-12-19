import { useEffect } from 'react';
import { NavLink, useNavigate } from 'react-router-dom';
import { Clock, LayoutGrid, PanelLeft, PanelLeftClose, Plus, Zap } from 'lucide-react';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { AgentSelector } from './AgentSelector';
import { HistoryList } from './HistoryList';
import { UserFooter } from './UserFooter';

const NAV_ITEMS = [
  { to: '/scheduled', label: '定时任务', icon: Clock },
  { to: '/artifacts', label: '产物中心', icon: LayoutGrid },
  { to: '/skills', label: '技能市场', icon: Zap },
] as const;

export function Sidebar() {
  const collapsed = useUiStore((s) => s.sidebarCollapsed);
  const toggleSidebar = useUiStore((s) => s.toggleSidebar);
  const agentId = useUiStore((s) => s.agentId);
  const agents = useChatStore((s) => s.agents);
  const sessions = useChatStore((s) => s.sessions);
  const navigate = useNavigate();

  const agent = agents.find((a) => a.id === agentId) ?? agents[0];

  // ⌘J / Ctrl+J → 新对话并聚焦输入框
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'j') {
        event.preventDefault();
        navigate('/');
        window.dispatchEvent(new CustomEvent('vs:focus-composer'));
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [navigate]);

  return (
    <div className="vs-sidebar-outer">
      <aside className="vs-sidebar" data-collapsed={collapsed}>
        {/* 顶部：智能体选择 + 折叠按钮 */}
        <div className="flex h-[60px] shrink-0 items-start px-[8px] py-[8px]">
          <div className="min-w-0 flex-1">
            {agent ? <AgentSelector agent={agent} collapsed={collapsed} /> : null}
          </div>
          <button
            type="button"
            onClick={toggleSidebar}
            aria-label={collapsed ? '展开侧栏' : '收起侧栏'}
            className="mt-[4px] flex h-[36px] w-[36px] shrink-0 items-center justify-center rounded-[8px] text-[#3b3d3d] transition-colors hover:bg-[#f2f2f2]"
          >
            {collapsed ? <PanelLeft className="h-4 w-4" /> : <PanelLeftClose className="h-4 w-4" />}
          </button>
        </div>

        {/* 新对话 */}
        <NavLink
          to="/"
          end
          title="新对话"
          className={`vs-nav-item vs-new-chat ${collapsed ? 'mx-[12px] w-auto justify-center px-0' : ''}`}
        >
          <span className="flex items-center gap-[8px]">
            <Plus className="h-[18px] w-[18px]" />
            {!collapsed && <span>新对话</span>}
          </span>
          {!collapsed && <span className="text-[12px] leading-[20px] text-[#737a87]">⌘ J</span>}
        </NavLink>

        {/* 导航 */}
        <nav className="flex flex-none flex-col gap-[4px] px-[12px] pb-[8px]">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            return (
              <NavLink key={item.to} to={item.to} className="vs-nav-item" title={item.label}>
                <Icon className="h-[18px] w-[18px]" />
                {!collapsed && <span>{item.label}</span>}
              </NavLink>
            );
          })}
        </nav>

        {/* 历史对话 */}
        {!collapsed && <HistoryList sessions={sessions} />}

        <div className="mt-auto flex-none">
          <UserFooter collapsed={collapsed} />
        </div>
      </aside>
    </div>
  );
}
