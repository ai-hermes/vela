import { Check, ChevronDown } from 'lucide-react';
import type { Agent } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import { Badge } from '@/components/ui/badge';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SidebarMenuButton } from '@/components/ui/sidebar';

interface AgentSelectorProps {
  agent: Agent;
  collapsed?: boolean;
}

export function AgentSelector({ agent, collapsed = false }: AgentSelectorProps) {
  const agents = useChatStore((s) => s.agents);
  const setAgentId = useUiStore((s) => s.setAgentId);

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <SidebarMenuButton
          size="lg"
          tooltip={agent.name}
          aria-label={`当前智能体：${agent.name}`}
          className="h-9 min-w-0 flex-1 rounded-lg border border-[var(--line-2)] px-2"
        >
          <Avatar className="size-6">
            <AvatarFallback
              className="text-[12px] font-medium text-white"
              style={{ backgroundColor: agent.accent }}
            >
              {agent.avatarText}
            </AvatarFallback>
          </Avatar>
          <span className="truncate group-data-[collapsible=icon]:hidden">{agent.name}</span>
          <ChevronDown className="ml-auto size-3 shrink-0 opacity-70 group-data-[collapsible=icon]:hidden" />
        </SidebarMenuButton>
      </DropdownMenuTrigger>

      <DropdownMenuContent align="start" className="w-[260px]">
        <DropdownMenuLabel>切换智能体</DropdownMenuLabel>
        <DropdownMenuSeparator />
        {agents.map((item) => (
          <DropdownMenuItem
            key={item.id}
            disabled={item.enabled === false}
            onSelect={() => setAgentId(item.id)}
          >
            <Avatar className="size-6">
              <AvatarFallback
                className="text-[12px] font-medium text-white"
                style={{ backgroundColor: item.accent }}
              >
                {item.avatarText}
              </AvatarFallback>
            </Avatar>
            <span className="min-w-0 flex-1">
              <span className="flex items-center gap-1.5">
                <span className="truncate">{item.name}</span>
                {item.enabled === false && <Badge variant="outline">已停用</Badge>}
                {item.isolationPolicy && (
                  <Badge variant="secondary" className="text-[10px]">
                    {item.isolationPolicy === 'dedicated' ? '独立 Actor' : '共享 Actor'}
                  </Badge>
                )}
              </span>
              <span className="block truncate text-[12px] leading-[18px] text-muted-foreground">
                {item.description}
              </span>
            </span>
            {item.id === agent.id && <Check className="size-4 shrink-0 text-primary" />}
          </DropdownMenuItem>
        ))}
        {collapsed && <span className="sr-only">当前：{agent.name}</span>}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
