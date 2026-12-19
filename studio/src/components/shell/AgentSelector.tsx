import { Check, ChevronDown } from 'lucide-react';
import type { Agent } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';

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
        <button
          type="button"
          className="vs-agent-pill"
          aria-label={`当前智能体：${agent.name}`}
          title={agent.name}
        >
          <span className="flex min-w-0 items-center gap-[8px]">
            <span
              className="flex h-[24px] w-[24px] shrink-0 items-center justify-center rounded-full text-[12px] font-medium text-white"
              style={{ backgroundColor: agent.accent }}
            >
              {agent.avatarText}
            </span>
            {!collapsed && (
              <span className="truncate text-[14px] leading-[21px] text-[#0c0d0e]">{agent.name}</span>
            )}
          </span>
          {!collapsed && <ChevronDown className="h-3 w-3 shrink-0 text-[#737a87]" />}
        </button>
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
            <span
              className="flex h-[24px] w-[24px] shrink-0 items-center justify-center rounded-full text-[12px] font-medium text-white"
              style={{ backgroundColor: item.accent }}
            >
              {item.avatarText}
            </span>
            <span className="min-w-0 flex-1">
              <span className="flex items-center gap-[6px]">
                <span className="truncate">{item.name}</span>
                {item.enabled === false && <span className="vs-tag">已停用</span>}
              </span>
              <span className="block truncate text-[12px] leading-[18px] text-[#8c8f8f]">
                {item.description}
              </span>
            </span>
            {item.id === agent.id && <Check className="h-4 w-4 shrink-0 text-[#3772ff]" />}
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
