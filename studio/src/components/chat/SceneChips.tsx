import { useState } from 'react';
import { ChevronDown } from 'lucide-react';
import { SCENE_CHIPS } from '@/data/mock';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';

/** 首页输入框下方的场景胶囊（知识检索 / 数据分析 / 文档撰写 / 创意生成） */
export function SceneChips() {
  const [selected, setSelected] = useState<Record<string, string>>({});

  return (
    <div className="mt-[24px] flex flex-wrap items-center justify-center gap-[8px]">
      {SCENE_CHIPS.map((chip) => (
        <DropdownMenu key={chip.id}>
          <DropdownMenuTrigger asChild>
            <button type="button" className="vs-mode-pill">
              <span>{chip.label}</span>
              <ChevronDown className="h-3 w-3 text-[#5f6672]" />
            </button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="center" className="min-w-[120px]">
            {chip.options.map((option) => (
              <DropdownMenuItem
                key={option}
                onSelect={() => setSelected((prev) => ({ ...prev, [chip.id]: option }))}
              >
                {option}
              </DropdownMenuItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
      ))}
      {Object.entries(selected).map(([id, option]) => (
        <span key={id} className="sr-only">
          {id}:{option}
        </span>
      ))}
    </div>
  );
}
