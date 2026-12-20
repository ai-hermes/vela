import { useState } from 'react';
import { ChevronDown } from 'lucide-react';
import { SCENE_CHIPS } from '@/data/options';
import { Button } from '@/components/ui/button';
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
    <div className="mt-6 flex flex-wrap items-center justify-center gap-2">
      {SCENE_CHIPS.map((chip) => (
        <DropdownMenu key={chip.id}>
          <DropdownMenuTrigger asChild>
            <Button variant="outline" size="pill" className="font-normal">
              {chip.label}
              {selected[chip.id] && selected[chip.id] !== '全部' ? ` · ${selected[chip.id]}` : ''}
              <ChevronDown className="size-3 opacity-70" />
            </Button>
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
    </div>
  );
}
