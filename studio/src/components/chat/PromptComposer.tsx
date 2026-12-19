import { useEffect, useRef } from 'react';
import { ArrowUp, Plus, SlidersHorizontal, Square, Zap } from 'lucide-react';
import { MODES } from '@/data/mock';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';

interface PromptComposerProps {
  value: string;
  onChange: (value: string) => void;
  onSubmit: () => void;
  onStop?: () => void;
  streaming?: boolean;
  variant?: 'home' | 'session';
  mode: string;
  onModeChange: (mode: string) => void;
  placeholder?: string;
  className?: string;
}

export function PromptComposer({
  value,
  onChange,
  onSubmit,
  onStop,
  streaming = false,
  variant = 'home',
  mode,
  onModeChange,
  placeholder = '发送你的问题，@ 键可唤起技能',
  className,
}: PromptComposerProps) {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const isSession = variant === 'session';

  // ⌘J 之后聚焦输入框
  useEffect(() => {
    const focus = () => textareaRef.current?.focus();
    window.addEventListener('vs:focus-composer', focus);
    return () => window.removeEventListener('vs:focus-composer', focus);
  }, []);

  // 自适应高度（最多 8 行）
  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = 'auto';
    el.style.height = `${Math.min(el.scrollHeight, 26 * 8)}px`;
  }, [value]);

  const canSend = value.trim().length > 0 && !streaming;
  const currentMode = MODES.find((m) => m.id === mode) ?? MODES[0];

  return (
    <div
      className={cn('vs-prompt-ring', className)}
      data-state={streaming ? 'streaming' : 'idle'}
      data-variant={variant}
    >
      <div className="vs-prompt-surface" data-variant={variant}>
        <textarea
          ref={textareaRef}
          value={value}
          onChange={(event) => onChange(event.target.value)}
          onKeyDown={(event) => {
            // Enter 提交；Shift/修饰键换行；IME 组字中的 Enter 只确认候选（isComposing / keyCode 229）
            if (event.key !== 'Enter' || event.shiftKey || event.ctrlKey || event.metaKey || event.altKey) {
              return;
            }
            event.preventDefault();
            if (event.nativeEvent.isComposing || event.keyCode === 229 || event.repeat) return;
            if (canSend) onSubmit();
          }}
          placeholder={placeholder}
          rows={1}
          className="vs-editor block w-full resize-none bg-transparent outline-none placeholder:text-[#5f6672]"
        />

        <div className="mt-[12px] flex items-end justify-between gap-[8px]">
          <TooltipProvider delayDuration={200}>
            <div className="flex min-h-[32px] flex-wrap items-center gap-[8px]">
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button
                    type="button"
                    className={cn('vs-mode-pill', isSession && 'bg-[#f6f7f9]')}
                    title={currentMode.hint}
                  >
                    <span className="h-[16px] w-[16px] rounded-[4px] bg-[#0c0d0e]" />
                    <span>{currentMode.label}</span>
                    <svg width="10" height="10" viewBox="0 0 10 10" className="text-[#5f6672]">
                      <path
                        d="M2 4l3 3 3-3"
                        fill="none"
                        stroke="currentColor"
                        strokeWidth="1.2"
                        strokeLinecap="round"
                        strokeLinejoin="round"
                      />
                    </svg>
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="w-[200px]">
                  {MODES.map((item) => (
                    <DropdownMenuItem key={item.id} onSelect={() => onModeChange(item.id)}>
                      <span className="min-w-0 flex-1">
                        <span className="block">{item.label}</span>
                        <span className="block text-[12px] leading-[18px] text-[#666d77]">
                          {item.hint}
                        </span>
                      </span>
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>

              {[
                { icon: Plus, label: '添加附件' },
                { icon: Zap, label: '选择技能' },
                { icon: SlidersHorizontal, label: '参数设置' },
              ].map(({ icon: Icon, label }) => (
                <Tooltip key={label}>
                  <TooltipTrigger asChild>
                    <button
                      type="button"
                      aria-label={label}
                      className={cn('vs-toolbar-btn', isSession && 'bg-[#f6f7f9]')}
                    >
                      <Icon className="h-4 w-4" />
                    </button>
                  </TooltipTrigger>
                  <TooltipContent>{label}</TooltipContent>
                </Tooltip>
              ))}
            </div>

            <div className="flex items-center gap-[8px]">
              {streaming ? (
                <button
                  type="button"
                  onClick={onStop}
                  aria-label="停止生成"
                  className="vs-send-btn"
                >
                  <Square className="h-[12px] w-[12px] fill-current" />
                </button>
              ) : (
                <button
                  type="button"
                  onClick={onSubmit}
                  disabled={!canSend}
                  data-disabled={!canSend}
                  aria-label="发送"
                  className="vs-send-btn disabled:opacity-60"
                >
                  <ArrowUp className="h-4 w-4" />
                </button>
              )}
            </div>
          </TooltipProvider>
        </div>
      </div>
    </div>
  );
}
