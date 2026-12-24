import { useEffect, useRef } from 'react';
import { Plus, SlidersHorizontal, Square, Zap } from 'lucide-react';
import { BookIcon, ChartIcon, SendIcon, SparkleIcon } from '@/components/common/studio-icons';
import { cn } from 'cn';
import { MODES } from '@/data/options';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Textarea } from '@/components/ui/textarea';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip';

interface PromptComposerProps {
  value: string;
  onChange: (value: string) => void;
  onSubmit: () => void;
  onStop?: () => void;
  streaming?: boolean;
  /** Runtime capabilities advertise cancel; missing/false hides the stop action (fail closed). */
  cancelSupported?: boolean;
  variant?: 'home' | 'session';
  mode: string;
  onModeChange: (mode: string) => void;
  placeholder?: string;
  className?: string;
}

const TOOL_BUTTONS: { icon: React.ComponentType<{ size?: number; className?: string }>; label: string; panel: 'attach' | 'skills' | 'params' }[] = [
  { icon: Plus, label: '添加附件', panel: 'attach' },
  { icon: Zap, label: '选择技能', panel: 'skills' },
  { icon: SlidersHorizontal, label: '参数设置', panel: 'params' },
];

const MODE_ICONS: Record<string, React.ComponentType<{ size?: number; className?: string }>> = {
  general: SparkleIcon,
  auto: Zap,
  knowledge: BookIcon,
  analysis: ChartIcon,
};

export function PromptComposer({
  value,
  onChange,
  onSubmit,
  onStop,
  streaming = false,
  cancelSupported = false,
  variant = 'home',
  mode,
  onModeChange,
  placeholder = '输入消息…',
  className,
}: PromptComposerProps) {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const isSession = variant === 'session';

  // ⌘J 之后聚焦输入框
  useEffect(() => {
    const focus = () => textareaRef.current?.focus();
    window.addEventListener('studio:focus-composer', focus);
    return () => window.removeEventListener('studio:focus-composer', focus);
  }, []);

  // 自适应高度（最多 8 行）
  useEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = 'auto';
    el.style.height = `${Math.min(el.scrollHeight, 26 * 8)}px`;
  }, [value]);

  const canSend = value.trim().length > 0 && !streaming;
  const currentMode = MODES.find((item) => item.id === mode) ?? MODES[0];

  return (
    <div
      className={cn('prompt-ring', className)}
      data-state={streaming ? 'streaming' : 'idle'}
      data-variant={variant}
    >
      <div
        className={cn(
          'relative z-[2] rounded-[17px] px-4 py-3',
          isSession ? 'bg-[var(--input-bg)]' : 'bg-[var(--card-bg)]',
        )}
      >
        <Textarea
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
          aria-label="输入消息"
          className="field-sizing-fixed min-h-[84px] resize-none rounded-none border-0 bg-transparent px-0 py-0 text-[15px] leading-[26px] shadow-none focus-visible:ring-0"
        />

        <div className="mt-3 flex items-end justify-between gap-2">
          <TooltipProvider delayDuration={200}>
            <div className="flex min-h-8 flex-wrap items-center gap-2">
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <Button variant="outline" size="pill" disabled title="模式选择尚未接入">
                    {(() => {
                      const Icon = MODE_ICONS[currentMode.id] ?? SparkleIcon;
                      return <Icon size={16} />;
                    })()}
                    {currentMode.label}
                  </Button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="w-[200px]">
                  {MODES.map((item) => (
                    <DropdownMenuItem key={item.id} onSelect={() => onModeChange(item.id)}>
                      <span className="min-w-0 flex-1">
                        <span className="block">{item.label}</span>
                        <span className="block text-[12px] leading-[18px] text-muted-foreground">
                          {item.hint}
                        </span>
                      </span>
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>

              {TOOL_BUTTONS.map(({ icon: Icon, label }) => (
                <Tooltip key={label}>
                  <TooltipTrigger asChild>
                    <Button
                      variant="outline"
                      size="icon-sm"
                      aria-label={label}
                      disabled title={`${label}尚未接入`}
                    >
                      <Icon className="size-4" />
                    </Button>
                  </TooltipTrigger>
                  <TooltipContent>{label}</TooltipContent>
                </Tooltip>
              ))}
            </div>

            <div className="flex items-center gap-2">
              {streaming && cancelSupported ? (
                <Button variant="dark" size="icon-sm" onClick={onStop} aria-label="停止生成" title="取消当前请求并停止接收更新">
                  <Square className="size-3 fill-current" />
                </Button>
              ) : (
                <Button
                  variant="dark"
                  size="icon-sm"
                  onClick={onSubmit}
                  disabled={!canSend}
                  aria-label="发送"
                >
                  <SendIcon size={16} />
                </Button>
              )}
            </div>
          </TooltipProvider>
        </div>

      </div>
    </div>
  );
}
