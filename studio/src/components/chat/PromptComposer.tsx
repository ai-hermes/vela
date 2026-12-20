import { useEffect, useRef, useState } from 'react';
import { Paperclip, Plus, SlidersHorizontal, Square, Zap } from 'lucide-react';
import { BookIcon, ChartIcon, SendIcon, SparkleIcon } from '@/components/common/studio-icons';
import { cn } from 'cn';
import { MODES } from '@/data/mock';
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
  variant = 'home',
  mode,
  onModeChange,
  placeholder = '发送你的问题，@ 键可唤起技能',
  className,
}: PromptComposerProps) {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const isSession = variant === 'session';
  const [panel, setPanel] = useState<'attach' | 'skills' | 'params' | null>(null);
  const [files, setFiles] = useState<string[]>([]);
  const [temperature, setTemperature] = useState('0.7');
  const [maxTokens, setMaxTokens] = useState('4096');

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
                  <Button variant="outline" size="pill" title={currentMode.hint}>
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

              {TOOL_BUTTONS.map(({ icon: Icon, label, panel: target }) => (
                <Tooltip key={label}>
                  <TooltipTrigger asChild>
                    <Button
                      variant="outline"
                      size="icon-sm"
                      aria-label={label}
                      aria-pressed={panel === target}
                      onClick={() => setPanel(panel === target ? null : target)}
                    >
                      <Icon className="size-4" />
                    </Button>
                  </TooltipTrigger>
                  <TooltipContent>{label}</TooltipContent>
                </Tooltip>
              ))}
            </div>

            <div className="flex items-center gap-2">
              {streaming ? (
                <Button variant="dark" size="icon-sm" onClick={onStop} aria-label="停止接收" title="停止接收更新，服务端任务继续执行；刷新会话可恢复">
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

        {panel === 'attach' && (
          <div className="mt-3 rounded-lg border border-border bg-muted p-3">
            <div className="flex items-center justify-between gap-2 text-[13px] text-muted-foreground">
              <span>附件（演示）</span>
              <label className="inline-flex cursor-pointer items-center gap-1 rounded-md border border-border bg-card px-2 py-1 text-xs text-foreground hover:bg-accent">
                <Paperclip className="size-3.5" />
                选择文件
                <input
                  type="file"
                  multiple
                  className="sr-only"
                  onChange={(event) => {
                    const names = [...(event.target.files ?? [])].map((f) => f.name);
                    setFiles((prev) => [...prev, ...names]);
                  }}
                />
              </label>
            </div>
            {files.length > 0 && (
              <ul className="mt-2 flex flex-col gap-1 text-[13px] text-foreground">
                {files.map((name, index) => (
                  <li key={`${name}-${index}`} className="flex items-center justify-between gap-2">
                    <span className="truncate">{name}</span>
                    <button
                      type="button"
                      aria-label={`移除 ${name}`}
                      onClick={() => setFiles((prev) => prev.filter((_, i) => i !== index))}
                      className="text-muted-foreground hover:text-foreground"
                    >
                      移除
                    </button>
                  </li>
                ))}
              </ul>
            )}
          </div>
        )}

        {panel === 'skills' && (
          <div className="mt-3 rounded-lg border border-border bg-muted p-3 text-[13px] text-muted-foreground">
            技能选择器（演示）：点击技能市场的卡片即可安装；后续会把已安装技能列在这里。
          </div>
        )}

        {panel === 'params' && (
          <div className="mt-3 grid grid-cols-2 gap-3 rounded-lg border border-border bg-muted p-3">
            <label className="flex flex-col gap-1 text-[12px] text-muted-foreground">
              Temperature
              <input
                value={temperature}
                onChange={(event) => setTemperature(event.target.value)}
                className="h-8 rounded-lg border border-border bg-card px-2 text-[13px] text-foreground"
                inputMode="decimal"
              />
            </label>
            <label className="flex flex-col gap-1 text-[12px] text-muted-foreground">
              Max tokens
              <input
                value={maxTokens}
                onChange={(event) => setMaxTokens(event.target.value)}
                className="h-8 rounded-lg border border-border bg-card px-2 text-[13px] text-foreground"
                inputMode="numeric"
              />
            </label>
          </div>
        )}
      </div>
    </div>
  );
}
