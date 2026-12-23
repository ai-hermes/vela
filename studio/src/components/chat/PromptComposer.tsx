import { useEffect, useRef } from 'react';
import { Square } from 'lucide-react';
import { SendIcon } from '@/components/common/studio-icons';
import { cn } from 'cn';
import { Button } from '@/components/ui/button';
import { Textarea } from '@/components/ui/textarea';

interface PromptComposerProps {
  value: string;
  onChange: (value: string) => void;
  onSubmit: () => void;
  onStop?: () => void;
  streaming?: boolean;
  /** Runtime capabilities advertise cancel; missing/false hides the stop action (fail closed). */
  cancelSupported?: boolean;
  variant?: 'home' | 'session';
  placeholder?: string;
  className?: string;
}

export function PromptComposer({
  value,
  onChange,
  onSubmit,
  onStop,
  streaming = false,
  cancelSupported = false,
  variant = 'home',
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

        <div className="mt-3 flex items-end justify-end gap-2">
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

      </div>
    </div>
  );
}
