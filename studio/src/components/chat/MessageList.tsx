import { useState } from 'react';
import { Check, Copy, MoreHorizontal, ThumbsDown } from 'lucide-react';
import { toast } from 'sonner';
import type { AssistantMessage, Message, UserMessage } from '@/data/types';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { BlockRenderer, DividerWithText } from './blocks';

function UserMessageItem({ message }: { message: UserMessage }) {
  return (
    <div className="flex flex-col items-end pb-8">
      <div className="max-w-[80%] rounded-3xl bg-muted px-4 py-2 text-[15px] leading-[26px] whitespace-pre-wrap text-foreground">
        {message.text}
      </div>
      <div className="mt-1 flex items-center gap-2">
        <span className="text-[13px] leading-[22px] text-muted-foreground">{message.createdAt}</span>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button variant="ghost" size="icon-xs" aria-label="更多操作">
              <MoreHorizontal className="size-4" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem
              onSelect={() => {
                void navigator.clipboard.writeText(message.text).then(
                  () => toast.success('已复制问题'),
                  () => toast.error('复制失败'),
                );
              }}
            >
              复制问题
            </DropdownMenuItem>
            <DropdownMenuItem onSelect={() => toast('编辑问题（演示）')}>编辑问题</DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      </div>
    </div>
  );
}

function answerText(message: AssistantMessage): string {
  const answer = message.blocks.find((block) => block.type === 'answer');
  return answer && answer.type === 'answer' ? answer.markdown : '';
}

function AssistantMessageItem({ message }: { message: AssistantMessage }) {
  const [copied, setCopied] = useState(false);
  const [disliked, setDisliked] = useState(false);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(answerText(message));
      setCopied(true);
      toast.success('已复制到剪贴板');
      setTimeout(() => setCopied(false), 1500);
    } catch {
      toast.error('复制失败，请检查剪贴板权限');
    }
  };

  return (
    <div className="pb-8">
      <div className="flex flex-col gap-3">
        {message.blocks.map((block) => (
          <BlockRenderer key={block.id} block={block} />
        ))}
      </div>

      <div className="mt-2 flex items-center gap-2 text-[13px] leading-[22px] text-muted-foreground">
        <span>{message.createdAt}</span>
        {message.status === 'error' && <span className="text-destructive">生成失败</span>}
      </div>

      <div className="mt-1 flex items-center gap-2">
        <Tooltip>
          <TooltipTrigger asChild>
            <Button variant="ghost" size="icon-xs" onClick={() => void copy()} aria-label="复制">
              {copied ? <Check className="size-4 text-[var(--chart-2)]" /> : <Copy className="size-4" />}
            </Button>
          </TooltipTrigger>
          <TooltipContent>复制</TooltipContent>
        </Tooltip>
        <Tooltip>
          <TooltipTrigger asChild>
            <Button
              variant="ghost"
              size="icon-xs"
              onClick={() => setDisliked((value) => !value)}
              aria-pressed={disliked}
              aria-label="点踩"
              className={disliked ? 'text-destructive' : undefined}
            >
              <ThumbsDown className="size-4" />
            </Button>
          </TooltipTrigger>
          <TooltipContent>点踩</TooltipContent>
        </Tooltip>
      </div>

      {message.expiredNote && <DividerWithText text={message.expiredNote} />}
    </div>
  );
}

export function MessageList({ messages }: { messages: Message[] }) {
  return (
    <div className="flex flex-col">
      {messages.map((message) =>
        message.role === 'user' ? (
          <UserMessageItem key={message.id} message={message} />
        ) : (
          <AssistantMessageItem key={message.id} message={message} />
        ),
      )}
    </div>
  );
}
