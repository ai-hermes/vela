import { useState } from 'react';
import { Check, Copy, MoreHorizontal, ThumbsDown } from 'lucide-react';
import type { AssistantMessage, Message, UserMessage } from '@/data/types';
import { BlockRenderer, DividerWithText } from './blocks';

function UserMessageItem({ message }: { message: UserMessage }) {
  return (
    <div className="flex flex-col items-end pb-[32px]">
      <div className="vs-msg-user max-w-[80%] whitespace-pre-wrap">{message.text}</div>
      <div className="mt-[4px] flex items-center gap-[8px]">
        <span className="text-[13px] leading-[22px] text-[#8c8f8f]">{message.createdAt}</span>
        <button
          type="button"
          aria-label="更多操作"
          className="flex h-[24px] w-[24px] items-center justify-center rounded-[6px] text-[#737a87] transition-colors hover:bg-[#f1f1f1]"
        >
          <MoreHorizontal className="h-4 w-4" />
        </button>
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
      setTimeout(() => setCopied(false), 1500);
    } catch {
      // 忽略剪贴板权限错误
    }
  };

  return (
    <div className="pb-[32px]">
      <div className="flex flex-col gap-[12px]">
        {message.blocks.map((block) => (
          <BlockRenderer key={block.id} block={block} />
        ))}
      </div>

      <div className="mt-[8px] flex items-center gap-[8px] text-[13px] leading-[22px] text-[#8c8f8f]">
        <span>{message.createdAt}</span>
        {message.status === 'error' && <span className="text-[#f5222d]">生成失败</span>}
      </div>

      <div className="mt-[4px] flex items-center gap-[8px]">
        <button
          type="button"
          onClick={copy}
          aria-label="复制"
          className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#737a87] transition-colors hover:bg-[#f1f1f1]"
        >
          {copied ? <Check className="h-4 w-4 text-[#07a35a]" /> : <Copy className="h-4 w-4" />}
        </button>
        <button
          type="button"
          onClick={() => setDisliked((value) => !value)}
          aria-label="点踩"
          data-active={disliked}
          className="flex h-[26px] w-[26px] items-center justify-center rounded-[6px] text-[#737a87] transition-colors hover:bg-[#f1f1f1] data-[active=true]:text-[#f5222d]"
        >
          <ThumbsDown className="h-4 w-4" />
        </button>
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
