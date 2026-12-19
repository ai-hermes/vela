import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { Bookmark, ChevronDown } from 'lucide-react';
import { useChatStore } from '@/stores/chat';
import { MessageList } from '@/components/chat/MessageList';
import { PromptComposer } from '@/components/chat/PromptComposer';
import { Skeleton } from '@/components/ui/skeleton';

export function SessionPage() {
  const { id } = useParams<{ id: string }>();
  const session = useChatStore((s) => s.sessions.find((item) => item.id === id));
  const streaming = useChatStore((s) => s.streamingSessionId === id);
  const loading = useChatStore((s) => s.loadingSessionId === id);
  const mode = useChatStore((s) => s.mode);
  const loadSession = useChatStore((s) => s.loadSession);
  const sendInSession = useChatStore((s) => s.sendInSession);
  const abort = useChatStore((s) => s.abort);

  const [value, setValue] = useState('');
  const [promptMode, setPromptMode] = useState('auto');
  const [saved, setSaved] = useState(false);
  const [atBottom, setAtBottom] = useState(true);
  const scrollRef = useRef<HTMLDivElement>(null);

  const messageCount = session?.messages.length ?? 0;

  // Vela 模式：进入会话时按 aggregateId 拉取完整对话
  useEffect(() => {
    if (id) void loadSession(id);
  }, [id, mode, loadSession]);

  useEffect(() => {
    const el = scrollRef.current;
    if (!el || !atBottom) return;
    el.scrollTop = el.scrollHeight;
  }, [messageCount, streaming, atBottom]);

  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    setAtBottom(el.scrollHeight - el.scrollTop - el.clientHeight < 80);
  };

  const scrollToBottom = () => {
    const el = scrollRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior: 'smooth' });
  };

  if (!session) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-[12px]">
        <div className="text-[14px] leading-[22px] text-[#8c8f8f]">
          {loading ? '加载会话…' : '会话不存在或已被删除'}
        </div>
        {!loading && (
          <Link
            to="/"
            className="rounded-[12px] bg-[#212326] px-[12px] py-[5px] text-[14px] leading-[22px] text-white"
          >
            前往对话
          </Link>
        )}
      </div>
    );
  }

  const submit = async () => {
    const prompt = value.trim();
    if (!prompt || streaming) return;
    setValue('');
    setAtBottom(true);
    await sendInSession(session.id, prompt);
  };

  return (
    <div className="flex h-full flex-col">
      <div
        ref={scrollRef}
        onScroll={onScroll}
        className="vs-scroll relative min-h-0 flex-1 overflow-y-auto"
      >
        <div className="mx-auto w-full max-w-[920px] px-[36px] pt-[8px]">
          <div className="mx-auto w-full max-w-[848px]">
            {loading && messageCount === 0 ? (
              <div className="flex flex-col gap-[12px] py-[24px]">
                <Skeleton className="h-[22px] w-[40%]" />
                <Skeleton className="h-[14px] w-[80%]" />
                <Skeleton className="h-[14px] w-[65%]" />
                <Skeleton className="h-[120px] w-full" />
              </div>
            ) : (
              <MessageList messages={session.messages} />
            )}
          </div>
        </div>

        {!atBottom && (
          <button
            type="button"
            onClick={scrollToBottom}
            aria-label="回到底部"
            className="absolute bottom-[12px] left-1/2 flex h-[24px] w-[24px] -translate-x-1/2 items-center justify-center rounded-full border border-[#eaedf1] bg-white text-[#737a87] shadow-[0_4px_8px_rgba(0,0,0,0.04)] transition-transform hover:scale-110"
          >
            <ChevronDown className="h-3.5 w-3.5" />
          </button>
        )}
      </div>

      <div className="shrink-0 pt-[8px] pr-[44px] pb-[12px] pl-[28px]">
        <div className="mx-auto w-full max-w-[848px]">
          <div className="mb-[8px] flex h-[32px] items-center justify-end gap-[8px]">
            <button
              type="button"
              onClick={() => {
                setSaved(true);
                setTimeout(() => setSaved(false), 1500);
              }}
              className="flex h-[32px] items-center gap-[6px] rounded-[12px] border border-[#dde2e9] bg-[#f6f8fa] px-[12px] text-[14px] leading-[22px] text-[#737a87] transition-colors hover:bg-[#eef1f4]"
            >
              <Bookmark className="h-4 w-4" />
              {saved ? '已保存' : '保存为模板'}
            </button>
          </div>

          <PromptComposer
            variant="session"
            value={value}
            onChange={setValue}
            onSubmit={() => void submit()}
            onStop={abort}
            streaming={streaming}
            mode={promptMode}
            onModeChange={setPromptMode}
          />
        </div>
      </div>
    </div>
  );
}
