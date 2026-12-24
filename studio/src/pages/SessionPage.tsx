import { useEffect, useRef, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { Bookmark, ChevronDown, Wrench } from 'lucide-react';
import { toast } from 'sonner';
import { useChatStore } from '@/stores/chat';
import { useStudio } from '@/stores/studio';
import { MessageList } from '@/components/chat/MessageList';
import { PromptComposer } from '@/components/chat/PromptComposer';
import { SessionToolsSheet } from '@/components/chat/RequestToolsPanel';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';

export function SessionPage() {
  const { id } = useParams<{ id: string }>();
  const session = useChatStore((s) => s.sessions.find((item) => item.id === id));
  const streaming = useChatStore((s) => s.streamingSessionId === id);
  const cancelSupported = useChatStore((s) => {
    const current = s.sessions.find((item) => item.id === id);
    if (!current) return false;
    return current.messages.some(
      (message) =>
        message.role === 'assistant' &&
        message.status === 'streaming' &&
        message.requestId !== undefined &&
        s.requestCancelSupport[message.requestId] === true,
    );
  });
  const loading = useChatStore((s) => s.loadingSessionId === id);
  const mode = useChatStore((s) => s.mode);
  const loadSession = useChatStore((s) => s.loadSession);
  const sendInSession = useChatStore((s) => s.sendInSession);
  const stopSession = useChatStore((s) => s.stopSession);

  const [value, setValue] = useState('');
  const [savingTemplate, setSavingTemplate] = useState(false);
  const [toolsOpen, setToolsOpen] = useState(false);
  const [atBottom, setAtBottom] = useState(true);
  const scrollRef = useRef<HTMLDivElement>(null);

  const messageCount = session?.messages.length ?? 0;
  const contentRef = useRef<HTMLDivElement>(null);

  // Vela 模式：进入会话时按 aggregateId 拉取完整对话
  useEffect(() => {
    if (!id) return;
    // 首次加载/切换会话时按 aggregateId 拉完整对话；hydrated 后 loadSession 内部会直接返回
    void loadSession(id);
  }, [id, mode, loadSession]);

  // 离开/切换会话时清理该会话的取消状态后台轮询
  useEffect(() => {
    if (!id) return;
    return () => {
      useChatStore.getState().stopSessionPolling(id);
    };
  }, [id]);

  // Vela 模式下侧栏历史是后到的：如果进入页面时该会话还没进 store，等它出现后再拉一次
  useEffect(() => {
    if (mode !== 'vela' || !id || session?.hydrated) return;
    void loadSession(id);
  }, [mode, id, session?.hydrated, loadSession]);

  useEffect(() => {
    const content = contentRef.current;
    const viewport = scrollRef.current;
    if (!content || !viewport) return;
    const observer = new ResizeObserver(() => {
      if (atBottom) viewport.scrollTop = viewport.scrollHeight;
    });
    observer.observe(content);
    return () => observer.disconnect();
  }, [id, atBottom, messageCount]);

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

  const turns = (() => {
    if (!session) return [];
    const result: { id: string; label: string; createdAt: string }[] = [];
    let lastUser = '';
    for (const message of session.messages) {
      if (message.role === 'user') {
        lastUser = message.text.slice(0, 40);
        continue;
      }
      if (message.requestId) {
        result.push({
          id: message.requestId,
          label: lastUser || message.createdAt,
          createdAt: message.createdAt,
        });
      }
    }
    return result;
  })();
  const activeTurn = [...turns].reverse().find((turn) => {
    const assistant = session?.messages.find(
      (message) => message.role === 'assistant' && message.requestId === turn.id,
    );
    return assistant && assistant.role === 'assistant' && assistant.status === 'streaming';
  });
  const preferredRequestId = activeTurn?.id ?? turns[turns.length - 1]?.id ?? null;

  if (!session) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-3">
        <div className="text-sm leading-[22px] text-muted-foreground">
          {loading ? '加载会话…' : '会话不存在或已被删除'}
        </div>
        {!loading && (
          <Button asChild variant="dark" size="pill">
            <Link to="/">前往对话</Link>
          </Button>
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
        className="scrollbar relative min-h-0 flex-1 overflow-y-auto"
      >
        <div className="mx-auto w-full max-w-[920px] px-9 pt-2">
          <div ref={contentRef} className="mx-auto w-full max-w-[848px]">
            {loading && messageCount === 0 ? (
              <div className="flex flex-col gap-3 py-6">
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
          <Button
            variant="outline"
            size="icon-sm"
            onClick={scrollToBottom}
            aria-label="回到底部"
            className="absolute bottom-3 left-1/2 -translate-x-1/2 rounded-full shadow-md"
          >
            <ChevronDown className="size-4" />
          </Button>
        )}
      </div>

      <div className="shrink-0 pt-2 pr-11 pb-3 pl-7">
        <div className="mx-auto w-full max-w-[848px]">
          <div className="mb-2 flex h-8 items-center justify-end gap-2">
            <Button
              variant="outline"
              size="pill"
              onClick={() => setToolsOpen(true)}
              disabled={turns.length === 0}
              title={turns.length === 0 ? '本会话还没有请求' : '查看请求的工具调用记录'}
            >
              <Wrench className="size-4" />
              工具记录
            </Button>
            <Button
              variant="outline"
              size="pill"
              disabled={savingTemplate}
              onClick={async () => {
                if (!session) return;
                const prompt = session.messages.find((m) => m.role === 'user')?.text ?? '';
                if (!prompt) {
                  toast.error('当前会话没有可保存的问题');
                  return;
                }
                setSavingTemplate(true);
                try {
                  const ok = await useStudio.getState().createTemplate({
                    title: session.title.slice(0, 40) || '会话模板',
                    summary: prompt,
                    category: '数据分析',
                  });
                  if (ok) toast.success('已保存为模板，可在首页「我创建的」查看');
                  else toast.error(useStudio.getState().error ?? '保存失败');
                } finally {
                  setSavingTemplate(false);
                }
              }}
            >
              <Bookmark className="size-4" />
              保存为模板
            </Button>
          </div>

          <PromptComposer
            variant="session"
            value={value}
            onChange={setValue}
            onSubmit={() => void submit()}
            onStop={() => {
              void stopSession(session.id).then((outcome) => {
                if (outcome.error) toast.error(`取消失败：${outcome.error}`);
              });
            }}
            streaming={streaming}
            cancelSupported={cancelSupported}
          />
        </div>
      </div>

      <SessionToolsSheet
        open={toolsOpen}
        onOpenChange={setToolsOpen}
        turns={turns}
        preferredRequestId={preferredRequestId}
      />
    </div>
  );
}
