import { useEffect, useRef, useState } from 'react';
import { ChevronDown, ChevronRight, RefreshCw, Wrench } from 'lucide-react';
import { ApiError, getRequestCapabilities, getRequestTools } from '@/api/client';
import type { ToolCallRecord } from '@/api/types';
import {
  formatJson,
  isToolHistorySupported,
  toolDurationLabel,
  toolHistoryErrorMessage,
  toolOutputText,
  toolStatusLabel,
} from '@/data/tools';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';

export interface ToolRequestTurn {
  id: string;
  label: string;
  createdAt: string;
}

type PanelPhase = 'idle' | 'loading' | 'ready' | 'unsupported' | 'error';

function ToolRecordCard({ tool }: { tool: ToolCallRecord }) {
  const [open, setOpen] = useState(false);
  const output = toolOutputText(tool.output);
  const args = tool.arguments && Object.keys(tool.arguments).length > 0 ? formatJson(tool.arguments) : '';
  const details = tool.details && Object.keys(tool.details).length > 0 ? formatJson(tool.details) : '';
  const diagnostics = tool.diagnostics && tool.diagnostics.length > 0 ? formatJson(tool.diagnostics) : '';
  const structured = tool.structuredOutput !== undefined ? formatJson(tool.structuredOutput) : '';
  const usage = tool.usage && Object.keys(tool.usage).length > 0 ? formatJson(tool.usage) : '';
  const duration = toolDurationLabel(tool);
  const failed = tool.isError === true || tool.status === 'error';
  const hasDetails = Boolean(args || output || details || diagnostics || structured || usage || tool.error || tool.truncated);

  return (
    <div className="rounded-xl border border-border bg-card p-3">
      <div className="flex items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="truncate text-sm font-medium text-foreground">{tool.name || '未命名工具'}</span>
            <Badge
              variant="secondary"
              className={failed ? 'border-0 bg-destructive/10 text-destructive' : undefined}
            >
              {toolStatusLabel(tool.status)}
            </Badge>
            {tool.kind && tool.kind !== 'model' && (
              <Badge variant="secondary">{tool.kind === 'nested' ? '嵌套调用' : tool.kind}</Badge>
            )}
            {tool.truncated && <Badge variant="secondary">已截断</Badge>}
          </div>
          <div className="mt-1 truncate font-mono text-[11px] leading-4 text-muted-foreground">
            {tool.callId}
            {tool.parentCallId ? ` ← ${tool.parentCallId}` : ''}
            {duration ? ` · ${duration}` : ''}
          </div>
        </div>
        {hasDetails && (
          <Button
            variant="ghost"
            size="icon-xs"
            aria-label={open ? '收起工具详情' : '展开工具详情'}
            aria-expanded={open}
            onClick={() => setOpen((value) => !value)}
          >
            {open ? <ChevronDown className="size-4" /> : <ChevronRight className="size-4" />}
          </Button>
        )}
      </div>

      {tool.error && (
        <div className="mt-2 rounded-lg bg-destructive/10 px-2.5 py-1.5 text-xs leading-5 text-destructive">
          {tool.error}
        </div>
      )}

      {open && hasDetails && (
        <div className="mt-3 flex flex-col gap-2.5">
          {args && <DetailSection label="参数" content={args} />}
          {output && <DetailSection label="输出" content={output} />}
          {details && <DetailSection label="详情" content={details} />}
          {structured && <DetailSection label="结构化输出" content={structured} />}
          {diagnostics && <DetailSection label="诊断" content={diagnostics} />}
          {usage && <DetailSection label="用量" content={usage} />}
          {tool.truncated && (
            <div className="text-xs leading-5 text-muted-foreground">
              记录已被运行时截断
              {typeof tool.originalBytes === 'number' ? `（原始约 ${tool.originalBytes} 字节）` : ''}
              ，字段可能不完整。
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function DetailSection({ label, content }: { label: string; content: string }) {
  return (
    <div>
      <div className="text-xs font-medium text-muted-foreground">{label}</div>
      <pre className="mt-1 max-h-[220px] overflow-auto rounded-lg border border-border bg-[var(--fill-1)] px-2.5 py-2 font-mono text-[11px] leading-5 whitespace-pre-wrap break-all text-foreground">
        {content}
      </pre>
    </div>
  );
}

export function SessionToolsSheet({
  open,
  onOpenChange,
  turns,
  preferredRequestId,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  turns: ToolRequestTurn[];
  preferredRequestId: string | null;
}) {
  const [selectedId, setSelectedId] = useState<string>('');
  const [phase, setPhase] = useState<PanelPhase>('idle');
  const [tools, setTools] = useState<ToolCallRecord[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [message, setMessage] = useState('');
  const [reloadKey, setReloadKey] = useState(0);
  const [loadingMore, setLoadingMore] = useState(false);
  const controllerRef = useRef<AbortController | null>(null);

  const wasOpen = useRef(false);

  useEffect(() => {
    if (!open) {
      wasOpen.current = false;
      return;
    }
    const preferred =
      (preferredRequestId && turns.some((turn) => turn.id === preferredRequestId)
        ? preferredRequestId
        : null) ?? turns[turns.length - 1]?.id ?? '';
    if (!wasOpen.current || !turns.some((turn) => turn.id === selectedId)) {
      wasOpen.current = true;
      setSelectedId(preferred);
    }
  }, [open, turns, preferredRequestId, selectedId]);

  useEffect(() => {
    if (!open || !selectedId) return;
    controllerRef.current?.abort();
    const controller = new AbortController();
    controllerRef.current = controller;
    setPhase('loading');
    setTools([]);
    setNextCursor(null);
    setMessage('');

    void (async () => {
      try {
        const capabilities = await getRequestCapabilities(selectedId, controller.signal);
        if (controller.signal.aborted) return;
        if (!isToolHistorySupported(capabilities.capabilities)) {
          setPhase('unsupported');
          setMessage(
            '当前 Actor 运行时未声明 toolCallHistory 能力（capabilities.features.toolCallHistory 缺失、为 false 或未声明支持），无法读取工具历史。',
          );
          return;
        }
        const page = await getRequestTools(selectedId, { limit: 50 }, controller.signal);
        if (controller.signal.aborted) return;
        setTools(page.tools);
        setNextCursor(page.nextCursor);
        setPhase('ready');
      } catch (error) {
        if (controller.signal.aborted) return;
        if (error instanceof DOMException && error.name === 'AbortError') return;
        const status = error instanceof ApiError ? error.status : 0;
        const text = error instanceof Error ? error.message : String(error);
        setPhase(status === 503 ? 'unsupported' : 'error');
        setMessage(toolHistoryErrorMessage(status, text));
      }
    })();

    return () => controller.abort();
  }, [open, selectedId, reloadKey]);

  const loadMore = async () => {
    if (!nextCursor || loadingMore) return;
    setLoadingMore(true);
    try {
      const page = await getRequestTools(selectedId, { limit: 50, cursor: nextCursor });
      setTools((current) => [...current, ...page.tools]);
      setNextCursor(page.nextCursor);
    } catch (error) {
      const status = error instanceof ApiError ? error.status : 0;
      const text = error instanceof Error ? error.message : String(error);
      setMessage(toolHistoryErrorMessage(status, text));
    } finally {
      setLoadingMore(false);
    }
  };

  const selectedTurn = turns.find((turn) => turn.id === selectedId) ?? null;

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="flex w-[min(94vw,560px)] flex-col gap-0 p-0 sm:max-w-[560px]">
        <SheetHeader className="border-b border-border px-4 py-3">
          <SheetTitle className="flex items-center gap-2 text-base">
            <Wrench className="size-4" />
            工具记录
          </SheetTitle>
          <SheetDescription>
            来自控制面 GET /v1/requests/:id/tools（Runtime Protocol v1 ToolCallRecord）。
          </SheetDescription>
        </SheetHeader>

        <div className="flex flex-wrap items-center gap-2 border-b border-border px-4 py-3">
          {turns.length > 1 ? (
            <Select value={selectedId} onValueChange={setSelectedId}>
              <SelectTrigger className="h-8 min-w-0 flex-1 rounded-lg" aria-label="选择请求">
                <SelectValue placeholder="选择请求" />
              </SelectTrigger>
              <SelectContent>
                {turns.map((turn) => (
                  <SelectItem key={turn.id} value={turn.id}>
                    {turn.createdAt} · {turn.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          ) : (
            <div className="min-w-0 flex-1 truncate text-xs text-muted-foreground">
              {selectedTurn ? `${selectedTurn.createdAt} · ${selectedTurn.label}` : '本会话还没有可查询的请求'}
            </div>
          )}
          <Button
            variant="outline"
            size="icon-sm"
            aria-label="刷新工具记录"
            onClick={() => setReloadKey((value) => value + 1)}
            disabled={!selectedId || phase === 'loading'}
          >
            <RefreshCw className={phase === 'loading' ? 'size-4 animate-spin' : 'size-4'} />
          </Button>
        </div>

        <div className="scrollbar flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto px-4 py-4">
          {!selectedId && (
            <div className="rounded-lg bg-muted px-3 py-2 text-[13px] leading-5 text-muted-foreground">
              发送一条消息后，可在这里查看该请求的运行时工具调用记录。
            </div>
          )}

          {phase === 'loading' && (
            <div className="flex flex-col gap-3">
              <Skeleton className="h-[74px] w-full" />
              <Skeleton className="h-[74px] w-full" />
            </div>
          )}

          {(phase === 'unsupported' || phase === 'error') && (
            <div
              role={phase === 'error' ? 'alert' : 'status'}
              className={
                phase === 'error'
                  ? 'rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive'
                  : 'rounded-lg bg-muted px-3 py-2 text-[13px] leading-5 text-muted-foreground'
              }
            >
              {message}
            </div>
          )}

          {phase === 'ready' && tools.length === 0 && (
            <div className="rounded-lg bg-muted px-3 py-2 text-[13px] leading-5 text-muted-foreground">
              这个请求没有工具调用记录（可能尚未派发给 Actor，或运行时未保留历史）。
            </div>
          )}

          {phase === 'ready' &&
            tools.map((tool) => <ToolRecordCard key={`${tool.callId}-${tool.name}`} tool={tool} />)}

          {phase === 'ready' && nextCursor && (
            <Button variant="outline" size="pill" onClick={() => void loadMore()} disabled={loadingMore}>
              {loadingMore ? '加载中…' : '加载更多'}
            </Button>
          )}

          {phase === 'ready' && message && (
            <div className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive">
              {message}
            </div>
          )}
        </div>
      </SheetContent>
    </Sheet>
  );
}
