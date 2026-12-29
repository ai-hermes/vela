import { useCallback, useEffect, useRef, useState } from 'react';
import {
  AlertCircle,
  Check,
  ChevronDown,
  Copy,
  Loader2,
  RefreshCw,
  X,
} from 'lucide-react';
import { listRequestTools } from '../api/client';
import type { ToolCallRecord } from '../api/types';
import {
  describeToolCallsError,
  extractDiagnostics,
  fullOutputPath,
  mergeToolCalls,
  safeJsonPretty,
  summarizeToolOutput,
  toolKindMeta,
  toolStatusMeta,
  truncatedNotice,
} from '../lib/toolCalls';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';

const PAGE_SIZE = 50;

function CopyButton({ value, label = '复制' }: { value: string; label?: string }) {
  const [state, setState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const copy = async () => {
    try {
      if (!navigator.clipboard) throw new Error('clipboard unavailable');
      await navigator.clipboard.writeText(value);
      setState('copied');
    } catch {
      setState('failed');
    }
    window.setTimeout(() => setState('idle'), 1500);
  };
  return (
    <Button type="button" size="sm" variant="outline" onClick={() => void copy()}>
      {state === 'copied' ? (
        <Check className="h-3.5 w-3.5" />
      ) : state === 'failed' ? (
        <X className="h-3.5 w-3.5" />
      ) : (
        <Copy className="h-3.5 w-3.5" />
      )}
      {state === 'copied' ? '已复制' : state === 'failed' ? '复制失败' : label}
    </Button>
  );
}

function JsonBlock({ label, value }: { label: string; value: unknown }) {
  const text = safeJsonPretty(value);
  return (
    <div className="space-y-1">
      <div className="flex items-center justify-between gap-2">
        <div className="text-xs font-medium text-muted-foreground">{label}</div>
        <CopyButton value={text} label="复制 JSON" />
      </div>
      <pre className="max-h-72 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 text-xs">
        {text || '（空）'}
      </pre>
    </div>
  );
}

function CollapsibleJson({ label, value }: { label: string; value: unknown }) {
  const text = safeJsonPretty(value);
  return (
    <details className="rounded-md border bg-muted/20 p-3 text-xs">
      <summary className="flex cursor-pointer items-center gap-1 text-muted-foreground">
        <ChevronDown className="h-3.5 w-3.5" />
        {label}
      </summary>
      <div className="mt-2 space-y-1">
        <div className="flex justify-end">
          <CopyButton value={text} label="复制" />
        </div>
        <pre className="max-h-72 overflow-auto whitespace-pre-wrap break-words rounded bg-background/60 p-3">
          {text || '（空）'}
        </pre>
      </div>
    </details>
  );
}

function formatDuration(ms: number | undefined): string | null {
  if (typeof ms !== 'number' || Number.isNaN(ms)) return null;
  if (ms < 1000) return `${Math.round(ms)}ms`;
  return `${(ms / 1000).toFixed(2)}s`;
}

function OutputSection({ record }: { record: ToolCallRecord }) {
  if (record.output === undefined || record.output === null) return null;
  const summary = summarizeToolOutput(record.output);
  const notice = truncatedNotice(record);
  const hasText = summary.text.length > 0;
  const hasParts = summary.images > 0 || summary.otherParts.length > 0;
  return (
    <div className="space-y-2">
      <div className="flex items-center justify-between gap-2">
        <div className="text-xs font-medium text-muted-foreground">输出</div>
        {hasText && <CopyButton value={summary.text} label="复制输出" />}
      </div>
      {hasText ? (
        <pre className="max-h-80 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-muted/30 p-3 text-xs">
          {summary.text}
        </pre>
      ) : null}
      {summary.images > 0 && (
        <div className="rounded-md border border-dashed bg-muted/20 p-2 text-xs text-muted-foreground">
          包含 {summary.images} 个图片输出（此处仅占位，不渲染二进制内容）。
        </div>
      )}
      {summary.otherParts.length > 0 && (
        <div className="rounded-md border border-dashed bg-muted/20 p-2 text-xs text-muted-foreground">
          其他输出类型：{summary.otherParts.join('、')}
        </div>
      )}
      {!hasText && !hasParts && <JsonBlock label="原始输出（无法解析为文本）" value={record.output} />}
      {notice && (
        <div className="rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900">
          {notice}
        </div>
      )}
    </div>
  );
}

function ToolCallCard({ record }: { record: ToolCallRecord }) {
  const statusMeta = toolStatusMeta(record.status);
  const kindMeta = toolKindMeta(record.kind);
  const duration = formatDuration(record.durationMs);
  const diagnostics = extractDiagnostics(record.diagnostics);
  const outputPath = fullOutputPath(record);
  const isNested = record.kind === 'nested' || Boolean(record.parentCallId);

  return (
    <details className="rounded-md border bg-card p-3 text-sm open:shadow-sm">
      <summary className="flex cursor-pointer flex-wrap items-center gap-2">
        <ChevronDown className="h-4 w-4 shrink-0 text-muted-foreground" />
        <span className="font-medium">{record.name || record.callId}</span>
        <Badge variant={kindMeta.variant}>{kindMeta.label}</Badge>
        <Badge variant={statusMeta.variant}>{statusMeta.label}</Badge>
        {duration && <span className="text-xs text-muted-foreground">{duration}</span>}
        {record.isError && <Badge variant="destructive">isError</Badge>}
        {isNested && record.parentCallId && (
          <span className="text-xs text-muted-foreground">parent: {record.parentCallId}</span>
        )}
      </summary>

      <div className="mt-3 space-y-4 border-t pt-3">
        {record.error && (
          <div className="rounded-md border border-red-200 bg-red-50 p-2 text-xs text-red-800">
            {record.error}
          </div>
        )}

        {record.arguments !== undefined && <JsonBlock label="参数" value={record.arguments} />}

        <OutputSection record={record} />

        {record.details !== undefined && (
          <div className="space-y-2">
            <JsonBlock label="details" value={record.details} />
            {outputPath && (
              <div className="rounded-md border border-amber-200 bg-amber-50 p-2 text-xs text-amber-900">
                fullOutputPath（Actor 本地易失文件，可能已随 Actor 重建而失效）：
                <code className="ml-1 break-all rounded bg-amber-100 px-1">{outputPath}</code>
              </div>
            )}
          </div>
        )}

        {diagnostics.length > 0 && (
          <div className="space-y-1">
            <div className="text-xs font-medium text-muted-foreground">diagnostics</div>
            <ul className="space-y-1">
              {diagnostics.map((diagnostic, index) => (
                <li
                  key={`${diagnostic.code ?? 'diag'}-${index}`}
                  className="flex flex-wrap items-center gap-2 rounded-md border bg-muted/20 p-2 text-xs"
                >
                  {diagnostic.severity && <Badge variant="outline">{diagnostic.severity}</Badge>}
                  {diagnostic.code && (
                    <code className="rounded bg-muted px-1 text-muted-foreground">{diagnostic.code}</code>
                  )}
                  <span className="break-words">{diagnostic.message}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {record.structuredOutput !== undefined && record.structuredOutput !== null && (
          <CollapsibleJson label="structuredOutput" value={record.structuredOutput} />
        )}
        {record.usage !== undefined && record.usage !== null && (
          <CollapsibleJson label="usage" value={record.usage} />
        )}
        {record.adapter !== undefined && record.adapter !== null && (
          <CollapsibleJson label="adapter（仅诊断）" value={record.adapter} />
        )}
      </div>
    </details>
  );
}

export interface RequestToolCallsState {
  records: ToolCallRecord[];
  nextCursor: string | null;
  loading: boolean;
  loadingMore: boolean;
  error: string;
  loaded: boolean;
  reload: () => Promise<void>;
  loadMore: () => Promise<void>;
}

export function useRequestToolCalls(requestId: string | undefined): RequestToolCallsState {
  const [records, setRecords] = useState<ToolCallRecord[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState('');
  const [loaded, setLoaded] = useState(false);
  const requestIdRef = useRef(requestId);
  requestIdRef.current = requestId;

  const loadFirst = useCallback(
    async () => {
      if (!requestId) return;
      const targetId = requestId;
      setLoading(true);
      setError('');
      try {
        const page = await listRequestTools(targetId, { limit: PAGE_SIZE });
        if (requestIdRef.current !== targetId) return;
        setRecords(page.tools ?? []);
        setNextCursor(page.nextCursor ?? null);
        setLoaded(true);
      } catch (err) {
        if (requestIdRef.current !== targetId) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        setRecords([]);
        setNextCursor(null);
        setLoaded(true);
        setError(describeToolCallsError(err));
      } finally {
        if (requestIdRef.current === targetId) setLoading(false);
      }
    },
    [requestId],
  );

  useEffect(() => {
    if (!requestId) {
      setRecords([]);
      setNextCursor(null);
      setLoading(false);
      setLoadingMore(false);
      setError('');
      setLoaded(false);
      return;
    }
    setRecords([]);
    setNextCursor(null);
    setLoadingMore(false);
    setLoaded(false);
    void loadFirst();
  }, [requestId, loadFirst]);

  const loadMore = useCallback(async () => {
    if (!requestId || !nextCursor || loadingMore) return;
    const targetId = requestId;
    setLoadingMore(true);
    setError('');
    try {
      const page = await listRequestTools(targetId, { limit: PAGE_SIZE, cursor: nextCursor });
      if (requestIdRef.current !== targetId) return;
      setRecords((previous) => mergeToolCalls(previous, page.tools ?? []));
      setNextCursor(page.nextCursor ?? null);
    } catch (err) {
      if (requestIdRef.current !== targetId) return;
      setError(describeToolCallsError(err));
    } finally {
      if (requestIdRef.current === targetId) setLoadingMore(false);
    }
  }, [requestId, nextCursor, loadingMore]);

  return {
    records,
    nextCursor,
    loading,
    loadingMore,
    error,
    loaded,
    reload: loadFirst,
    loadMore,
  };
}

export function ToolCallsPanel({
  requestId,
  history,
}: {
  requestId: string;
  history?: RequestToolCallsState;
}) {
  const internalHistory = useRequestToolCalls(history ? undefined : requestId);
  const state = history ?? internalHistory;
  const { records, nextCursor, loading, loadingMore, error, loaded } = state;

  return (
    <Card>
      <CardHeader className="flex-row items-start justify-between gap-4">
        <div className="space-y-1.5">
          <CardTitle className="text-base">工具调用</CardTitle>
          <CardDescription>
            通过 <code>GET /v1/requests/{requestId}/tools</code> 获取的工具调用历史（Runtime
            Protocol v1）；与 Playground 的实时进度不同，这里记录已持久化，刷新后仍在。
          </CardDescription>
        </div>
        <Button size="sm" variant="outline" onClick={() => void state.reload()} disabled={loading}>
          <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </CardHeader>
      <CardContent className="space-y-3">
        {loading && !loaded && (
          <div className="py-6 text-center text-sm text-muted-foreground">正在加载工具调用记录…</div>
        )}

        {error && records.length === 0 && (
          <div className="space-y-3">
            <div className="flex items-start gap-2 rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
            <Button size="sm" variant="outline" onClick={() => void state.reload()}>
              重试
            </Button>
          </div>
        )}

        {loaded && !error && records.length === 0 && (
          <div className="rounded-md border border-dashed bg-muted/30 p-4 text-sm text-muted-foreground">
            暂无工具调用记录
          </div>
        )}

        {error && records.length > 0 && (
          <div className="flex items-start gap-2 rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
            <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
            <span>{error}</span>
          </div>
        )}

        {records.length > 0 && (
          <div className="space-y-2">
            {records.map((record) => (
              <ToolCallCard key={record.callId} record={record} />
            ))}
          </div>
        )}

        {nextCursor && (
          <div className="flex justify-center pt-1">
            <Button size="sm" variant="outline" onClick={() => void state.loadMore()} disabled={loadingMore}>
              {loadingMore && <Loader2 className="h-4 w-4 animate-spin" />}
              加载更多
            </Button>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
