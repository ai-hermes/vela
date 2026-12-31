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
import { ApiError, listRequestTools } from '../api/client';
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
  requestId: string | undefined;
  records: ToolCallRecord[];
  nextCursor: string | null;
  loading: boolean;
  loadingMore: boolean;
  error: string;
  loaded: boolean;
  /** Foreground work can interrupt background reloads. Forced reloads wait for foreground work. */
  reload: (options?: { background?: boolean; force?: boolean }) => Promise<void>;
  loadMore: () => Promise<void>;
}

interface ToolOperation {
  epoch: number;
  background?: AbortController;
  token: object;
  promise: Promise<void>;
}

interface QueuedReload {
  epoch: number;
  token: object;
  promise: Promise<void>;
}

function isInvalidCursor(error: unknown): boolean {
  return error instanceof ApiError && error.status === 400 && error.message === 'invalid cursor';
}

export function useRequestToolCalls(requestId: string | undefined): RequestToolCallsState {
  const [records, setRecords] = useState<ToolCallRecord[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState('');
  const [loaded, setLoaded] = useState(false);
  const requestIdRef = useRef(requestId);
  const activeRequestIdRef = useRef<string | undefined>(undefined);
  const epochRef = useRef(0);
  const loadedPagesRef = useRef(0);
  const inFlightRef = useRef<ToolOperation | null>(null);
  const queuedReloadRef = useRef<QueuedReload | null>(null);
  requestIdRef.current = requestId;

  const isCurrent = useCallback(
    (targetId: string, epoch: number) =>
      requestIdRef.current === targetId && epochRef.current === epoch,
    [],
  );

  const startReload = useCallback((targetId: string, epoch: number, background = false): Promise<void> => {
    if (!isCurrent(targetId, epoch)) return Promise.resolve();
    inFlightRef.current?.background?.abort();
    const controller = background ? new AbortController() : undefined;
    const token = {};
    if (!background) setLoading(true);
    const promise = Promise.resolve().then(async () => {
      let cursor: string | undefined;
      try {
        const pagesToRefresh = Math.max(1, loadedPagesRef.current);
        let refreshed: ToolCallRecord[] = [];
        let next: string | null = null;
        let pagesFetched = 0;
        for (let index = 0; index < pagesToRefresh; index += 1) {
          const page = await listRequestTools(targetId, { limit: PAGE_SIZE, cursor }, controller?.signal);
          if (!isCurrent(targetId, epoch) || controller?.signal.aborted) return;
          refreshed = mergeToolCalls(refreshed, page.tools ?? []);
          next = page.nextCursor ?? null;
          pagesFetched += 1;
          if (!next) break;
          cursor = next;
        }
        loadedPagesRef.current = pagesFetched;
        setRecords(refreshed);
        setNextCursor(next);
        setLoaded(true);
        setError('');
      } catch (err) {
        if (!isCurrent(targetId, epoch) || controller?.signal.aborted) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        if (cursor && isInvalidCursor(err)) {
          loadedPagesRef.current = 0;
          setNextCursor(null);
          await startReload(targetId, epoch, background);
          return;
        }
        setLoaded(true);
        setError(describeToolCallsError(err));
      } finally {
        if (inFlightRef.current?.token === token) {
          inFlightRef.current = null;
          if (!background && isCurrent(targetId, epoch)) setLoading(false);
        }
      }
    });
    inFlightRef.current = { epoch, background: controller, token, promise };
    return promise;
  }, [isCurrent]);

  const queueReload = useCallback((
    targetId: string,
    epoch: number,
    after: Promise<void>,
    background: boolean,
  ): Promise<void> => {
    const existing = queuedReloadRef.current;
    if (existing?.epoch === epoch) return existing.promise;
    const token = {};
    const promise = Promise.resolve().then(async () => {
      await after.catch(() => {});
      if (!isCurrent(targetId, epoch)) return;
      if (queuedReloadRef.current?.token === token) queuedReloadRef.current = null;
      await startReload(targetId, epoch, background);
    });
    queuedReloadRef.current = { epoch, token, promise };
    const clearQueued = () => {
      if (queuedReloadRef.current?.token === token) queuedReloadRef.current = null;
    };
    void promise.then(clearQueued, clearQueued);
    return promise;
  }, [isCurrent, startReload]);

  const reload = useCallback(({ background = false, force = false } = {}): Promise<void> => {
    const targetId = requestIdRef.current;
    if (!targetId) return Promise.resolve();
    const epoch = epochRef.current;
    const queued = queuedReloadRef.current;
    if (queued?.epoch === epoch) return queued.promise;
    const current = inFlightRef.current;
    if (current?.epoch === epoch) {
      if (current.background && (!background || force)) return startReload(targetId, epoch, background);
      if (force) return queueReload(targetId, epoch, current.promise, background);
      return current.promise;
    }
    return startReload(targetId, epoch, background);
  }, [queueReload, startReload]);

  useEffect(() => {
    if (activeRequestIdRef.current === requestId) return;
    activeRequestIdRef.current = requestId;
    epochRef.current += 1;
    loadedPagesRef.current = 0;
    inFlightRef.current?.background?.abort();
    inFlightRef.current = null;
    queuedReloadRef.current = null;
    setRecords([]);
    setNextCursor(null);
    setLoading(false);
    setLoadingMore(false);
    setError('');
    setLoaded(false);
    if (requestId) {
      void startReload(requestId, epochRef.current);
    }
  }, [requestId, startReload]);

  const loadMore = useCallback(async () => {
    const targetId = requestIdRef.current;
    if (!targetId || !nextCursor || loadingMore) return;
    const current = inFlightRef.current;
    if ((current && !current.background) || queuedReloadRef.current) return;
    current?.background?.abort();
    const epoch = epochRef.current;
    const token = {};
    const cursor = nextCursor;
    setLoadingMore(true);
    const promise = Promise.resolve().then(async () => {
      try {
        const page = await listRequestTools(targetId, { limit: PAGE_SIZE, cursor });
        if (!isCurrent(targetId, epoch)) return;
        setRecords((previous) => mergeToolCalls(previous, page.tools ?? []));
        setNextCursor(page.nextCursor ?? null);
        loadedPagesRef.current += 1;
        setLoaded(true);
        setError('');
      } catch (err) {
        if (!isCurrent(targetId, epoch)) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        if (isInvalidCursor(err)) {
          loadedPagesRef.current = 0;
          setNextCursor(null);
          await startReload(targetId, epoch);
          return;
        }
        setLoaded(true);
        setError(describeToolCallsError(err));
      } finally {
        if (inFlightRef.current?.token === token) inFlightRef.current = null;
        if (isCurrent(targetId, epoch)) setLoadingMore(false);
      }
    });
    inFlightRef.current = { epoch, token, promise };
    await promise;
  }, [isCurrent, loadingMore, nextCursor, startReload]);

  return {
    requestId,
    records,
    nextCursor,
    loading,
    loadingMore,
    error,
    loaded,
    reload,
    loadMore,
  };
}

type ToolCallsPanelProps =
  | { requestId: string; history?: never }
  | { history: RequestToolCallsState; requestId?: never };

export function ToolCallsPanel(props: ToolCallsPanelProps) {
  const history = 'history' in props ? props.history : undefined;
  const standaloneRequestId = 'requestId' in props ? props.requestId : undefined;
  const internalHistory = useRequestToolCalls(history ? undefined : standaloneRequestId);
  const state = history ?? internalHistory;
  const requestId = state.requestId ?? standaloneRequestId ?? '';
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
        <Button size="sm" variant="outline" onClick={() => void state.reload()} disabled={loading || loadingMore}>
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
            <Button size="sm" variant="outline" onClick={() => void state.loadMore()} disabled={loading || loadingMore}>
              {loadingMore && <Loader2 className="h-4 w-4 animate-spin" />}
              加载更多
            </Button>
          </div>
        )}
      </CardContent>
    </Card>
  );
}
