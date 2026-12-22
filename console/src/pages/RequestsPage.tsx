import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { RefreshCw } from 'lucide-react';
import { listRequests } from '../api/client';
import {
  isValidAggregateId,
  REQUEST_STATUSES,
  type Request as VelaRequest,
  type RequestStatus,
} from '../api/types';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { errorMessage, formatTimestamp } from '../lib/utils';
import { shouldShowWaitingIndicator } from '../lib/pendingInputs';
import { TokenRequired } from '../components/TokenRequired';
import { StatusBadge, statusLabel } from '../components/StatusBadge';
import { Badge } from '../components/ui/badge';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import { Input } from '../components/ui/input';
import { Label } from '../components/ui/label';
import { Select } from '../components/ui/select';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '../components/ui/table';

function truncate(text: string, max: number): string {
  if (text.length <= max) return text;
  return `${text.slice(0, max)}…`;
}

function resultSummary(request: VelaRequest): string {
  if (request.status === 'completed') {
    if (!request.answer) return '已完成（无答案）';
    const text = request.answer.text || '（空文本）';
    return truncate(text, 100);
  }
  if (request.status === 'failed') {
    if (request.failure) {
      return request.failure.reason
        ? `${request.failure.kind} / ${request.failure.reason}`
        : request.failure.kind;
    }
    return request.lastError ? truncate(request.lastError, 100) : '失败';
  }
  return statusLabel(request.status);
}

export function RequestsPage() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const authLoading = useAuthStore((s) => s.loading);
  const tenantId = tenantSession?.tenantId ?? '';
  const agents = useAgentsStore((s) => s.agents);
  const loadAgents = useAgentsStore((s) => s.load);
  const resetAgents = useAgentsStore((s) => s.reset);

  const [status, setStatus] = useState<RequestStatus | ''>('');
  const [aggregateId, setAggregateId] = useState('');
  const [limit, setLimit] = useState(20);
  const [history, setHistory] = useState<string[]>(['']);
  const [refreshKey, setRefreshKey] = useState(0);
  const [items, setItems] = useState<VelaRequest[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  const cursor = history[history.length - 1];

  useEffect(() => {
    if (tenantId) void loadAgents();
    else resetAgents();
  }, [tenantId, loadAgents, resetAgents]);

  const agentNames = useMemo(() => {
    const map = new Map<string, string>();
    for (const agent of agents) map.set(agent.id, agent.name);
    return map;
  }, [agents]);

  const trimmedAggregate = aggregateId.trim();

  useEffect(() => {
    if (!tenantId) return;
    if (trimmedAggregate && !isValidAggregateId(trimmedAggregate)) {
      setError('aggregateId 必须是 DNS-1123 label（小写字母、数字、-，1..63 位）');
      setItems([]);
      setNextCursor(null);
      return;
    }

    const controller = new AbortController();
    setLoading(true);
    setError('');
    listRequests({
      status: status || undefined,
      aggregateId: trimmedAggregate || undefined,
      limit,
      cursor: cursor || undefined,
    })
      .then((response) => {
        if (controller.signal.aborted) return;
        setItems(response.items ?? []);
        setNextCursor(response.nextCursor ?? null);
      })
      .catch((err) => {
        if (controller.signal.aborted) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        setError(`加载请求列表失败：${errorMessage(err)}`);
        setItems([]);
        setNextCursor(null);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => controller.abort();
  }, [tenantId, status, trimmedAggregate, limit, cursor, refreshKey]);

  const resetPaging = () => setHistory(['']);

  if (authLoading) {
    return (
      <Card>
        <CardContent className="py-10 text-center text-sm text-muted-foreground">
          正在恢复会话…
        </CardContent>
      </Card>
    );
  }

  if (!tenantSession) {
    return <TokenRequired hint="登录后可查看该租户的请求列表。" />;
  }

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle>Requests</CardTitle>
          <CardDescription>
            通过 <code>GET /v1/requests</code> 分页浏览请求（新到旧）。列表项不包含完整 prompt。
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="flex flex-wrap items-end gap-3">
            <div className="space-y-1.5">
              <Label htmlFor="status-filter">status</Label>
              <Select
                id="status-filter"
                className="w-40"
                value={status}
                onChange={(e) => {
                  setStatus(e.target.value as RequestStatus | '');
                  resetPaging();
                }}
              >
                <option value="">全部</option>
                {REQUEST_STATUSES.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="aggregate-filter">aggregateId</Label>
              <Input
                id="aggregate-filter"
                className="w-56"
                placeholder="精确过滤 aggregateId"
                value={aggregateId}
                onChange={(e) => {
                  setAggregateId(e.target.value);
                  resetPaging();
                }}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="limit-filter">limit</Label>
              <Select
                id="limit-filter"
                className="w-24"
                value={String(limit)}
                onChange={(e) => {
                  setLimit(Number(e.target.value));
                  resetPaging();
                }}
              >
                {[10, 20, 50, 100].map((n) => (
                  <option key={n} value={n}>
                    {n}
                  </option>
                ))}
              </Select>
            </div>
            <Button variant="outline" onClick={() => setRefreshKey((k) => k + 1)} disabled={loading}>
              <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
              刷新
            </Button>
          </div>

          {error && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              <span>{error}</span>
              <Button size="sm" variant="outline" onClick={() => setRefreshKey((k) => k + 1)}>
                重试
              </Button>
            </div>
          )}

          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>status</TableHead>
                <TableHead>id</TableHead>
                <TableHead>agent</TableHead>
                <TableHead>aggregateId</TableHead>
                <TableHead>promptPreview</TableHead>
                <TableHead>createdAt</TableHead>
                <TableHead>答案 / failure</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {loading && items.length === 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    正在加载…
                  </TableCell>
                </TableRow>
              )}
              {!loading && !error && items.length === 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    暂无请求
                  </TableCell>
                </TableRow>
              )}
              {items.map((item) => (
                <TableRow key={item.id}>
                  <TableCell>
                    <div className="flex flex-col items-start gap-1">
                      <StatusBadge status={item.status} />
                      {shouldShowWaitingIndicator(item) && (
                        <Badge variant="warning">等待输入</Badge>
                      )}
                    </div>
                  </TableCell>
                  <TableCell>
                    <Link
                      to={`/requests/${encodeURIComponent(item.id)}`}
                      className="font-mono text-xs underline underline-offset-4"
                      title={item.id}
                    >
                      {item.id}
                    </Link>
                  </TableCell>
                  <TableCell className="max-w-40">
                    <div className="truncate" title={item.agentId}>
                      {agentNames.get(item.agentId) ?? item.agentId}
                    </div>
                  </TableCell>
                  <TableCell>
                    <code className="rounded bg-muted px-1 text-xs">{item.aggregateId}</code>
                  </TableCell>
                  <TableCell className="max-w-72">
                    <div className="break-words text-xs">
                      {item.promptPreview}
                      {item.promptTruncated ? '…' : ''}
                    </div>
                  </TableCell>
                  <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                    {formatTimestamp(item.createdAt)}
                  </TableCell>
                  <TableCell className="max-w-72">
                    <div
                      className={`break-words text-xs ${
                        item.status === 'failed' ? 'text-red-700' : ''
                      }`}
                    >
                      {resultSummary(item)}
                    </div>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>

          <div className="flex items-center justify-between">
            <div className="text-xs text-muted-foreground">
              第 {history.length} 页 · nextCursor：{nextCursor ?? 'null'}
            </div>
            <div className="flex items-center gap-2">
              <Button
                size="sm"
                variant="outline"
                disabled={history.length <= 1 || loading}
                onClick={() => setHistory((h) => (h.length > 1 ? h.slice(0, -1) : h))}
              >
                上一页
              </Button>
              <Button
                size="sm"
                variant="outline"
                disabled={!nextCursor || loading}
                onClick={() => {
                  if (nextCursor) setHistory((h) => [...h, nextCursor]);
                }}
              >
                下一页
              </Button>
            </div>
          </div>
        </CardContent>
      </Card>
    </div>
  );
}
