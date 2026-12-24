import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { RefreshCw } from 'lucide-react';
import { listCallbackDeliveries } from '../api/client';
import type { CallbackDelivery } from '../api/types';
import {
  callbackDeliveryStatusMeta,
  describeCallbackDeliveriesError,
} from '../lib/callbackDeliveries';
import { formatTimestamp } from '../lib/utils';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from './ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from './ui/table';

export function CallbackDeliveriesPanel({ requestId }: { requestId: string }) {
  const [items, setItems] = useState<CallbackDelivery[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [refreshKey, setRefreshKey] = useState(0);

  const load = useCallback(async (signal?: AbortSignal) => {
    setLoading(true);
    setError('');
    try {
      const response = await listCallbackDeliveries({ requestId, limit: 50 });
      if (signal?.aborted) return;
      setItems(response.items ?? []);
    } catch (err) {
      if (signal?.aborted) return;
      if (err instanceof DOMException && err.name === 'AbortError') return;
      setItems([]);
      setError(describeCallbackDeliveriesError(err));
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, [requestId]);

  useEffect(() => {
    const controller = new AbortController();
    void load(controller.signal);
    return () => controller.abort();
  }, [load, refreshKey]);

  return (
    <Card>
      <CardHeader className="flex-row items-start justify-between gap-4">
        <div className="space-y-1.5">
          <CardTitle className="text-base">回调投递记录</CardTitle>
          <CardDescription>
            通过 <code>GET /v1/callback-deliveries?requestId={requestId}</code>{' '}
            获取；仅展示安全字段，不包含 payload/secret/URL。
          </CardDescription>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Link
            to={`/callback-dead-letters?requestId=${encodeURIComponent(requestId)}`}
            className="text-xs text-muted-foreground underline underline-offset-4"
          >
            查看回调死信
          </Link>
          <Button
            size="sm"
            variant="outline"
            onClick={() => setRefreshKey((k) => k + 1)}
            disabled={loading}
          >
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </Button>
        </div>
      </CardHeader>
      <CardContent className="space-y-3">
        {error && (
          <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
            <span>加载回调投递记录失败：{error}</span>
            <Button size="sm" variant="outline" onClick={() => setRefreshKey((k) => k + 1)}>
              重试
            </Button>
          </div>
        )}
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>event</TableHead>
              <TableHead>status</TableHead>
              <TableHead>attempts</TableHead>
              <TableHead>lastError</TableHead>
              <TableHead>lastStatusCode</TableHead>
              <TableHead>createdAt</TableHead>
              <TableHead>deliveredAt</TableHead>
              <TableHead>deadAt</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading && items.length === 0 && (
              <TableRow>
                <TableCell colSpan={8} className="py-6 text-center text-muted-foreground">
                  正在加载回调投递记录…
                </TableCell>
              </TableRow>
            )}
            {!loading && !error && items.length === 0 && (
              <TableRow>
                <TableCell colSpan={8} className="py-6 text-center text-muted-foreground">
                  该请求暂无回调投递记录
                </TableCell>
              </TableRow>
            )}
            {items.map((item) => {
              const meta = callbackDeliveryStatusMeta(item.status);
              return (
                <TableRow key={item.id}>
                  <TableCell>
                    <code className="rounded bg-muted px-1 text-xs">{item.event}</code>
                  </TableCell>
                  <TableCell>
                    <Badge variant={meta.variant}>{meta.label}</Badge>
                  </TableCell>
                  <TableCell className="text-xs">{item.attempts}</TableCell>
                  <TableCell className="text-xs">{item.lastError ?? '—'}</TableCell>
                  <TableCell className="text-xs">
                    {item.lastStatusCode !== null ? item.lastStatusCode : '—'}
                  </TableCell>
                  <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                    {formatTimestamp(item.createdAt)}
                  </TableCell>
                  <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                    {formatTimestamp(item.deliveredAt)}
                  </TableCell>
                  <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                    {formatTimestamp(item.deadAt)}
                  </TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
      </CardContent>
    </Card>
  );
}
