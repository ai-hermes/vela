import { useEffect, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { RefreshCw, RotateCcw } from 'lucide-react';
import {
  listAdminCallbackDeliveries,
  listCallbackDeliveries,
  redriveAdminCallbackDelivery,
  redriveCallbackDelivery,
} from '../api/client';
import {
  CALLBACK_DELIVERY_EVENTS,
  CALLBACK_DELIVERY_STATUSES,
  type CallbackDelivery,
  type CallbackDeliveryEvent,
  type CallbackDeliveryStatus,
} from '../api/types';
import { useAuthStore } from '../stores/auth';
import {
  callbackDeliveryStatusMeta,
  callbackRedriveConfirm,
  describeCallbackDeliveriesError,
  describeCallbackRedriveError,
  validateCallbackDeliveryFilters,
} from '../lib/callbackDeliveries';
import { formatTimestamp } from '../lib/utils';
import { TokenRequired } from '../components/TokenRequired';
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

function initialStatus(value: string | null): CallbackDeliveryStatus | '' {
  return value && CALLBACK_DELIVERY_STATUSES.includes(value as CallbackDeliveryStatus)
    ? (value as CallbackDeliveryStatus)
    : '';
}

function initialEvent(value: string | null): CallbackDeliveryEvent | '' {
  return value && CALLBACK_DELIVERY_EVENTS.includes(value as CallbackDeliveryEvent)
    ? (value as CallbackDeliveryEvent)
    : '';
}

export function CallbackDeadLettersPage() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const adminSession = useAuthStore((s) => s.adminSession);
  const authLoading = useAuthStore((s) => s.loading);
  const [searchParams] = useSearchParams();
  const tenantMode = Boolean(tenantSession);
  const adminMode = !tenantMode && Boolean(adminSession);

  const [adminTenantId, setAdminTenantId] = useState('');
  const [status, setStatus] = useState<CallbackDeliveryStatus | ''>(() =>
    initialStatus(searchParams.get('status')),
  );
  const [event, setEvent] = useState<CallbackDeliveryEvent | ''>(() =>
    initialEvent(searchParams.get('event')),
  );
  const [requestId, setRequestId] = useState(() => searchParams.get('requestId') ?? '');
  const [endpointId, setEndpointId] = useState('');
  const [limit, setLimit] = useState(20);
  const [history, setHistory] = useState<string[]>(['']);
  const [refreshKey, setRefreshKey] = useState(0);
  const [items, setItems] = useState<CallbackDelivery[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [redrivingId, setRedrivingId] = useState<string | null>(null);
  const [actionError, setActionError] = useState('');
  const [actionNotice, setActionNotice] = useState('');

  const cursor = history[history.length - 1];
  const trimmedRequestId = requestId.trim();
  const trimmedEndpointId = endpointId.trim();
  const trimmedAdminTenantId = adminTenantId.trim();

  useEffect(() => {
    if (!tenantMode) {
      setItems([]);
      setNextCursor(null);
      setHistory(['']);
    }
  }, [tenantMode, adminMode]);

  useEffect(() => {
    if (authLoading) return;
    if (!tenantMode && !adminMode) return;
    if (adminMode && !trimmedAdminTenantId) {
      setLoading(false);
      setItems([]);
      setNextCursor(null);
      setError('');
      return;
    }
    const validationError = validateCallbackDeliveryFilters({
      requestId: trimmedRequestId,
      endpointId: trimmedEndpointId,
    });
    if (validationError) {
      setLoading(false);
      setError(validationError);
      setItems([]);
      setNextCursor(null);
      return;
    }

    const controller = new AbortController();
    setLoading(true);
    setError('');
    setActionError('');
    const query = {
      status: status || undefined,
      event: event || undefined,
      requestId: trimmedRequestId || undefined,
      endpointId: trimmedEndpointId || undefined,
      limit,
      cursor: cursor || undefined,
    };
    const request = tenantMode
      ? listCallbackDeliveries(query)
      : listAdminCallbackDeliveries(trimmedAdminTenantId, query);
    request
      .then((response) => {
        if (controller.signal.aborted) return;
        setItems(response.items ?? []);
        setNextCursor(response.nextCursor ?? null);
      })
      .catch((err) => {
        if (controller.signal.aborted) return;
        if (err instanceof DOMException && err.name === 'AbortError') return;
        setError(`加载回调投递列表失败：${describeCallbackDeliveriesError(err)}`);
        setItems([]);
        setNextCursor(null);
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [
    authLoading,
    tenantMode,
    adminMode,
    trimmedAdminTenantId,
    status,
    event,
    trimmedRequestId,
    trimmedEndpointId,
    limit,
    cursor,
    refreshKey,
  ]);

  const resetPaging = () => setHistory(['']);

  const onRedrive = async (delivery: CallbackDelivery) => {
    if (delivery.status !== 'dead' || redrivingId) return;
    if (!window.confirm(callbackRedriveConfirm(delivery))) return;
    setRedrivingId(delivery.id);
    setActionError('');
    setActionNotice('');
    try {
      if (tenantMode) {
        await redriveCallbackDelivery(delivery.id);
      } else {
        await redriveAdminCallbackDelivery(trimmedAdminTenantId, delivery.id);
      }
      setActionNotice(`投递 ${delivery.id} 已重投（status=pending）`);
      setRefreshKey((k) => k + 1);
    } catch (err) {
      setActionError(describeCallbackRedriveError(err));
    } finally {
      setRedrivingId(null);
    }
  };

  if (authLoading) {
    return (
      <Card>
        <CardContent className="py-10 text-center text-sm text-muted-foreground">
          正在恢复会话…
        </CardContent>
      </Card>
    );
  }

  if (!tenantMode && !adminMode) {
    return (
      <div className="space-y-4">
        <TokenRequired hint="登录 tenant 后查看当前租户的回调死信；也可登录 admin 后按 tenantId 查看。" />
      </div>
    );
  }

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle>回调死信</CardTitle>
          <CardDescription>
            {tenantMode ? (
              <>
                通过 <code>GET /v1/callback-deliveries</code> 分页查看本租户的回调投递记录，
                可对 <code>dead</code> 记录重投；仅展示安全字段，不包含 payload/secret/URL。
              </>
            ) : (
              <>
                通过 <code>GET /admin/v1/tenants/:tenantId/callback-deliveries</code>{' '}
                查看指定租户的回调投递记录，可对 <code>dead</code> 记录重投。
              </>
            )}
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          {adminMode && (
            <div className="space-y-1.5">
              <Label htmlFor="callback-admin-tenant">tenantId</Label>
              <Input
                id="callback-admin-tenant"
                className="w-64"
                placeholder="输入租户 id"
                value={adminTenantId}
                onChange={(e) => {
                  setAdminTenantId(e.target.value);
                  resetPaging();
                }}
              />
            </div>
          )}
          <div className="flex flex-wrap items-end gap-3">
            <div className="space-y-1.5">
              <Label htmlFor="callback-status-filter">status</Label>
              <Select
                id="callback-status-filter"
                className="w-40"
                value={status}
                onChange={(e) => {
                  setStatus(e.target.value as CallbackDeliveryStatus | '');
                  resetPaging();
                }}
              >
                <option value="">全部</option>
                {CALLBACK_DELIVERY_STATUSES.map((value) => (
                  <option key={value} value={value}>
                    {value}
                  </option>
                ))}
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="callback-event-filter">event</Label>
              <Select
                id="callback-event-filter"
                className="w-48"
                value={event}
                onChange={(e) => {
                  setEvent(e.target.value as CallbackDeliveryEvent | '');
                  resetPaging();
                }}
              >
                <option value="">全部</option>
                {CALLBACK_DELIVERY_EVENTS.map((value) => (
                  <option key={value} value={value}>
                    {value}
                  </option>
                ))}
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="callback-request-filter">requestId</Label>
              <Input
                id="callback-request-filter"
                className="w-64"
                placeholder="UUID requestId"
                value={requestId}
                onChange={(e) => {
                  setRequestId(e.target.value);
                  resetPaging();
                }}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="callback-endpoint-filter">endpointId</Label>
              <Input
                id="callback-endpoint-filter"
                className="w-64"
                placeholder="UUID endpointId"
                value={endpointId}
                onChange={(e) => {
                  setEndpointId(e.target.value);
                  resetPaging();
                }}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="callback-limit-filter">limit</Label>
              <Select
                id="callback-limit-filter"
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
          {actionError && (
            <div role="alert" className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              {actionError}
            </div>
          )}
          {actionNotice && (
            <div role="status" className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
              {actionNotice}
            </div>
          )}

          <div className="overflow-x-auto">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>event</TableHead>
                  <TableHead>status</TableHead>
                  <TableHead>id</TableHead>
                  <TableHead>requestId</TableHead>
                  <TableHead>endpointId</TableHead>
                  <TableHead>attempts</TableHead>
                  <TableHead>lastError</TableHead>
                  <TableHead>lastStatusCode</TableHead>
                  <TableHead>createdAt</TableHead>
                  <TableHead>deliveredAt</TableHead>
                  <TableHead>deadAt</TableHead>
                  <TableHead>操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {loading && items.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={12} className="py-8 text-center text-muted-foreground">
                      正在加载…
                    </TableCell>
                  </TableRow>
                )}
                {!loading && !error && items.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={12} className="py-8 text-center text-muted-foreground">
                      暂无回调投递记录
                    </TableCell>
                  </TableRow>
                )}
                {items.map((item) => {
                  const meta = callbackDeliveryStatusMeta(item.status);
                  return (
                    <TableRow key={item.id}>
                      <TableCell className="whitespace-nowrap">
                        <code className="rounded bg-muted px-1 text-xs">{item.event}</code>
                      </TableCell>
                      <TableCell>
                        <Badge variant={meta.variant}>{meta.label}</Badge>
                      </TableCell>
                      <TableCell className="font-mono text-[11px]">{item.id}</TableCell>
                      <TableCell className="font-mono text-[11px]">{item.requestId}</TableCell>
                      <TableCell className="font-mono text-[11px]">
                        {item.endpointId ?? '—'}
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
                      <TableCell>
                        {item.status === 'dead' ? (
                          <Button
                            size="sm"
                            variant="outline"
                            disabled={redrivingId !== null}
                            onClick={() => void onRedrive(item)}
                          >
                            <RotateCcw className="h-3.5 w-3.5" />
                            {redrivingId === item.id ? '重投中…' : '重投'}
                          </Button>
                        ) : (
                          <span className="text-xs text-muted-foreground">—</span>
                        )}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </div>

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
