import { useEffect, useState } from 'react';
import { Button } from '../components/ui/button.js';
import { Card, CardContent, CardHeader, CardTitle } from '../components/ui/card.js';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../components/ui/table.js';
import { describeAuditEventsError, listAuditEvents, type AuditEventsPage } from './auditEventsApi.js';

const pageSize = 50;

type LoadState =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; page: AuditEventsPage };

export function AuditEventsPanel() {
  const [query, setQuery] = useState<{ cursor?: string }>({});
  const [state, setState] = useState<LoadState>({ kind: 'loading' });

  useEffect(() => {
    const controller = new AbortController();
    void listAuditEvents({ cursor: query.cursor, limit: pageSize }, controller.signal).then(
      (page) => {
        if (!controller.signal.aborted) setState({ kind: 'ready', page });
      },
      (error: unknown) => {
        if (!controller.signal.aborted) setState({ kind: 'error', message: describeAuditEventsError(error) });
      },
    );
    return () => controller.abort();
  }, [query]);

  function load(cursor?: string) {
    setState({ kind: 'loading' });
    setQuery({ cursor });
  }

  const page = state.kind === 'ready' ? state.page : null;
  const nextCursor = page?.nextCursor;
  const loading = state.kind === 'loading';

  return (
    <Card>
      <CardHeader>
        <CardTitle className="text-base">租户审计事件</CardTitle>
      </CardHeader>
      <CardContent className="space-y-3">
        <div className="min-h-12">
          {loading && <p role="status" className="text-sm text-muted-foreground">正在加载审计事件…</p>}
          {state.kind === 'error' && <p role="alert" className="text-sm text-destructive">{state.message}</p>}
          {page?.items.length === 0 && (
            <p role="status" className="text-sm text-muted-foreground">暂无审计事件。</p>
          )}
          {!!page?.items.length && (
            <Table aria-label="租户审计事件">
              <TableHeader>
                <TableRow>
                  <TableHead scope="col">发生时间</TableHead>
                  <TableHead scope="col">事件</TableHead>
                  <TableHead scope="col">结果</TableHead>
                  <TableHead scope="col">发起者类型</TableHead>
                  <TableHead scope="col">事件 ID</TableHead>
                  <TableHead scope="col">Agent ID</TableHead>
                  <TableHead scope="col">请求 ID</TableHead>
                  <TableHead scope="col">元数据</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {page.items.map((item) => (
                  <TableRow key={item.id}>
                    <TableCell className="whitespace-nowrap">
                      {item.occurredAt ? <time dateTime={item.occurredAt}>{item.occurredAt}</time> : '—'}
                    </TableCell>
                    <TableCell><code>{item.eventType}</code></TableCell>
                    <TableCell>{item.outcome}</TableCell>
                    <TableCell>{item.actorType}</TableCell>
                    <TableCell className="break-all">{item.id}</TableCell>
                    <TableCell className="break-all">{item.agentId ?? '—'}</TableCell>
                    <TableCell className="break-all">{item.requestId ?? '—'}</TableCell>
                    <TableCell>
                      <code className="break-all">
                        {Object.keys(item.metadata).length > 0 ? JSON.stringify(item.metadata) : '—'}
                      </code>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </div>
        <div className="flex flex-wrap gap-2" role="group" aria-label="审计事件分页">
          <Button type="button" variant="outline" disabled={loading} onClick={() => load()}>
            {query.cursor ? '返回第一页' : '刷新'}
          </Button>
          <Button
            type="button"
            variant="outline"
            disabled={!nextCursor}
            onClick={() => { if (nextCursor) load(nextCursor); }}
          >
            下一页
          </Button>
        </div>
      </CardContent>
    </Card>
  );
}
