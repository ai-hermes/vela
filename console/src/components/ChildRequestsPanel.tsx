import { useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';
import { ChevronDown, ChevronRight, Loader2 } from 'lucide-react';
import { listAgents, listRequests } from '../api/client';
import { isTerminalStatus, type Request, type RequestListResponse } from '../api/types';
import { createPollController } from '../lib/requestPolling';
import {
  extractRejectedSubagentCalls,
  type RejectedSubagentCall,
} from '../lib/toolCalls';
import { errorMessage } from '../lib/utils';
import { StatusBadge } from './StatusBadge';
import type { RequestToolCallsState } from './ToolCallsPanel';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent, CardHeader, CardTitle } from './ui/card';

const PAGE_SIZE = 10;
const MAX_DEPTH = 5;

interface BranchProps {
  parent: Request;
  depth: number;
  agentNames: ReadonlyMap<string, string>;
}

export function ChildRequestsPanel({
  request,
  toolHistory,
}: {
  request: Request;
  toolHistory: RequestToolCallsState;
}) {
  const [agentNames, setAgentNames] = useState<ReadonlyMap<string, string>>(() => new Map());
  const rejectedCalls = useMemo(
    () => extractRejectedSubagentCalls(toolHistory.records),
    [toolHistory.records],
  );
  useEffect(() => {
    let active = true;
    void listAgents().then(({ agents }) => {
      if (active) setAgentNames(new Map(agents.map(({ id, name }) => [id, name])));
    }).catch(() => {
      // Agent IDs remain visible when names cannot be loaded.
    });
    return () => { active = false; };
  }, []);

  return (
    <Card>
      <CardHeader><CardTitle>子请求</CardTitle></CardHeader>
      <CardContent className="space-y-4">
        <ChildBranch parent={request} depth={1} agentNames={agentNames} />
        <RejectedSubagentCalls rejectedCalls={rejectedCalls} toolHistory={toolHistory} />
      </CardContent>
    </Card>
  );
}

function ChildBranch(props: BranchProps) {
  const [cursors, setCursors] = useState<string[]>([]);
  const cursor = cursors.at(-1);
  return (
    <ChildPage
      key={cursor ?? ''}
      {...props}
      cursor={cursor}
      onPrevious={cursor ? () => setCursors((current) => current.slice(0, -1)) : undefined}
      onNext={(next) => setCursors((current) => [...current, next])}
    />
  );
}

function ChildPage({ parent, depth, agentNames, cursor, onPrevious, onNext }: BranchProps & {
  cursor?: string;
  onPrevious?: () => void;
  onNext: (cursor: string) => void;
}) {
  const [page, setPage] = useState<RequestListResponse | null>(null);
  const [error, setError] = useState('');
  const [attempt, setAttempt] = useState(0);
  const [now, setNow] = useState(Date.now);
  const parentId = parent.id;
  const parentActive = !isTerminalStatus(parent.status);
  const hasActiveChildren = page?.items.some((item) => !isTerminalStatus(item.status));

  useEffect(() => {
    if (!hasActiveChildren) return;
    const tick = () => setNow(Date.now());
    tick();
    const timer = window.setInterval(tick, 1000);
    return () => window.clearInterval(timer);
  }, [hasActiveChildren]);

  useEffect(() => {
    const controller = new AbortController();
    let loaded = false;
    const poller = createPollController({ isActive: () => !controller.signal.aborted, poll: refresh });

    async function refresh() {
      try {
        const result = await listRequests({ parentRequestId: parentId, limit: PAGE_SIZE, cursor }, controller.signal);
        if (controller.signal.aborted) return;
        loaded = true;
        setPage(result);
        setError('');
        if (parentActive || result.items.some((item) => !isTerminalStatus(item.status))) {
          poller.start();
        } else {
          poller.stop();
        }
      } catch (err) {
        if (!controller.signal.aborted && !loaded) setError(errorMessage(err));
      }
    }

    void refresh();
    return () => {
      controller.abort();
      poller.stop();
    };
  }, [parentId, parentActive, cursor, attempt]);

  const nextCursor = page?.nextCursor;
  return (
    <div className="space-y-2">
      {error ? (
        <div className="flex flex-wrap items-center gap-2 text-sm">
          <span role="alert" className="text-destructive">加载子请求失败：{error}</span>
          <Button size="sm" variant="outline" onClick={() => {
            setError('');
            setAttempt((value) => value + 1);
          }}>重试</Button>
        </div>
      ) : !page ? (
        <p role="status" className="text-sm text-muted-foreground">正在加载子请求…</p>
      ) : page.items.length === 0 ? (
        <p className="text-sm text-muted-foreground">暂无子请求</p>
      ) : (
        <ul className="divide-y rounded-md border">
          {page.items.map((request) => (
            <ChildRequest key={request.id} request={request} depth={depth} agentNames={agentNames} now={now} />
          ))}
        </ul>
      )}
      {(onPrevious || nextCursor) && (
        <div className="flex gap-2">
          {onPrevious && <Button size="sm" variant="outline" onClick={onPrevious}>上一页</Button>}
          {nextCursor && <Button size="sm" variant="outline" onClick={() => onNext(nextCursor)}>下一页</Button>}
        </div>
      )}
    </div>
  );
}

function RejectedSubagentCalls({
  rejectedCalls,
  toolHistory,
}: {
  rejectedCalls: readonly RejectedSubagentCall[];
  toolHistory: RequestToolCallsState;
}) {
  const { nextCursor, error, loading, loadingMore, loadMore } = toolHistory;
  const hasRejections = rejectedCalls.length > 0;
  if (!hasRejections && !nextCursor && !error) return null;

  return (
    <section className="space-y-2" aria-labelledby={hasRejections ? 'rejected-subagent-calls-heading' : undefined}>
      {(hasRejections || nextCursor) && (
        <div className="flex flex-wrap items-center justify-between gap-2">
          {hasRejections && (
            <h4 id="rejected-subagent-calls-heading" className="text-sm font-medium">未创建的调用</h4>
          )}
          {nextCursor && (
            <Button
              className="ml-auto"
              size="sm"
              variant="outline"
              onClick={() => void loadMore()}
              disabled={loading || loadingMore}
            >
              {loadingMore && <Loader2 className="h-4 w-4 animate-spin" />}
              加载更多工具历史
            </Button>
          )}
        </div>
      )}
      {error ? (
        <p role="status" className="text-xs text-muted-foreground">
          工具历史不完整，未创建的调用可能缺失：{error}
        </p>
      ) : nextCursor ? (
        <p role="status" className="text-xs text-muted-foreground">
          仅加载了部分工具历史，未创建的调用可能未显示完整。
        </p>
      ) : null}
      {hasRejections && (
        <ul className="divide-y rounded-md border" aria-label="未创建的调用">
          {rejectedCalls.map((call) => (
            <RejectedSubagentCallRow key={call.callId} rejection={call} />
          ))}
        </ul>
      )}
    </section>
  );
}

function RejectedSubagentCallRow({ rejection }: { rejection: RejectedSubagentCall }) {
  return (
    <li className="p-2 sm:p-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm">
        <span className="h-9 w-9 shrink-0" aria-hidden="true" />
        <span className="min-w-0 break-all font-medium">{rejection.agent}</span>
        <Badge variant="warning">未创建</Badge>
        <code className="rounded bg-muted px-1.5 py-0.5 text-xs text-muted-foreground">
          {rejection.code}
        </code>
      </div>
      <p className="mt-1 break-words text-xs text-destructive sm:pl-12">
        {rejection.message || '未提供错误消息'}
      </p>
    </li>
  );
}

function ChildRequest({ request, depth, agentNames, now }: {
  request: Request;
  depth: number;
  agentNames: ReadonlyMap<string, string>;
  now: number;
}) {
  const [expanded, setExpanded] = useState(false);
  const agent = agentNames.get(request.agentId) ?? request.agentId;
  const endTime = isTerminalStatus(request.status) ? Date.parse(request.updatedAt) : now;
  const seconds = Math.max(0, endTime - Date.parse(request.createdAt)) / 1000;
  return (
    <li className="p-2 sm:p-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm">
        {depth < MAX_DEPTH && (
          <Button
            variant="ghost"
            size="icon"
            aria-expanded={expanded}
            aria-label={`${expanded ? '收起' : '展开'} ${agent} 的子请求`}
            onClick={() => setExpanded(!expanded)}
          >
            {expanded ? <ChevronDown aria-hidden="true" /> : <ChevronRight aria-hidden="true" />}
          </Button>
        )}
        <Link to={`/requests/${encodeURIComponent(request.id)}`} className="min-w-0 break-all font-medium underline underline-offset-4">
          {agent}
        </Link>
        <StatusBadge status={request.status} />
        <span className="text-muted-foreground">耗时 {Number.isFinite(seconds) ? `${seconds.toFixed(1)} 秒` : '—'}</span>
        <span className="text-muted-foreground">Token {request.tokensUsed?.toLocaleString() ?? '—'}</span>
      </div>
      {request.status === 'failed' && (request.failure || request.lastError) && (
        <p className="mt-1 break-words text-xs text-destructive">
          {request.failure?.reason || request.lastError || request.failure?.kind}
        </p>
      )}
      {expanded && (
        <div className="mt-2 pl-2 sm:pl-4">
          <ChildBranch parent={request} depth={depth + 1} agentNames={agentNames} />
        </div>
      )}
    </li>
  );
}
