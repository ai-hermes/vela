import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { ChevronDown, ChevronRight } from 'lucide-react';
import { listAgents, listRequests } from '../api/client';
import { isTerminalStatus, type Request, type RequestListResponse } from '../api/types';
import { createPollController } from '../lib/requestPolling';
import type { RejectedSubagentCall } from '../lib/toolCalls';
import { errorMessage } from '../lib/utils';
import { StatusBadge } from './StatusBadge';
import { Badge } from './ui/badge';
import { Button } from './ui/button';
import { Card, CardContent, CardHeader, CardTitle } from './ui/card';

const PAGE_SIZE = 10;
const MAX_DEPTH = 5;

interface BranchProps {
  parent: Request;
  depth: number;
  agentNames: ReadonlyMap<string, string>;
  rejectedCalls?: readonly RejectedSubagentCall[];
}

export function ChildRequestsPanel({
  request,
  rejectedCalls = [],
}: {
  request: Request;
  rejectedCalls?: readonly RejectedSubagentCall[];
}) {
  const [agentNames, setAgentNames] = useState<ReadonlyMap<string, string>>(() => new Map());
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
      <CardContent>
        <ChildBranch parent={request} depth={1} agentNames={agentNames} rejectedCalls={rejectedCalls} />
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

function ChildPage({ parent, depth, agentNames, rejectedCalls, cursor, onPrevious, onNext }: BranchProps & {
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
  const rejected = rejectedCalls ?? [];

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
      ) : page.items.length === 0 && rejected.length === 0 ? (
        <p className="text-sm text-muted-foreground">暂无子请求</p>
      ) : (
        <ul className="divide-y rounded-md border">
          {page.items.map((request) => (
            <ChildRequest key={request.id} request={request} depth={depth} agentNames={agentNames} now={now} />
          ))}
          {rejected.map((call) => (
            <RejectedSubagentCallRow key={call.callId} rejection={call} />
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
