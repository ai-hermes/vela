import { useCallback, useEffect, useRef, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import { Button } from '../components/ui/button.js';
import { Badge } from '../components/ui/badge.js';
import { cn, formatTimestamp } from '../lib/utils.js';
import { describeMcpRevisionsError, listMcpRevisions, type McpRevision } from './mcpRevisionApi.js';
import { McpRevisionPanel } from './McpRevisionPanel.js';

type LoadState =
  | { kind: 'loading' }
  | { kind: 'error'; message: string }
  | { kind: 'ready'; revisions: McpRevision[] };

const statusVariant: Record<McpRevision['status'], 'default' | 'outline' | 'success' | 'warning' | 'destructive'> = {
  active: 'success',
  pending_approval: 'warning',
  draft: 'outline',
  rejected: 'destructive',
  archived: 'outline',
};

export function RevisionsPanel({
  tenantId,
  agentId,
  agentName,
}: {
  tenantId: string;
  agentId: string;
  agentName: string;
}) {
  const [state, setState] = useState<LoadState>({ kind: 'loading' });
  const [highlightId, setHighlightId] = useState<string | null>(null);
  const requestRef = useRef(0);

  const load = useCallback(async (quiet = false) => {
    const requestId = requestRef.current + 1;
    requestRef.current = requestId;
    // Quiet reloads (after a restore) keep the current list mounted so the
    // source panel's outcome state survives the refresh.
    if (!quiet) setState({ kind: 'loading' });
    try {
      const revisions = await listMcpRevisions(tenantId, agentId);
      if (requestRef.current !== requestId) return;
      setState({ kind: 'ready', revisions });
    } catch (error) {
      if (requestRef.current !== requestId) return;
      setState({ kind: 'error', message: describeMcpRevisionsError(error) });
    }
  }, [tenantId, agentId]);

  useEffect(() => {
    void load();
  }, [load]);

  const onRestored = useCallback(
    (revisionId: string) => {
      setHighlightId(revisionId);
      void load(true);
    },
    [load],
  );

  const ready = state.kind === 'ready';

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-2">
        <p className="text-sm text-muted-foreground">
          Config revisions · {agentName}（最新在前，上限 100 条）
        </p>
        <Button variant="outline" size="sm" disabled={!ready} onClick={() => void load()}>
          <RefreshCw className={`h-4 w-4 ${state.kind === 'loading' ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </div>
      {state.kind === 'loading' && (
        <p role="status" className="text-sm text-muted-foreground">正在加载 config revisions…</p>
      )}
      {state.kind === 'error' && (
        <p role="alert" className="text-sm text-destructive">{state.message}</p>
      )}
      {ready && state.revisions.length === 0 && (
        <p role="status" className="text-sm text-muted-foreground">暂无 config revision。</p>
      )}
      {ready &&
        state.revisions.map((revision) => (
          <div
            key={revision.revisionId}
            id={`revision-${revision.revisionId}`}
            className={cn(
              'rounded-md border p-3',
              highlightId === revision.revisionId && 'ring-2 ring-emerald-400',
            )}
          >
            <div className="mb-2 flex flex-wrap items-center gap-2 text-xs">
              <code className="rounded bg-muted px-1">{revision.revisionId}</code>
              <Badge variant={statusVariant[revision.status]}>{revision.status}</Badge>
              {revision.restoredFrom && (
                <span className="text-muted-foreground">
                  恢复自 <code>{revision.restoredFrom}</code>
                </span>
              )}
              <span className="text-muted-foreground">
                activated {formatTimestamp(revision.activatedAt)}
              </span>
              {highlightId === revision.revisionId && (
                <Badge variant="success">恢复成功</Badge>
              )}
            </div>
            <McpRevisionPanel revision={revision} onRestored={onRestored} />
          </div>
        ))}
    </div>
  );
}
