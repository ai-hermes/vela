import { useId, useRef, useState, type ReactNode } from 'react';
import { ApiError } from '../api/client.js';
import { Button } from '../components/ui/button.js';
import { useAuthStore } from '../stores/auth.js';
import { restoreMcpRevision, type McpRevision, type RestoreResult } from './mcpRevisionApi.js';

export function McpRevisionPanel({ revision, onRestored }: {
  revision: McpRevision;
  /** Called after a restore response names a copy, so the list can refresh and anchor it. */
  onRestored?: (revisionId: string) => void;
}) {
  const restoredFrom = revision.restoredFrom;

  const servers = revision.config.mcpServers;
  const entries = servers && Object.entries(servers);
  return (
    <section aria-label="Revision MCP 配置" className="space-y-3 rounded-md border p-4 text-sm">
      <h3 className="font-medium">MCP 服务</h3>
      {restoredFrom && (
        <p className="text-xs text-muted-foreground">
          恢复自 <code>{restoredFrom}</code>
        </p>
      )}
      {entries === undefined ? (
        <p>未声明 MCP 服务，沿用运行环境默认配置。</p>
      ) : entries.length === 0 ? (
        <p>已显式清空全部 MCP 服务。</p>
      ) : (
        <dl className="space-y-2">
          {entries.map(([name, { url, auth }]) => (
            <div key={name} className="break-all rounded-md border p-2">
              <dt className="font-medium">{name}</dt>
              <dd><code>{url}</code></dd>
              {auth?.credentialRef && <dd>credentialRef <code>{auth.credentialRef}</code></dd>}
              {auth?.audience && <dd>OBO audience <code>{auth.audience}</code></dd>}
            </div>
          ))}
        </dl>
      )}
      <RestoreControl
        key={JSON.stringify([revision.tenantId, revision.agentId, revision.revisionId])}
        revision={revision}
        onRestored={onRestored}
      />
    </section>
  );
}

function restoreDisabledReason({ status, activatedAt }: McpRevision): string | undefined {
  if (status === 'active') return '当前生效的 revision 无法恢复。';
  if (status !== 'archived') return '只有已归档的 revision 可以恢复。';
  if (!activatedAt) return '此归档 revision 从未激活，无法恢复。';
}

function resultMessage(result: RestoreResult): ReactNode {
  if (result.kind === 'unavailable') {
    return result.copyCreated
      ? '已创建恢复副本，但配置 bundle 暂时无法发布。请使用原幂等键重试。'
      : '恢复服务暂不可用，副本状态未确认。请使用原幂等键重试。';
  }
  const { revisionId, status } = result;
  const link = (
    <a
      className="font-medium underline underline-offset-2"
      href={`#revision-${revisionId}`}
    >
      {revisionId}
    </a>
  );
  switch (status) {
    case 'pending_approval':
      return <>恢复副本 {link} 待审批（pending_approval）。请由另一位管理员批准。</>;
    case 'active':
      return <>恢复副本 {link} 已激活。</>;
    case 'rejected':
      return <>恢复副本 {link} 已被拒绝。</>;
    case 'archived':
      return <>恢复副本 {link} 已归档。</>;
  }
}

function RestoreControl({ revision, onRestored }: {
  revision: McpRevision;
  onRestored?: (revisionId: string) => void;
}) {
  const sessionToken = useAuthStore((state) => state.adminSession?.csrfToken);
  const reasonId = useId();
  const reason = restoreDisabledReason(revision) ?? (!sessionToken ? '请先登录管理员会话。' : undefined);
  const requestInFlight = useRef(false);
  const [busy, setBusy] = useState(false);
  const [outcome, setOutcome] = useState<{ sessionToken: string; result?: RestoreResult; error?: string }>();
  const current = outcome?.sessionToken === sessionToken ? outcome : undefined;
  const result = current?.result;
  const pending = result?.kind === 'revision' && result.status === 'pending_approval';
  // Rejected or archived copies are terminal for their idempotency key; the API
  // discards that key so Restore can start a fresh operation.
  const complete = result?.kind === 'revision' && result.status === 'active';

  async function restore() {
    if (reason || !sessionToken || requestInFlight.current || complete) return;
    requestInFlight.current = true;
    setBusy(true);
    try {
      const result = await restoreMcpRevision(revision);
      setOutcome({ sessionToken, result });
      if (result.kind === 'revision') onRestored?.(result.revisionId);
    } catch (error) {
      let message = '请求超时或未收到有效结果。请使用原幂等键重试。';
      if (error instanceof ApiError) {
        message = error.status === 401
          ? '管理员会话已失效，请重新登录。'
          : `Restore 请求失败（HTTP ${error.status}）。请检查权限和 revision 状态后重试。`;
        if (error.status === 401) void useAuthStore.getState().refreshSession();
      }
      setOutcome({ sessionToken, result, error: message });
    } finally {
      requestInFlight.current = false;
      setBusy(false);
    }
  }

  let buttonLabel = 'Restore';
  if (busy) buttonLabel = '正在处理…';
  else if (pending) buttonLabel = '刷新审批状态';
  else if (result?.kind === 'unavailable' || current?.error) buttonLabel = '重试 Restore';

  return (
    <div className="space-y-2">
      <Button type="button" size="sm" disabled={Boolean(reason) || busy || complete}
        aria-describedby={reason ? reasonId : undefined} onClick={() => void restore()}>
        {buttonLabel}
      </Button>
      {reason && <p id={reasonId} className="text-muted-foreground">{reason}</p>}
      {result && <p role="status">{resultMessage(result)}</p>}
      {current?.error && <p role="alert" className="text-destructive">{current.error}</p>}
    </div>
  );
}
