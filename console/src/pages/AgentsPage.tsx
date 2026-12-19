import { useEffect, useRef, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import { ApiError, listAggregateBindings, patchAgentEnabled } from '../api/client';
import type { Agent, AggregateBinding } from '../api/types';
import { errorMessage, formatTimestamp } from '../lib/utils';
import {
  aggregateBindingStateMeta,
  describeAggregateBindingsError,
  normalizeIsolationPolicy,
} from '../lib/aggregateBindings';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { TokenRequired } from '../components/TokenRequired';
import { Badge } from '../components/ui/badge';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '../components/ui/table';

interface BindingsPanelState {
  agentId: string;
  loading: boolean;
  bindings: AggregateBinding[];
  error: string;
}

export function AgentsPage() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const authLoading = useAuthStore((s) => s.loading);
  const adminSession = useAuthStore((s) => s.adminSession);
  const tenantId = tenantSession?.tenantId ?? '';
  const agents = useAgentsStore((s) => s.agents);
  const loading = useAgentsStore((s) => s.loading);
  const error = useAgentsStore((s) => s.error);
  const load = useAgentsStore((s) => s.load);
  const updateAgent = useAgentsStore((s) => s.updateAgent);
  const reset = useAgentsStore((s) => s.reset);
  const [pendingId, setPendingId] = useState('');
  const [toggleError, setToggleError] = useState('');
  const [toggleMessage, setToggleMessage] = useState('');
  const [expandedAgentId, setExpandedAgentId] = useState('');
  const [bindingsPanel, setBindingsPanel] = useState<BindingsPanelState | null>(null);
  const bindingsRequestRef = useRef(0);

  const closeBindingsPanel = () => {
    bindingsRequestRef.current += 1;
    setExpandedAgentId('');
    setBindingsPanel(null);
  };

  useEffect(() => {
    bindingsRequestRef.current += 1;
    setExpandedAgentId('');
    setBindingsPanel(null);
    if (tenantId) void load();
    else reset();
  }, [tenantId, load, reset]);

  const onRefreshAgents = () => {
    closeBindingsPanel();
    void load();
  };

  const onToggle = async (agentId: string, agentTenantId: string, enabled: boolean) => {
    if (!adminSession) {
      setToggleError('请先在 Admin 页登录 admin');
      return;
    }
    setPendingId(agentId);
    setToggleError('');
    setToggleMessage('');
    try {
      const response = await patchAgentEnabled(agentTenantId, agentId, enabled);
      updateAgent(response.agent);
      setToggleMessage(`Agent ${response.agent.name} 已${enabled ? '启用' : '禁用'}`);
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        setToggleError('启用/禁用失败：管理员会话无效或已过期（401）');
      } else if (error instanceof ApiError && error.status === 404) {
        setToggleError('启用/禁用失败：Agent 不存在或不属于该租户（404）');
      } else {
        setToggleError(`启用/禁用失败：${errorMessage(error)}`);
      }
    } finally {
      setPendingId('');
    }
  };

  const loadBindings = async (agent: Agent) => {
    const requestId = bindingsRequestRef.current + 1;
    bindingsRequestRef.current = requestId;
    setExpandedAgentId(agent.id);
    if (!adminSession) {
      setBindingsPanel({ agentId: agent.id, loading: false, bindings: [], error: '' });
      return;
    }
    setBindingsPanel({ agentId: agent.id, loading: true, bindings: [], error: '' });
    try {
      const response = await listAggregateBindings(agent.tenantId, agent.id);
      if (bindingsRequestRef.current !== requestId) return;
      setBindingsPanel({
        agentId: agent.id,
        loading: false,
        bindings: response.aggregateBindings ?? [],
        error: '',
      });
    } catch (err) {
      if (bindingsRequestRef.current !== requestId) return;
      setBindingsPanel({
        agentId: agent.id,
        loading: false,
        bindings: [],
        error: describeAggregateBindingsError(err),
      });
    }
  };

  const onViewBindings = (agent: Agent) => {
    if (expandedAgentId === agent.id) {
      closeBindingsPanel();
      return;
    }
    void loadBindings(agent);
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

  if (!tenantSession) {
    return <TokenRequired hint="登录后可查看该租户注册的 Agent。" />;
  }

  const expandedAgent = expandedAgentId
    ? agents.find((agent) => agent.id === expandedAgentId)
    : undefined;
  const panel =
    expandedAgent && bindingsPanel?.agentId === expandedAgent.id ? bindingsPanel : null;

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader className="flex-row items-start justify-between gap-4">
          <div className="space-y-1.5">
            <CardTitle>Agents</CardTitle>
            <CardDescription>
              通过 <code>GET /v1/agents</code> 获取当前租户的 Agent。isolationPolicy 为{' '}
              <code>dedicated</code> 的 Agent 会为每个 aggregate 懒创建独立 Actor，首次请求时创建。
            </CardDescription>
          </div>
          <Button variant="outline" size="sm" onClick={onRefreshAgents} disabled={loading}>
            <RefreshCw className={`h-4 w-4 ${loading ? 'animate-spin' : ''}`} />
            刷新
          </Button>
        </CardHeader>
        <CardContent className="space-y-4">
          {error && (
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              加载 Agent 列表失败：{error}
            </div>
          )}
          {!adminSession && (
            <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
              未登录 admin：启用/禁用 Agent 与查看 aggregate bindings 需要 admin 会话，请先到 Admin
              页登录。
            </div>
          )}
          {toggleError && (
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              {toggleError}
            </div>
          )}
          {toggleMessage && (
            <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
              {toggleMessage}
            </div>
          )}
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>name</TableHead>
                <TableHead>enabled</TableHead>
                <TableHead>isolationPolicy</TableHead>
                <TableHead>isDefault</TableHead>
                <TableHead>id</TableHead>
                <TableHead>createdAt</TableHead>
                <TableHead>操作</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {loading && agents.length === 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    正在加载…
                  </TableCell>
                </TableRow>
              )}
              {!loading && !error && agents.length === 0 && (
                <TableRow>
                  <TableCell colSpan={7} className="py-8 text-center text-muted-foreground">
                    暂无 Agent
                  </TableCell>
                </TableRow>
              )}
              {agents.map((agent) => {
                const policy = normalizeIsolationPolicy(agent.isolationPolicy);
                const expanded = expandedAgentId === agent.id;
                return (
                  <TableRow key={agent.id}>
                    <TableCell className="font-medium">{agent.name}</TableCell>
                    <TableCell>
                      <Badge variant={agent.enabled ? 'success' : 'outline'}>
                        {agent.enabled ? 'enabled' : 'disabled'}
                      </Badge>
                    </TableCell>
                    <TableCell>
                      <Badge
                        variant={policy === 'dedicated' ? 'default' : 'outline'}
                        title={
                          policy === 'dedicated'
                            ? 'dedicated：每个 aggregate 独立 Actor，首次请求时懒创建'
                            : 'shared：所有 aggregate 共享 Actor'
                        }
                      >
                        {policy}
                      </Badge>
                    </TableCell>
                    <TableCell>
                      {agent.isDefault ? <Badge variant="warning">默认</Badge> : '—'}
                    </TableCell>
                    <TableCell>
                      <code className="rounded bg-muted px-1 text-xs">{agent.id}</code>
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground">
                      {formatTimestamp(agent.createdAt)}
                    </TableCell>
                    <TableCell>
                      <div className="flex flex-wrap items-center gap-2">
                        <Button
                          size="sm"
                          variant={agent.enabled ? 'outline' : 'default'}
                          disabled={!adminSession || pendingId === agent.id}
                          title={!adminSession ? '请先在 Admin 页登录 admin' : undefined}
                          onClick={() => void onToggle(agent.id, agent.tenantId, !agent.enabled)}
                        >
                          {pendingId === agent.id ? '提交中…' : agent.enabled ? '禁用' : '启用'}
                        </Button>
                        {policy === 'dedicated' && (
                          <Button
                            size="sm"
                            variant="outline"
                            aria-expanded={expanded}
                            title={
                              !adminSession
                                ? '请先在 Admin 页登录 admin'
                                : '查看该 Agent 的 aggregate bindings'
                            }
                            onClick={() => onViewBindings(agent)}
                          >
                            {expanded ? '收起 aggregates' : '查看 aggregates'}
                          </Button>
                        )}
                      </div>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </CardContent>
      </Card>

      {expandedAgent && normalizeIsolationPolicy(expandedAgent.isolationPolicy) === 'dedicated' && (
        <Card>
          <CardHeader className="flex-row items-start justify-between gap-4">
            <div className="space-y-1.5">
              <CardTitle className="text-base">
                Aggregate bindings · {expandedAgent.name}
              </CardTitle>
              <CardDescription>
                tenantId <code>{expandedAgent.tenantId}</code> / agentId{' '}
                <code>{expandedAgent.id}</code>。dedicated Agent 为每个 aggregate 懒创建独立
                Actor，首个请求到达时才会创建 binding。
              </CardDescription>
            </div>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                disabled={!adminSession || panel?.loading}
                title={!adminSession ? '请先在 Admin 页登录 admin' : undefined}
                onClick={() => void loadBindings(expandedAgent)}
              >
                <RefreshCw className={`h-4 w-4 ${panel?.loading ? 'animate-spin' : ''}`} />
                刷新
              </Button>
              <Button variant="ghost" size="sm" onClick={closeBindingsPanel}>
                关闭
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-3">
            {!adminSession ? (
              <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
                未登录 admin：查看 aggregate bindings 需要 admin 会话，请先到 Admin 页登录。
              </div>
            ) : panel?.loading || !panel ? (
              <div className="py-6 text-center text-sm text-muted-foreground">正在加载 aggregate bindings…</div>
            ) : panel.error ? (
              <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
                {panel.error}
              </div>
            ) : panel.bindings.length === 0 ? (
              <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
                暂无 aggregate binding（首个请求时懒创建）
              </div>
            ) : (
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>aggregateId</TableHead>
                    <TableHead>state</TableHead>
                    <TableHead>actorName</TableHead>
                    <TableHead>actorUid</TableHead>
                    <TableHead>bindingId</TableHead>
                    <TableHead>lastActivityAt</TableHead>
                    <TableHead>lastError</TableHead>
                    <TableHead>updatedAt</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {panel.bindings.map((binding) => {
                    const meta = aggregateBindingStateMeta(binding.state);
                    return (
                      <TableRow key={`${binding.aggregateId}:${binding.bindingId ?? binding.actorName}`}>
                        <TableCell>
                          <code className="rounded bg-muted px-1 text-xs">{binding.aggregateId}</code>
                        </TableCell>
                        <TableCell>
                          <Badge variant={meta.variant}>{meta.label}</Badge>
                        </TableCell>
                        <TableCell>
                          <code className="break-all rounded bg-muted px-1 text-xs">
                            {binding.actorName}
                          </code>
                        </TableCell>
                        <TableCell>
                          {binding.actorUid ? (
                            <code className="break-all rounded bg-muted px-1 text-xs">
                              {binding.actorUid}
                            </code>
                          ) : (
                            '—'
                          )}
                        </TableCell>
                        <TableCell>
                          {binding.bindingId ? (
                            <code className="break-all rounded bg-muted px-1 text-xs">
                              {binding.bindingId}
                            </code>
                          ) : (
                            '—'
                          )}
                        </TableCell>
                        <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                          {formatTimestamp(binding.lastActivityAt)}
                        </TableCell>
                        <TableCell>
                          {binding.lastError ? (
                            <span
                              className="block max-w-[16rem] whitespace-pre-wrap break-words text-xs text-red-700"
                              title={binding.lastError}
                            >
                              {binding.lastError}
                            </span>
                          ) : (
                            '—'
                          )}
                        </TableCell>
                        <TableCell className="whitespace-nowrap text-xs text-muted-foreground">
                          {formatTimestamp(binding.updatedAt)}
                        </TableCell>
                      </TableRow>
                    );
                  })}
                </TableBody>
              </Table>
            )}
          </CardContent>
        </Card>
      )}
    </div>
  );
}
