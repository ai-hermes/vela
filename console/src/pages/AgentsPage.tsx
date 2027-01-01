import { useEffect, useRef, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import {
  ApiError,
  listAggregateBindings,
  patchAgentEnabled,
  resetAggregateBinding,
  retireAggregateBinding,
  resumeAggregateBinding,
  suspendAggregateBinding,
} from '../api/client';
import type { Agent, AggregateBinding } from '../api/types';
import { errorMessage, formatTimestamp } from '../lib/utils';
import {
  aggregateBindingStateMeta,
  availableBindingActions,
  bindingActionConfirm,
  bindingActionDisabledReason,
  bindingActionLabel,
  describeAggregateBindingsError,
  describeBindingActionError,
  normalizeIsolationPolicy,
  type AggregateBindingAction,
} from '../lib/aggregateBindings';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { RevisionsPanel } from '../revisions/RevisionsPanel.js';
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
  const [revisionsAgentId, setRevisionsAgentId] = useState('');
  const [bindingsPanel, setBindingsPanel] = useState<BindingsPanelState | null>(null);
  const [actionPending, setActionPending] = useState<{
    agentId: string;
    aggregateId: string;
    action: AggregateBindingAction;
  } | null>(null);
  const [actionError, setActionError] = useState('');
  const [actionMessage, setActionMessage] = useState('');
  const bindingsRequestRef = useRef(0);
  const expandedAgentIdRef = useRef('');
  const revisionsAgentIdRef = useRef('');

  const closeBindingsPanel = () => {
    bindingsRequestRef.current += 1;
    expandedAgentIdRef.current = '';
    setExpandedAgentId('');
    setBindingsPanel(null);
    setActionPending(null);
    setActionError('');
    setActionMessage('');
  };

  const closeRevisionsPanel = () => {
    revisionsAgentIdRef.current = '';
    setRevisionsAgentId('');
  };

  const onViewRevisions = (agent: Agent) => {
    if (revisionsAgentId === agent.id) {
      closeRevisionsPanel();
      return;
    }
    revisionsAgentIdRef.current = agent.id;
    setRevisionsAgentId(agent.id);
  };

  useEffect(() => {
    bindingsRequestRef.current += 1;
    expandedAgentIdRef.current = '';
    setExpandedAgentId('');
    setBindingsPanel(null);
    setActionPending(null);
    setActionError('');
    setActionMessage('');
    revisionsAgentIdRef.current = '';
    setRevisionsAgentId('');
    if (tenantId) void load();
    else reset();
  }, [tenantId, load, reset]);

  const onRefreshAgents = () => {
    closeBindingsPanel();
    closeRevisionsPanel();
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

  const loadBindings = async (agent: Agent, options: { preserveActionMessage?: boolean } = {}) => {
    const requestId = bindingsRequestRef.current + 1;
    bindingsRequestRef.current = requestId;
    expandedAgentIdRef.current = agent.id;
    setExpandedAgentId(agent.id);
    setActionError('');
    if (!options.preserveActionMessage) setActionMessage('');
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

  const runBindingAction = async (
    agent: Agent,
    binding: AggregateBinding,
    action: AggregateBindingAction,
  ) => {
    if (!adminSession) {
      setActionError('请先在 Admin 页登录 admin');
      return;
    }
    if (!window.confirm(bindingActionConfirm(action, binding))) return;
    setActionPending({ agentId: agent.id, aggregateId: binding.aggregateId, action });
    setActionError('');
    setActionMessage('');
    try {
      switch (action) {
        case 'suspend':
          await suspendAggregateBinding(agent.tenantId, agent.id, binding.aggregateId);
          break;
        case 'resume':
          await resumeAggregateBinding(agent.tenantId, agent.id, binding.aggregateId);
          break;
        case 'retire':
          await retireAggregateBinding(agent.tenantId, agent.id, binding.aggregateId);
          break;
        case 'reset':
          await resetAggregateBinding(agent.tenantId, agent.id, binding.aggregateId);
          break;
      }
      if (expandedAgentIdRef.current !== agent.id) return;
      await loadBindings(agent, { preserveActionMessage: true });
      if (expandedAgentIdRef.current !== agent.id) return;
      setActionMessage(
        `${bindingActionLabel(action)} 成功：aggregate「${binding.aggregateId}」已更新`,
      );
      // Refresh the Agent list too so enabled/policy state stays current.
      void load();
    } catch (error) {
      if (expandedAgentIdRef.current !== agent.id) return;
      setActionError(describeBindingActionError(action, error));
    } finally {
      setActionPending((current) =>
        current &&
        current.agentId === agent.id &&
        current.aggregateId === binding.aggregateId &&
        current.action === action
          ? null
          : current,
      );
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
  const revisionAgent = revisionsAgentId
    ? agents.find((agent) => agent.id === revisionsAgentId)
    : undefined;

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
                        <Button
                          size="sm"
                          variant="outline"
                          aria-expanded={revisionsAgentId === agent.id}
                          title="查看该 Agent 的 config revisions（MCP 配置与恢复）"
                          onClick={() => onViewRevisions(agent)}
                        >
                          {revisionsAgentId === agent.id ? '收起 revisions' : '查看 revisions'}
                        </Button>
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
            {actionError && (
              <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
                {actionError}
              </div>
            )}
            {actionMessage && (
              <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
                {actionMessage}
              </div>
            )}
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
                    <TableHead>generation</TableHead>
                    <TableHead>actorName</TableHead>
                    <TableHead>actorUid</TableHead>
                    <TableHead>bindingId</TableHead>
                    <TableHead>lastActivityAt</TableHead>
                    <TableHead>lastError</TableHead>
                    <TableHead>updatedAt</TableHead>
                    <TableHead>操作</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {panel.bindings.map((binding) => {
                    const meta = aggregateBindingStateMeta(binding.state);
                    const actions = availableBindingActions(binding.state);
                    const rowPending = actionPending?.agentId === expandedAgent.id &&
                      actionPending?.aggregateId === binding.aggregateId
                      ? actionPending.action
                      : null;
                    return (
                      <TableRow key={`${binding.aggregateId}:${binding.bindingId ?? binding.actorName}`}>
                        <TableCell>
                          <code className="rounded bg-muted px-1 text-xs">{binding.aggregateId}</code>
                        </TableCell>
                        <TableCell>
                          <Badge variant={meta.variant}>{meta.label}</Badge>
                        </TableCell>
                        <TableCell className="text-xs">{binding.generation ?? '—'}</TableCell>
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
                        <TableCell>
                          {actions.length === 0 ? (
                            <span
                              className="text-xs text-muted-foreground"
                              title={bindingActionDisabledReason(binding.state)}
                            >
                              {binding.state === 'provisioning' || binding.state === 'deleting'
                                ? `${binding.state} 中，操作暂不可用`
                                : bindingActionDisabledReason(binding.state)}
                            </span>
                          ) : (
                            <div className="flex flex-wrap items-center gap-1.5">
                              {actions.map((action) => {
                                const label = bindingActionLabel(action);
                                const pending = rowPending === action;
                                const disabled =
                                  rowPending !== null ||
                                  !adminSession ||
                                  panel.loading;
                                return (
                                  <Button
                                    key={action}
                                    size="sm"
                                    variant={
                                      action === 'retire' || action === 'reset'
                                        ? 'outline'
                                        : 'default'
                                    }
                                    disabled={disabled}
                                    title={!adminSession ? '请先在 Admin 页登录 admin' : undefined}
                                    onClick={() => void runBindingAction(expandedAgent, binding, action)}
                                  >
                                    {pending ? `${label}中…` : label}
                                  </Button>
                                );
                              })}
                            </div>
                          )}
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

      {revisionAgent && (
        <Card>
          <CardHeader className="flex-row items-start justify-between gap-4">
            <div className="space-y-1.5">
              <CardTitle className="text-base">
                Config revisions · {revisionAgent.name}
              </CardTitle>
              <CardDescription>
                tenantId <code>{revisionAgent.tenantId}</code> / agentId{' '}
                <code>{revisionAgent.id}</code>。通过{' '}
                <code>GET /admin/v1/tenants/…/agents/…/config-revisions</code> 读取。
              </CardDescription>
            </div>
            <Button variant="ghost" size="sm" onClick={closeRevisionsPanel}>
              关闭
            </Button>
          </CardHeader>
          <CardContent className="space-y-3">
            {!adminSession ? (
              <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
                未登录 admin：查看 config revisions 与恢复归档 revision 需要 admin 会话，请先到
                Admin 页登录。
              </div>
            ) : (
              <RevisionsPanel
                tenantId={revisionAgent.tenantId}
                agentId={revisionAgent.id}
                agentName={revisionAgent.name}
              />
            )}
          </CardContent>
        </Card>
      )}
    </div>
  );
}
