import { useEffect, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import { ApiError, patchAgentEnabled } from '../api/client';
import { errorMessage } from '../lib/utils';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { formatTimestamp } from '../lib/utils';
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

export function AgentsPage() {
  const token = useAuthStore((s) => s.token);
  const adminToken = useAuthStore((s) => s.adminToken);
  const agents = useAgentsStore((s) => s.agents);
  const loading = useAgentsStore((s) => s.loading);
  const error = useAgentsStore((s) => s.error);
  const load = useAgentsStore((s) => s.load);
  const updateAgent = useAgentsStore((s) => s.updateAgent);
  const reset = useAgentsStore((s) => s.reset);
  const [pendingId, setPendingId] = useState('');
  const [toggleError, setToggleError] = useState('');
  const [toggleMessage, setToggleMessage] = useState('');

  useEffect(() => {
    if (token) void load(token);
    else reset();
  }, [token, load, reset]);

  const onToggle = async (agentId: string, tenantId: string, enabled: boolean) => {
    if (!adminToken) {
      setToggleError('请先在 /admin 或 Admin 页配置 admin token');
      return;
    }
    setPendingId(agentId);
    setToggleError('');
    setToggleMessage('');
    try {
      const response = await patchAgentEnabled(adminToken, tenantId, agentId, enabled);
      updateAgent(response.agent);
      setToggleMessage(`Agent ${response.agent.name} 已${enabled ? '启用' : '禁用'}`);
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        setToggleError('启用/禁用失败：管理员 token 无效或未授权（401）');
      } else if (error instanceof ApiError && error.status === 404) {
        setToggleError('启用/禁用失败：Agent 不存在或不属于该租户（404）');
      } else {
        setToggleError(`启用/禁用失败：${errorMessage(error)}`);
      }
    } finally {
      setPendingId('');
    }
  };

  if (!token) {
    return <TokenRequired hint="配置 token 后可查看该租户注册的 Agent。" />;
  }

  return (
    <Card>
      <CardHeader className="flex-row items-start justify-between gap-4">
        <div className="space-y-1.5">
          <CardTitle>Agents</CardTitle>
          <CardDescription>
            通过 <code>GET /v1/agents</code> 获取当前租户的 Agent。
          </CardDescription>
        </div>
        <Button variant="outline" size="sm" onClick={() => void load(token)} disabled={loading}>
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
        {!adminToken && (
          <div className="rounded-md border border-amber-200 bg-amber-50 p-3 text-sm text-amber-900">
            未配置 admin token：启用/禁用 Agent 需要 admin token，请先到 Admin 页配置。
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
              <TableHead>isDefault</TableHead>
              <TableHead>id</TableHead>
              <TableHead>createdAt</TableHead>
              <TableHead>操作</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading && agents.length === 0 && (
              <TableRow>
                <TableCell colSpan={6} className="py-8 text-center text-muted-foreground">
                  正在加载…
                </TableCell>
              </TableRow>
            )}
            {!loading && !error && agents.length === 0 && (
              <TableRow>
                <TableCell colSpan={6} className="py-8 text-center text-muted-foreground">
                  暂无 Agent
                </TableCell>
              </TableRow>
            )}
            {agents.map((agent) => (
              <TableRow key={agent.id}>
                <TableCell className="font-medium">{agent.name}</TableCell>
                <TableCell>
                  <Badge variant={agent.enabled ? 'success' : 'outline'}>
                    {agent.enabled ? 'enabled' : 'disabled'}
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
                  <Button
                    size="sm"
                    variant={agent.enabled ? 'outline' : 'default'}
                    disabled={!adminToken || pendingId === agent.id}
                    title={!adminToken ? '请先在 Admin 页配置 admin token' : undefined}
                    onClick={() => void onToggle(agent.id, agent.tenantId, !agent.enabled)}
                  >
                    {pendingId === agent.id ? '提交中…' : agent.enabled ? '禁用' : '启用'}
                  </Button>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </CardContent>
    </Card>
  );
}
