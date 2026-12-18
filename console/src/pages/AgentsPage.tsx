import { useEffect } from 'react';
import { RefreshCw } from 'lucide-react';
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
  const agents = useAgentsStore((s) => s.agents);
  const loading = useAgentsStore((s) => s.loading);
  const error = useAgentsStore((s) => s.error);
  const load = useAgentsStore((s) => s.load);
  const reset = useAgentsStore((s) => s.reset);

  useEffect(() => {
    if (token) void load(token);
    else reset();
  }, [token, load, reset]);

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
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>name</TableHead>
              <TableHead>enabled</TableHead>
              <TableHead>isDefault</TableHead>
              <TableHead>id</TableHead>
              <TableHead>createdAt</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading && agents.length === 0 && (
              <TableRow>
                <TableCell colSpan={5} className="py-8 text-center text-muted-foreground">
                  正在加载…
                </TableCell>
              </TableRow>
            )}
            {!loading && !error && agents.length === 0 && (
              <TableRow>
                <TableCell colSpan={5} className="py-8 text-center text-muted-foreground">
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
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </CardContent>
    </Card>
  );
}
