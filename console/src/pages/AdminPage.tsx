import { useEffect, useState } from 'react';
import { KeyRound, Plus, RefreshCw, Trash2, UserPlus } from 'lucide-react';
import {
  ApiError,
  createTenant,
  issueKey,
  listApiKeys,
  listTenants,
  registerAgent,
  revokeKey,
} from '../api/client';
import type {
  APIKey,
  IssueKeyResponse,
  IsolationPolicy,
  RegisterAgentResponse,
  Tenant,
} from '../api/types';
import { useAuthStore } from '../stores/auth';
import { useAgentsStore } from '../stores/agents';
import { errorMessage, formatTimestamp } from '../lib/utils';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import { Input } from '../components/ui/input';
import { Label } from '../components/ui/label';
import { Select } from '../components/ui/select';
import { TenantQuotaPanel } from '../components/TenantQuotaPanel';
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '../components/ui/table';

function adminError(prefix: string, error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) {
      return `${prefix}：管理员 token 无效或未授权（401）`;
    }
    if (error.status === 404) {
      return `${prefix}：接口或资源不存在（404），后端 admin 接口可能尚未部署`;
    }
    if (error.status === 400) {
      return `${prefix}：请求参数无效（400）`;
    }
    if (error.status === 409) {
      return `${prefix}：资源已存在或冲突（409）`;
    }
    return `${prefix}（HTTP ${error.status}）：${error.message}`;
  }
  return `${prefix}：${errorMessage(error)}`;
}

function registerAgentError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) {
      return '注册 Agent 失败：管理员会话无效或已过期（401），请重新登录 admin';
    }
    if (error.status === 400) {
      return `注册 Agent 失败：请求参数无效（400）：${error.message}`;
    }
    if (error.status === 404) {
      return '注册 Agent 失败：租户不存在（404）';
    }
    if (error.status === 409) {
      return `注册 Agent 失败：Actor 名称/身份已被占用或注册冲突（409）：${error.message}`;
    }
    if (error.status === 503) {
      return `注册 Agent 失败：注册探测不可用（503）：${error.message}`;
    }
    return `注册 Agent 失败（HTTP ${error.status}）：${error.message}`;
  }
  return `注册 Agent 失败：${errorMessage(error)}`;
}

export function AdminPage() {
  const adminSession = useAuthStore((s) => s.adminSession);
  const authLoading = useAuthStore((s) => s.loading);
  const loginAdmin = useAuthStore((s) => s.loginAdmin);
  const logout = useAuthStore((s) => s.logout);
  const adminLoggedIn = Boolean(adminSession);
  const [draft, setDraft] = useState('');
  const [showToken, setShowToken] = useState(false);
  const [loginSubmitting, setLoginSubmitting] = useState(false);
  const [loginError, setLoginError] = useState('');
  const [logoutError, setLogoutError] = useState('');
  const [tenants, setTenants] = useState<Tenant[]>([]);
  const [tenantsLoading, setTenantsLoading] = useState(false);
  const [tenantsError, setTenantsError] = useState('');
  const [newTenantId, setNewTenantId] = useState('');
  const [creatingTenant, setCreatingTenant] = useState(false);
  const [tenantMessage, setTenantMessage] = useState('');
  const [selectedTenantId, setSelectedTenantId] = useState('');
  const [keys, setKeys] = useState<APIKey[]>([]);
  const [keysLoading, setKeysLoading] = useState(false);
  const [keysError, setKeysError] = useState('');
  const [issuingKey, setIssuingKey] = useState(false);
  const [issuedKey, setIssuedKey] = useState<IssueKeyResponse | null>(null);
  const [keyMessage, setKeyMessage] = useState('');
  const [revokingKeyId, setRevokingKeyId] = useState('');
  const [copiedKey, setCopiedKey] = useState(false);
  const [agentTenantId, setAgentTenantId] = useState('');
  const [agentName, setAgentName] = useState('');
  const [agentClusterId, setAgentClusterId] = useState('substrate');
  const [agentAtespace, setAgentAtespace] = useState('vela-runtime');
  const [agentActorName, setAgentActorName] = useState('');
  const [agentCredentialRef, setAgentCredentialRef] = useState('vela');
  const [agentIsDefault, setAgentIsDefault] = useState(false);
  const [agentIsolationPolicy, setAgentIsolationPolicy] = useState<IsolationPolicy>('shared');
  const [registeringAgent, setRegisteringAgent] = useState(false);
  const [agentError, setAgentError] = useState('');
  const [agentMessage, setAgentMessage] = useState('');
  const [registeredAgent, setRegisteredAgent] = useState<RegisterAgentResponse | null>(null);

  const loadTenants = async () => {
    if (!useAuthStore.getState().adminSession) {
      setTenantsError('请先登录 admin');
      return;
    }
    setTenantsLoading(true);
    setTenantsError('');
    try {
      const response = await listTenants();
      setTenants(response.tenants ?? []);
      const firstTenant = response.tenants?.[0]?.id ?? '';
      if (firstTenant) setAgentTenantId((current) => current || firstTenant);
    } catch (error) {
      setTenants([]);
      setTenantsError(adminError('加载租户列表失败', error));
    } finally {
      setTenantsLoading(false);
    }
  };

  const loadKeys = async (tenantId: string) => {
    if (!useAuthStore.getState().adminSession || !tenantId) return;
    setKeysLoading(true);
    setKeysError('');
    try {
      const response = await listApiKeys(tenantId);
      setKeys(response.keys ?? []);
    } catch (error) {
      setKeys([]);
      setKeysError(adminError('加载 API key 列表失败', error));
    } finally {
      setKeysLoading(false);
    }
  };

  useEffect(() => {
    if (adminLoggedIn) {
      void loadTenants();
    } else if (!authLoading) {
      setTenants([]);
      setKeys([]);
      setSelectedTenantId('');
      setIssuedKey(null);
      setAgentError('');
      setAgentMessage('');
      setRegisteredAgent(null);
    }
  }, [adminLoggedIn]);

  const onLoginAdmin = async () => {
    setLoginError('');
    setLogoutError('');
    const token = draft.trim();
    if (!token) {
      setLoginError('请输入 admin token');
      return;
    }
    setLoginSubmitting(true);
    try {
      await loginAdmin(token);
      setDraft('');
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        setLoginError('管理员 token 无效或未授权（401）');
      } else if (error instanceof ApiError && error.status === 503) {
        setLoginError('admin 认证不可用（503）');
      } else {
        setLoginError(`登录失败：${errorMessage(error)}`);
      }
    } finally {
      setLoginSubmitting(false);
    }
  };

  const onLogoutAdmin = async () => {
    setLogoutError('');
    try {
      await logout('admin');
      setKeys([]);
      setSelectedTenantId('');
      setIssuedKey(null);
      setTenantMessage('');
      setKeyMessage('');
    } catch (error) {
      setLogoutError(`退出失败：${errorMessage(error)}`);
    }
  };

  const selectTenant = (tenantId: string) => {
    setSelectedTenantId(tenantId);
    setAgentTenantId(tenantId);
    setIssuedKey(null);
    setKeyMessage('');
    setKeysError('');
    void loadKeys(tenantId);
  };

  const onCreateTenant = async () => {
    const id = newTenantId.trim();
    setTenantMessage('');
    setTenantsError('');
    if (!useAuthStore.getState().adminSession) {
      setTenantsError('请先登录 admin');
      return;
    }
    if (!id) {
      setTenantsError('请输入 tenant id');
      return;
    }
    setCreatingTenant(true);
    try {
      await createTenant(id);
      setNewTenantId('');
      setTenantMessage(`租户 ${id} 创建成功`);
      await loadTenants();
    } catch (error) {
      setTenantsError(adminError('创建租户失败', error));
    } finally {
      setCreatingTenant(false);
    }
  };

  const onIssueKey = async () => {
    if (!useAuthStore.getState().adminSession || !selectedTenantId) return;
    setIssuingKey(true);
    setKeysError('');
    setKeyMessage('');
    setCopiedKey(false);
    try {
      const issued = await issueKey(selectedTenantId);
      setIssuedKey(issued);
      setKeyMessage('API key 签发成功');
      await loadKeys(selectedTenantId);
    } catch (error) {
      setKeysError(adminError('签发 API key 失败', error));
    } finally {
      setIssuingKey(false);
    }
  };

  const onRevokeKey = async (key: APIKey) => {
    if (!useAuthStore.getState().adminSession || !selectedTenantId) return;
    if (!window.confirm(`确定撤销 API key ${key.id}？撤销后使用该 key 的请求将被拒绝。`)) return;
    setRevokingKeyId(key.id);
    setKeysError('');
    setKeyMessage('');
    try {
      await revokeKey(selectedTenantId, key.id);
      setKeyMessage(`API key ${key.id} 已撤销`);
      await loadKeys(selectedTenantId);
    } catch (error) {
      setKeysError(adminError('撤销 API key 失败', error));
    } finally {
      setRevokingKeyId('');
    }
  };

  const onRegisterAgent = async () => {
    setAgentError('');
    setAgentMessage('');
    setRegisteredAgent(null);
    if (!useAuthStore.getState().adminSession) {
      setAgentError('请先登录 admin');
      return;
    }
    const tenantIdForAgent = agentTenantId.trim();
    const name = agentName.trim();
    const clusterId = agentClusterId.trim();
    const atespace = agentAtespace.trim();
    if (!tenantIdForAgent) {
      setAgentError('请输入 tenantId');
      return;
    }
    if (!name) {
      setAgentError('请输入 Agent name');
      return;
    }
    if (!clusterId) {
      setAgentError('请输入 clusterId');
      return;
    }
    if (!atespace) {
      setAgentError('请输入 atespace');
      return;
    }
    setRegisteringAgent(true);
    try {
      const result = await registerAgent(tenantIdForAgent, {
        name,
        clusterId,
        atespace,
        actorName: agentActorName.trim() || undefined,
        credentialRef: agentCredentialRef.trim() || undefined,
        isDefault: agentIsDefault,
        isolationPolicy: agentIsolationPolicy,
      });
      setRegisteredAgent(result);
      setAgentMessage(`Agent ${result.agent.name} 注册成功`);
      setAgentName('');
      setAgentActorName('');
      setAgentIsDefault(false);
      const tenantSession = useAuthStore.getState().tenantSession;
      if (tenantSession && tenantSession.tenantId === tenantIdForAgent) {
        void useAgentsStore.getState().load();
      }
    } catch (error) {
      setAgentError(registerAgentError(error));
    } finally {
      setRegisteringAgent(false);
    }
  };

  const copyIssuedKey = async () => {
    if (!issuedKey) return;
    try {
      await navigator.clipboard.writeText(issuedKey.key);
      setCopiedKey(true);
      window.setTimeout(() => setCopiedKey(false), 1500);
    } catch {
      setCopiedKey(false);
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

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle>Admin</CardTitle>
          <CardDescription>
            登录 admin 以创建服务端 Admin 会话（HttpOnly cookie）。浏览器不会保存 admin token，刷新页面保持登录。
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
          {adminSession ? (
            <div className="flex flex-wrap items-center gap-2 text-sm">
              <span>
                <code className="rounded bg-muted px-1 text-xs">Admin</code> 已登录
              </span>
              <span className="text-xs text-muted-foreground">
                会话过期时间：{formatTimestamp(adminSession.expiresAt)}
              </span>
              <Button size="sm" variant="outline" onClick={() => void onLogoutAdmin()}>
                退出 Admin
              </Button>
            </div>
          ) : (
            <>
              <Label htmlFor="admin-token">Admin token</Label>
              <div className="flex flex-wrap items-center gap-2">
                <Input
                  id="admin-token"
                  className="max-w-xl flex-1"
                  type={showToken ? 'text' : 'password'}
                  placeholder="粘贴 admin token"
                  value={draft}
                  onChange={(e) => setDraft(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter') void onLoginAdmin();
                  }}
                  autoComplete="off"
                />
                <Button
                  id="admin-login-submit"
                  onClick={() => void onLoginAdmin()}
                  disabled={loginSubmitting}
                >
                  {loginSubmitting ? '登录中…' : '登录'}
                </Button>
                <Button variant="ghost" onClick={() => setShowToken((v) => !v)}>
                  {showToken ? '隐藏' : '显示'}
                </Button>
              </div>
            </>
          )}
          {loginError && <p className="text-xs text-red-600">{loginError}</p>}
          {logoutError && <p className="text-xs text-red-600">{logoutError}</p>}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-start justify-between gap-4">
          <div className="space-y-1.5">
            <CardTitle>租户</CardTitle>
            <CardDescription>
              <code>GET /admin/v1/tenants</code> 与 <code>POST /admin/v1/tenants</code>
            </CardDescription>
          </div>
          <Button
            variant="outline"
            size="sm"
            onClick={() => void loadTenants()}
            disabled={!adminLoggedIn || tenantsLoading}
          >
            <RefreshCw className={`h-4 w-4 ${tenantsLoading ? 'animate-spin' : ''}`} />
            刷新
          </Button>
        </CardHeader>
        <CardContent className="space-y-4">
          {tenantsError && (
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              {tenantsError}
            </div>
          )}
          {tenantMessage && (
            <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
              {tenantMessage}
            </div>
          )}
          {!adminLoggedIn && (
            <p className="text-sm text-muted-foreground">请先在上方登录 admin。</p>
          )}

          <div className="flex flex-wrap items-end gap-2">
            <div className="space-y-1.5">
              <Label htmlFor="new-tenant-id">创建 tenant</Label>
              <Input
                id="new-tenant-id"
                className="w-64"
                placeholder="tenant id"
                value={newTenantId}
                onChange={(e) => setNewTenantId(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter') void onCreateTenant();
                }}
              />
            </div>
            <Button
              onClick={() => void onCreateTenant()}
              disabled={!adminLoggedIn || creatingTenant}
            >
              <Plus className="h-4 w-4" />
              {creatingTenant ? '创建中…' : '创建租户'}
            </Button>
          </div>

          {adminLoggedIn && (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>id</TableHead>
                  <TableHead>createdAt</TableHead>
                  <TableHead>操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {tenantsLoading && tenants.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={3} className="py-6 text-center text-muted-foreground">
                      正在加载…
                    </TableCell>
                  </TableRow>
                )}
                {!tenantsLoading && !tenantsError && tenants.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={3} className="py-6 text-center text-muted-foreground">
                      暂无租户
                    </TableCell>
                  </TableRow>
                )}
                {tenants.map((tenant) => (
                  <TableRow
                    key={tenant.id}
                    className={tenant.id === selectedTenantId ? 'bg-muted/60' : ''}
                  >
                    <TableCell>
                      <code className="rounded bg-muted px-1 text-xs">{tenant.id}</code>
                    </TableCell>
                    <TableCell className="text-xs text-muted-foreground">
                      {formatTimestamp(tenant.createdAt)}
                    </TableCell>
                    <TableCell>
                      <Button size="sm" variant="outline" onClick={() => selectTenant(tenant.id)}>
                        <KeyRound className="h-3.5 w-3.5" />
                        查看租户
                      </Button>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>注册 Agent</CardTitle>
          <CardDescription>
            <code>POST /admin/v1/tenants/:tenantId/agents</code>。需要 admin 会话；注册会探测
            Actor 的 CONNECT/readiness/health 身份，不会提交任务。
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          {!adminLoggedIn && (
            <p className="text-sm text-muted-foreground">请先在上方登录 admin 后再注册 Agent。</p>
          )}
          <div className="grid gap-3 md:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-tenant">tenantId</Label>
              <Input
                id="register-agent-tenant"
                list="register-agent-tenant-options"
                placeholder="tenant id（可从列表选择）"
                value={agentTenantId}
                onChange={(e) => setAgentTenantId(e.target.value)}
              />
              <datalist id="register-agent-tenant-options">
                {tenants.map((tenant) => (
                  <option key={tenant.id} value={tenant.id} />
                ))}
              </datalist>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-name">name</Label>
              <Input
                id="register-agent-name"
                placeholder="Agent 名称（必填）"
                value={agentName}
                onChange={(e) => setAgentName(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-cluster">clusterId</Label>
              <Input
                id="register-agent-cluster"
                value={agentClusterId}
                onChange={(e) => setAgentClusterId(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-atespace">atespace</Label>
              <Input
                id="register-agent-atespace"
                value={agentAtespace}
                onChange={(e) => setAgentAtespace(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-actor">actorName（可选，默认同 name）</Label>
              <Input
                id="register-agent-actor"
                placeholder="现有 Actor 名称"
                value={agentActorName}
                onChange={(e) => setAgentActorName(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-credential">credentialRef</Label>
              <Input
                id="register-agent-credential"
                value={agentCredentialRef}
                onChange={(e) => setAgentCredentialRef(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="register-agent-policy">isolationPolicy</Label>
              <Select
                id="register-agent-policy"
                value={agentIsolationPolicy}
                onChange={(e) => setAgentIsolationPolicy(e.target.value as IsolationPolicy)}
              >
                <option value="shared">shared（所有 aggregate 共享 Actor）</option>
                <option value="dedicated">dedicated（每个 aggregate 独立 Actor）</option>
              </Select>
            </div>
            <div className="flex items-end pb-2">
              <label className="flex items-center gap-2 text-sm">
                <input
                  id="register-agent-default"
                  type="checkbox"
                  className="h-4 w-4 rounded border-input"
                  checked={agentIsDefault}
                  onChange={(e) => setAgentIsDefault(e.target.checked)}
                />
                isDefault（设为租户默认 Agent）
              </label>
            </div>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button
              id="register-agent-submit"
              onClick={() => void onRegisterAgent()}
              disabled={!adminLoggedIn || registeringAgent}
            >
              <UserPlus className="h-4 w-4" />
              {registeringAgent ? '注册中…' : '注册 Agent'}
            </Button>
          </div>
          {agentError && (
            <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
              {agentError}
            </div>
          )}
          {agentMessage && (
            <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
              {agentMessage}
            </div>
          )}
          {registeredAgent && (
            <div className="space-y-1 rounded-md border bg-muted/30 p-3 text-xs">
              <div>
                agentId：<code className="rounded bg-muted px-1">{registeredAgent.agent.id}</code> ·
                isolationPolicy：
                <code className="rounded bg-muted px-1">{registeredAgent.agent.isolationPolicy}</code>
              </div>
              <div>
                binding：clusterId={registeredAgent.binding.clusterId} · atespace=
                {registeredAgent.binding.atespace} · actorName=
                {registeredAgent.binding.actorName} · actorUid={registeredAgent.binding.actorUid} ·
                harnessId={registeredAgent.binding.harnessId}
              </div>
            </div>
          )}
        </CardContent>
      </Card>

      {selectedTenantId && <TenantQuotaPanel tenantId={selectedTenantId} />}

      {selectedTenantId && (
        <Card>
          <CardHeader className="flex-row items-start justify-between gap-4">
            <div className="space-y-1.5">
              <CardTitle>
                API keys
                <span className="ml-2 text-sm font-normal text-muted-foreground">
                  tenant: {selectedTenantId}
                </span>
              </CardTitle>
              <CardDescription>
                <code>GET /admin/v1/tenants/{selectedTenantId}/api-keys</code>
                （明文 key 只在签发时返回一次）
              </CardDescription>
            </div>
            <div className="flex items-center gap-2">
              <Button
                size="sm"
                onClick={() => void onIssueKey()}
                disabled={!adminLoggedIn || issuingKey}
              >
                <Plus className="h-3.5 w-3.5" />
                {issuingKey ? '签发中…' : '签发 API key'}
              </Button>
              <Button
                variant="outline"
                size="sm"
                onClick={() => void loadKeys(selectedTenantId)}
                disabled={!adminLoggedIn || keysLoading}
              >
                <RefreshCw className={`h-4 w-4 ${keysLoading ? 'animate-spin' : ''}`} />
                刷新
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-4">
            {issuedKey && (
              <div className="space-y-2 rounded-md border-2 border-amber-400 bg-amber-50 p-4">
                <div className="flex items-start justify-between gap-2">
                  <div className="space-y-1">
                    <div className="text-sm font-semibold text-amber-900">
                      明文 API key 只显示一次，请立即保存
                    </div>
                    <div className="text-xs text-amber-800">
                      关闭或刷新本提示后无法再次查看该 key（后端只保存哈希）。
                    </div>
                  </div>
                  <Button size="sm" variant="ghost" onClick={() => setIssuedKey(null)}>
                    关闭
                  </Button>
                </div>
                <pre className="overflow-auto whitespace-pre-wrap break-all rounded bg-white/70 p-3 text-xs">
                  {issuedKey.key}
                </pre>
                <div className="flex flex-wrap items-center gap-2">
                  <Button size="sm" variant="outline" onClick={() => void copyIssuedKey()}>
                    {copiedKey ? '已复制' : '复制明文 key'}
                  </Button>
                  <span className="text-xs text-amber-800">
                    key id: <code>{issuedKey.id}</code>
                  </span>
                </div>
              </div>
            )}

            {keysError && (
              <div className="rounded-md border border-red-200 bg-red-50 p-3 text-sm text-red-800">
                {keysError}
              </div>
            )}
            {keyMessage && (
              <div className="rounded-md border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800">
                {keyMessage}
              </div>
            )}
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>id</TableHead>
                  <TableHead>tenantId</TableHead>
                  <TableHead>createdAt</TableHead>
                  <TableHead>revokedAt</TableHead>
                  <TableHead>状态</TableHead>
                  <TableHead>操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {keysLoading && keys.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={6} className="py-6 text-center text-muted-foreground">
                      正在加载…
                    </TableCell>
                  </TableRow>
                )}
                {!keysLoading && !keysError && keys.length === 0 && (
                  <TableRow>
                    <TableCell colSpan={6} className="py-6 text-center text-muted-foreground">
                      暂无 API key
                    </TableCell>
                  </TableRow>
                )}
                {keys.map((key) => {
                  const revoked = Boolean(key.revokedAt);
                  return (
                    <TableRow key={key.id}>
                      <TableCell>
                        <code className="rounded bg-muted px-1 text-xs">{key.id}</code>
                      </TableCell>
                      <TableCell className="text-xs">{key.tenantId}</TableCell>
                      <TableCell className="text-xs text-muted-foreground">
                        {formatTimestamp(key.createdAt)}
                      </TableCell>
                      <TableCell className="text-xs text-muted-foreground">
                        {key.revokedAt ? formatTimestamp(key.revokedAt) : '—'}
                      </TableCell>
                      <TableCell className="text-xs">
                        {revoked ? (
                          <span className="text-muted-foreground">已撤销</span>
                        ) : (
                          <span className="text-emerald-700">活跃</span>
                        )}
                      </TableCell>
                      <TableCell>
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={revoked || revokingKeyId === key.id || !adminLoggedIn}
                          onClick={() => void onRevokeKey(key)}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                          {revokingKeyId === key.id ? '撤销中…' : '撤销'}
                        </Button>
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </div>
  );
}
