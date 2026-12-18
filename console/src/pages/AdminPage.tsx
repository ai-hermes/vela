import { useEffect, useState } from 'react';
import { KeyRound, Plus, RefreshCw, Trash2 } from 'lucide-react';
import {
  ApiError,
  createTenant,
  issueKey,
  listApiKeys,
  listTenants,
  revokeKey,
} from '../api/client';
import type { APIKey, IssueKeyResponse, Tenant } from '../api/types';
import { useAuthStore } from '../stores/auth';
import { errorMessage, formatTimestamp } from '../lib/utils';
import { Button } from '../components/ui/button';
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '../components/ui/card';
import { Input } from '../components/ui/input';
import { Label } from '../components/ui/label';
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

export function AdminPage() {
  const adminToken = useAuthStore((s) => s.adminToken);
  const setAdminToken = useAuthStore((s) => s.setAdminToken);
  const clearAdminToken = useAuthStore((s) => s.clearAdminToken);
  const [draft, setDraft] = useState(adminToken);
  const [showToken, setShowToken] = useState(false);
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

  const loadTenants = async (token: string) => {
    if (!token) {
      setTenantsError('请先输入管理员 token');
      return;
    }
    setTenantsLoading(true);
    setTenantsError('');
    try {
      const response = await listTenants(token);
      setTenants(response.tenants ?? []);
    } catch (error) {
      setTenants([]);
      setTenantsError(adminError('加载租户列表失败', error));
    } finally {
      setTenantsLoading(false);
    }
  };

  const loadKeys = async (token: string, tenantId: string) => {
    if (!token || !tenantId) return;
    setKeysLoading(true);
    setKeysError('');
    try {
      const response = await listApiKeys(token, tenantId);
      setKeys(response.keys ?? []);
    } catch (error) {
      setKeys([]);
      setKeysError(adminError('加载 API key 列表失败', error));
    } finally {
      setKeysLoading(false);
    }
  };

  useEffect(() => {
    if (adminToken) void loadTenants(adminToken);
    // Only auto-load once for the token present at mount.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const saveAdminToken = () => {
    setAdminToken(draft);
    void loadTenants(draft.trim());
  };

  const selectTenant = (tenantId: string) => {
    setSelectedTenantId(tenantId);
    setIssuedKey(null);
    setKeyMessage('');
    setKeysError('');
    void loadKeys(adminToken, tenantId);
  };

  const onCreateTenant = async () => {
    const id = newTenantId.trim();
    setTenantMessage('');
    setTenantsError('');
    if (!adminToken) {
      setTenantsError('请先配置 admin token');
      return;
    }
    if (!id) {
      setTenantsError('请输入 tenant id');
      return;
    }
    setCreatingTenant(true);
    try {
      await createTenant(adminToken, id);
      setNewTenantId('');
      setTenantMessage(`租户 ${id} 创建成功`);
      await loadTenants(adminToken);
    } catch (error) {
      setTenantsError(adminError('创建租户失败', error));
    } finally {
      setCreatingTenant(false);
    }
  };

  const onIssueKey = async () => {
    if (!adminToken || !selectedTenantId) return;
    setIssuingKey(true);
    setKeysError('');
    setKeyMessage('');
    setCopiedKey(false);
    try {
      const issued = await issueKey(adminToken, selectedTenantId);
      setIssuedKey(issued);
      setKeyMessage('API key 签发成功');
      await loadKeys(adminToken, selectedTenantId);
    } catch (error) {
      setKeysError(adminError('签发 API key 失败', error));
    } finally {
      setIssuingKey(false);
    }
  };

  const onRevokeKey = async (key: APIKey) => {
    if (!adminToken || !selectedTenantId) return;
    if (!window.confirm(`确定撤销 API key ${key.id}？撤销后使用该 key 的请求将被拒绝。`)) return;
    setRevokingKeyId(key.id);
    setKeysError('');
    setKeyMessage('');
    try {
      await revokeKey(adminToken, selectedTenantId, key.id);
      setKeyMessage(`API key ${key.id} 已撤销`);
      await loadKeys(adminToken, selectedTenantId);
    } catch (error) {
      setKeysError(adminError('撤销 API key 失败', error));
    } finally {
      setRevokingKeyId('');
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

  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <CardTitle>Admin</CardTitle>
          <CardDescription>
            浏览器内保存 admin token 仅用于本地开发便利（sessionStorage）。admin token 至少 32 位。
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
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
                if (e.key === 'Enter') saveAdminToken();
              }}
            />
            <Button onClick={saveAdminToken}>保存并加载</Button>
            <Button
              variant="outline"
              onClick={() => {
                setDraft('');
                clearAdminToken();
                setTenants([]);
                setKeys([]);
                setTenantsError('');
                setKeysError('');
                setIssuedKey(null);
                setTenantMessage('');
                setKeyMessage('');
                setSelectedTenantId('');
              }}
              disabled={!adminToken && !draft}
            >
              清除
            </Button>
            <Button variant="ghost" onClick={() => setShowToken((v) => !v)}>
              {showToken ? '隐藏' : '显示'}
            </Button>
          </div>
          {adminToken && (
            <p className="text-xs text-muted-foreground">当前已配置 admin token（sessionStorage）。</p>
          )}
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
            onClick={() => void loadTenants(adminToken)}
            disabled={!adminToken || tenantsLoading}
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
          {!adminToken && (
            <p className="text-sm text-muted-foreground">请先在上方填写并保存 admin token。</p>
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
            <Button onClick={() => void onCreateTenant()} disabled={!adminToken || creatingTenant}>
              <Plus className="h-4 w-4" />
              {creatingTenant ? '创建中…' : '创建租户'}
            </Button>
          </div>

          {adminToken && (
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
                        查看 API keys
                      </Button>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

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
                disabled={!adminToken || issuingKey}
              >
                <Plus className="h-3.5 w-3.5" />
                {issuingKey ? '签发中…' : '签发 API key'}
              </Button>
              <Button
                variant="outline"
                size="sm"
                onClick={() => void loadKeys(adminToken, selectedTenantId)}
                disabled={!adminToken || keysLoading}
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
                          disabled={revoked || revokingKeyId === key.id || !adminToken}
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
