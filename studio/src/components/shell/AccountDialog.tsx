import { useEffect, useRef, useState } from 'react';
import { KeyRound, ShieldCheck } from 'lucide-react';
import { ApiError, getTenantQuota } from '@/api/client';
import type { TenantQuotaResponse } from '@/api/types';
import { useAuthStore } from '@/stores/auth';
import { useChatStore } from '@/stores/chat';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Field, FieldLabel } from '@/components/ui/field';
import { Input } from '@/components/ui/input';

interface AccountDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}

function QuotaRow({ label, used, limit }: { label: string; used: number; limit: number }) {
  return (
    <div className="flex flex-col gap-1">
      <div className="flex items-baseline justify-between gap-2 text-xs leading-[18px]">
        <span className="text-muted-foreground">{label}</span>
        <span className="font-medium text-foreground">{used.toLocaleString('zh-CN')}
          <span className="font-normal text-muted-foreground"> / {limit > 0 ? limit.toLocaleString('zh-CN') : '不限'}</span></span>
      </div>
      <div className="h-1 w-full overflow-hidden rounded-full bg-muted">
        <div className="h-full rounded-full bg-primary" style={{ width: `${limit > 0 ? Math.min(100, (used / limit) * 100) : 0}%` }} />
      </div>
    </div>
  );
}

function TenantQuotaSummary() {
  const [quota, setQuota] = useState<TenantQuotaResponse | null>(null);
  const [error, setError] = useState('');

  useEffect(() => {
    let active = true;
    getTenantQuota()
      .then((response) => active && setQuota(response))
      .catch((loadError: unknown) =>
        active && setError(loadError instanceof Error ? loadError.message : String(loadError)),
      );
    return () => { active = false; };
  }, []);

  if (error) {
    return <div className="text-xs leading-[18px] text-destructive">租户配额加载失败：{error}</div>;
  }
  if (!quota) {
    return <div className="text-xs leading-[18px] text-muted-foreground">正在加载租户配额…</div>;
  }
  return (
    <div className="rounded-lg border border-border p-3">
      <div className="text-[13px] font-medium text-foreground">租户配额与用量</div>
      <div className="mt-2 flex flex-col gap-2.5">
        <QuotaRow label="并发请求" used={quota.usage.concurrent} limit={quota.effective.maxConcurrent} />
        <QuotaRow label="每分钟请求" used={quota.usage.rpm} limit={quota.effective.rpm} />
        <QuotaRow label="每日 token" used={quota.usage.dailyTokens} limit={quota.effective.dailyTokens} />
      </div>
      <div className="mt-2 text-[11px] leading-4 text-muted-foreground">
        用量按 UTC 自然日 {quota.usage.day} 结算
      </div>
    </div>
  );
}

/**
 * 账号 / 数据源面板：
 * - 用 tenant API key 登录控制面（cookie 会话 + CSRF），登录后切到 Vela 数据源
 * - 也可登录 admin（当前版本仅用于持有会话，admin 接口尚未接入页面）
 * - 未登录时显示登录状态
 */
export function AccountDialog({ open, onOpenChange }: AccountDialogProps) {
  const oidc = useAuthStore((s) => s.oidc);
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const adminSession = useAuthStore((s) => s.adminSession);
  const backendReachable = useAuthStore((s) => s.backendReachable);
  const loginTenant = useAuthStore((s) => s.loginTenant);
  const loginAdmin = useAuthStore((s) => s.loginAdmin);
  const logout = useAuthStore((s) => s.logout);

  const chatError = useChatStore((s) => s.error);
  const setMode = useChatStore((s) => s.setMode);

  const [apiKey, setApiKey] = useState('');
  const [adminToken, setAdminToken] = useState('');
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const errorRef = useRef<HTMLDivElement>(null);

  const focusError = () => requestAnimationFrame(() => errorRef.current?.focus());

  const run = async (fn: () => Promise<void>) => {
    setBusy(true);
    setMessage(null);
    try {
      await fn();
    } catch (error) {
      setMessage(
        error instanceof ApiError && error.status === 401
          ? '凭据无效或已撤销（401）'
          : `操作失败：${error instanceof Error ? error.message : String(error)}`,
      );
      focusError();
    } finally {
      setBusy(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>数据源与账号</DialogTitle>
          <DialogDescription>
            数据源：Vela 控制面
            {backendReachable ? '' : ' · 未检测到控制面（/api 代理未配置或后端未启动）'}
          </DialogDescription>
        </DialogHeader>

        <div className="mt-4 flex flex-col gap-4">
          {/* Tenant */}
          <section className="flex flex-col gap-2">
            <div className="flex items-center gap-1.5 text-sm font-medium text-foreground">
              <KeyRound className="size-4 text-muted-foreground" />
              Tenant 会话
            </div>
            {tenantSession ? (
              <div className="flex items-center justify-between gap-3 rounded-lg bg-muted px-3 py-2.5">
                <div className="min-w-0">
                  <div className="truncate text-[13px] leading-5 text-foreground">
                    tenant：{tenantSession.tenantId}
                  </div>
                  <div className="text-xs leading-[18px] text-muted-foreground">
                    到期：{new Date(tenantSession.expiresAt).toLocaleString('zh-CN', { hour12: false })}
                  </div>
                </div>
                <Button
                  variant="outline"
                  size="pill"
                  disabled={busy}
                  onClick={() =>
                    void run(async () => {
                      await logout('tenant');
                      useChatStore.getState().abort();
                      useChatStore.setState({ agents: [], sessions: [], error: '请先登录。' });
                    })
                  }
                >
                  退出
                </Button>
              </div>
            ) : oidc ? (
              <Button asChild><a href="/api/auth/oidc/login">使用统一账号登录</a></Button>
            ) : (
              <Field className="gap-1.5">
                <FieldLabel htmlFor="tenant-api-key" className="text-xs text-muted-foreground">
                  Tenant API key
                </FieldLabel>
                <div className="flex items-center gap-2">
                  <Input
                    id="tenant-api-key"
                    value={apiKey}
                    onChange={(event) => setApiKey(event.target.value)}
                    placeholder="acp_..."
                    type="password"
                    autoComplete="off"
                    className="h-8 min-w-0 flex-1 rounded-lg"
                  />
                  <Button
                    variant="dark"
                    size="pill"
                    disabled={busy}
                    onClick={() => {
                      if (!apiKey.trim()) {
                        setMessage('请输入 tenant API key');
                        focusError();
                        return;
                      }
                      void run(async () => {
                        await loginTenant(apiKey);
                        setApiKey('');
                        await setMode('vela');
                      });
                    }}
                  >
                    登录并接入
                  </Button>
                </div>
              </Field>
            )}
            {open && tenantSession && <TenantQuotaSummary />}
          </section>

          {/* Admin */}
          {!oidc && <section className="flex flex-col gap-2">
            <div className="flex items-center gap-1.5 text-sm font-medium text-foreground">
              <ShieldCheck className="size-4 text-muted-foreground" />
              Admin 会话
            </div>
            {adminSession ? (
              <div className="flex items-center justify-between gap-3 rounded-lg bg-muted px-3 py-2.5">
                <div className="text-xs leading-[18px] text-muted-foreground">
                  到期：{new Date(adminSession.expiresAt).toLocaleString('zh-CN', { hour12: false })}
                </div>
                <Button variant="outline" size="pill" disabled={busy} onClick={() => void run(() => logout('admin'))}>
                  退出
                </Button>
              </div>
            ) : (
              <Field className="gap-1.5">
                <FieldLabel htmlFor="admin-token" className="text-xs text-muted-foreground">
                  Admin token（可选）
                </FieldLabel>
                <div className="flex items-center gap-2">
                  <Input
                    id="admin-token"
                    value={adminToken}
                    onChange={(event) => setAdminToken(event.target.value)}
                    placeholder="至少 32 位"
                    type="password"
                    autoComplete="off"
                    className="h-8 min-w-0 flex-1 rounded-lg"
                  />
                  <Button
                    variant="outline"
                    size="pill"
                    disabled={busy}
                    onClick={() => {
                      if (!adminToken.trim()) {
                        setMessage('请输入 admin token');
                        focusError();
                        return;
                      }
                      void run(async () => {
                        await loginAdmin(adminToken);
                        setAdminToken('');
                      });
                    }}
                  >
                    登录
                  </Button>
                </div>
              </Field>
            )}
          </section>}

          {(message || chatError) && (
            <div
              ref={errorRef}
              role="alert"
              tabIndex={-1}
              className="rounded-lg bg-destructive/10 px-3 py-2 text-[13px] leading-5 text-destructive"
            >
              {message ?? chatError}
            </div>
          )}
        </div>

        <DialogFooter>
          <Button variant="ghost" size="pill" disabled={busy || !tenantSession}
            onClick={() => void run(() => setMode('vela'))}>重新连接</Button>
          <Button variant="dark" size="pill" onClick={() => onOpenChange(false)}>
            完成
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
