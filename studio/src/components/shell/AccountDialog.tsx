import { useRef, useState } from 'react';
import { KeyRound, ShieldCheck } from 'lucide-react';
import { ApiError } from '@/api/client';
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

/**
 * 账号 / 数据源面板：
 * - 用 tenant API key 登录控制面（cookie 会话 + CSRF），登录后切到 Vela 数据源
 * - 也可登录 admin（当前版本仅用于持有会话，admin 接口尚未接入页面）
 * - 未登录时保持演示数据
 */
export function AccountDialog({ open, onOpenChange }: AccountDialogProps) {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const adminSession = useAuthStore((s) => s.adminSession);
  const backendReachable = useAuthStore((s) => s.backendReachable);
  const loginTenant = useAuthStore((s) => s.loginTenant);
  const loginAdmin = useAuthStore((s) => s.loginAdmin);
  const logout = useAuthStore((s) => s.logout);

  const mode = useChatStore((s) => s.mode);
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
            当前数据源：{mode === 'vela' ? 'Vela 控制面' : '演示数据（mock）'}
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
                      await setMode('mock');
                    })
                  }
                >
                  退出
                </Button>
              </div>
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
          </section>

          {/* Admin */}
          <section className="flex flex-col gap-2">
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
          </section>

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
          {mode === 'vela' ? (
            <Button variant="ghost" size="pill" disabled={busy} onClick={() => void run(() => setMode('mock'))}>
              切回演示数据
            </Button>
          ) : (
            <Button
              variant="ghost"
              size="pill"
              disabled={busy || !tenantSession}
              title={tenantSession ? undefined : '需要先登录 tenant'}
              onClick={() => void run(() => setMode('vela'))}
            >
              使用 Vela 数据源
            </Button>
          )}
          <Button variant="dark" size="pill" onClick={() => onOpenChange(false)}>
            完成
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
