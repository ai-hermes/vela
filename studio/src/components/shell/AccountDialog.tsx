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

        <div className="mt-[16px] flex flex-col gap-[16px]">
          {/* Tenant */}
          <section className="flex flex-col gap-[8px]">
            <div className="flex items-center gap-[6px] text-[14px] leading-[22px] font-medium text-[#0c0d0e]">
              <KeyRound className="h-4 w-4 text-[#5f6672]" />
              Tenant 会话
            </div>
            {tenantSession ? (
              <div className="flex items-center justify-between gap-[12px] rounded-[12px] bg-[#f8f9fb] px-[12px] py-[10px]">
                <div className="min-w-0">
                  <div className="truncate text-[13px] leading-[20px] text-[#0c0d0e]">
                    tenant：{tenantSession.tenantId}
                  </div>
                  <div className="text-[12px] leading-[18px] text-[#666d77]">
                    到期：{new Date(tenantSession.expiresAt).toLocaleString('zh-CN', { hour12: false })}
                  </div>
                </div>
                <Button
                  variant="outline"
                  size="pill"
                  disabled={busy}
                  onClick={() =>
                    run(async () => {
                      await logout('tenant');
                      await setMode('mock');
                    })
                  }
                >
                  退出
                </Button>
              </div>
            ) : (
              <div className="flex flex-col gap-[6px]">
                <label
                  htmlFor="tenant-api-key"
                  className="text-[12px] leading-[18px] text-[#5f6672]"
                >
                  Tenant API key
                </label>
                <div className="flex items-center gap-[8px]">
                  <input
                    id="tenant-api-key"
                    value={apiKey}
                    onChange={(event) => setApiKey(event.target.value)}
                    placeholder="acp_..."
                    type="password"
                    autoComplete="off"
                    className="vs-input min-w-0 flex-1"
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
              </div>
            )}
          </section>

          {/* Admin */}
          <section className="flex flex-col gap-[8px]">
            <div className="flex items-center gap-[6px] text-[14px] leading-[22px] font-medium text-[#0c0d0e]">
              <ShieldCheck className="h-4 w-4 text-[#5f6672]" />
              Admin 会话
            </div>
            {adminSession ? (
              <div className="flex items-center justify-between gap-[12px] rounded-[12px] bg-[#f8f9fb] px-[12px] py-[10px]">
                <div className="text-[12px] leading-[18px] text-[#666d77]">
                  到期：{new Date(adminSession.expiresAt).toLocaleString('zh-CN', { hour12: false })}
                </div>
                <Button
                  variant="outline"
                  size="pill"
                  disabled={busy}
                  onClick={() => run(() => logout('admin'))}
                >
                  退出
                </Button>
              </div>
            ) : (
              <div className="flex flex-col gap-[6px]">
                <label htmlFor="admin-token" className="text-[12px] leading-[18px] text-[#5f6672]">
                  Admin token（可选）
                </label>
                <div className="flex items-center gap-[8px]">
                  <input
                    id="admin-token"
                    value={adminToken}
                    onChange={(event) => setAdminToken(event.target.value)}
                    placeholder="至少 32 位"
                    type="password"
                    autoComplete="off"
                    className="vs-input min-w-0 flex-1"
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
              </div>
            )}
          </section>

          {(message || chatError) && (
            <div
              ref={errorRef}
              role="alert"
              tabIndex={-1}
              className="rounded-[8px] bg-[#fff5f3] px-[12px] py-[8px] text-[13px] leading-[20px] text-[#b42318]"
            >
              {message ?? chatError}
            </div>
          )}
        </div>

        <DialogFooter>
          {mode === 'vela' ? (
            <Button variant="ghost" size="pill" disabled={busy} onClick={() => run(() => setMode('mock'))}>
              切回演示数据
            </Button>
          ) : (
            <Button
              variant="ghost"
              size="pill"
              disabled={busy || !tenantSession}
              title={tenantSession ? undefined : '需要先登录 tenant'}
              onClick={() => run(() => setMode('vela'))}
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
