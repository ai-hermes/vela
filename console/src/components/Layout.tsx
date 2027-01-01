import { useEffect, useState } from 'react';
import { NavLink, Outlet } from 'react-router-dom';
import { Bot, FileClock, FlaskConical, KeyRound, ListChecks, Send, ShieldCheck } from 'lucide-react';
import { ApiError } from '../api/client';
import type { LogoutScope } from '../api/types';
import { useAuthStore } from '../stores/auth';
import { cn, errorMessage, formatTimestamp } from '../lib/utils';
import { Button } from './ui/button';
import { Input } from './ui/input';

const NAV_ITEMS = [
  { to: '/', label: 'Playground', icon: FlaskConical, end: true },
  { to: '/requests', label: 'Requests', icon: ListChecks, end: false },
  { to: '/callback-dead-letters', label: '回调死信', icon: Send, end: false },
  { to: '/audit-events', label: '审计事件', icon: FileClock, end: true },
  { to: '/agents', label: 'Agents', icon: Bot, end: false },
  { to: '/admin', label: 'Admin', icon: ShieldCheck, end: false },
];

export function Layout() {
  const tenantSession = useAuthStore((s) => s.tenantSession);
  const adminSession = useAuthStore((s) => s.adminSession);
  const loading = useAuthStore((s) => s.loading);
  const refreshSession = useAuthStore((s) => s.refreshSession);
  const loginTenant = useAuthStore((s) => s.loginTenant);
  const logout = useAuthStore((s) => s.logout);
  const [draft, setDraft] = useState('');
  const [showToken, setShowToken] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [loginError, setLoginError] = useState('');
  const [logoutError, setLogoutError] = useState('');

  useEffect(() => {
    void refreshSession();
  }, [refreshSession]);

  const onLogin = async () => {
    setLoginError('');
    setLogoutError('');
    if (!draft.trim()) {
      setLoginError('请输入 tenant API key');
      return;
    }
    setSubmitting(true);
    try {
      await loginTenant(draft);
      setDraft('');
    } catch (err) {
      setLoginError(
        err instanceof ApiError && err.status === 401
          ? 'tenant API key 无效或已撤销（401）'
          : `登录失败：${errorMessage(err)}`,
      );
    } finally {
      setSubmitting(false);
    }
  };

  const onLogout = async (scope: LogoutScope) => {
    setLogoutError('');
    try {
      await logout(scope);
    } catch (err) {
      setLogoutError(`退出失败：${errorMessage(err)}`);
    }
  };

  return (
    <div className="flex min-h-screen">
      <aside className="flex w-56 shrink-0 flex-col border-r bg-muted/30">
        <div className="flex h-14 items-center gap-2 border-b px-4">
          <div className="flex h-7 w-7 items-center justify-center rounded-md bg-primary text-xs font-bold text-primary-foreground">
            V
          </div>
          <div>
            <div className="text-sm font-semibold leading-tight">Vela Console</div>
            <div className="text-[11px] text-muted-foreground">Agent 控制台</div>
          </div>
        </div>
        <nav className="flex flex-col gap-1 p-2">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) =>
                cn(
                  'flex items-center gap-2 rounded-md px-3 py-2 text-sm font-medium transition-colors',
                  isActive
                    ? 'bg-primary text-primary-foreground'
                    : 'text-muted-foreground hover:bg-accent hover:text-accent-foreground',
                )
              }
            >
              <item.icon className="h-4 w-4" />
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="mt-auto p-3 text-[11px] leading-relaxed text-muted-foreground">
          浏览器仅使用 HttpOnly 会话 cookie（不写入 sessionStorage / localStorage），刷新页面保持登录。
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex min-h-14 flex-wrap items-center gap-2 border-b bg-background px-4 py-2">
          <KeyRound className="h-4 w-4 text-muted-foreground" />
          {loading ? (
            <span className="text-sm text-muted-foreground">正在恢复会话…</span>
          ) : (
            <>
              {tenantSession ? (
                <span className="whitespace-nowrap text-sm">
                  Tenant：<code className="rounded bg-muted px-1 text-xs">{tenantSession.tenantId}</code>
                  <span
                    className="ml-1 text-xs text-muted-foreground"
                    title={`会话过期时间：${formatTimestamp(tenantSession.expiresAt)}`}
                  >
                    （已登录）
                  </span>
                </span>
              ) : (
                <>
                  <span className="whitespace-nowrap text-sm font-medium">Tenant 登录</span>
                  <Input
                    id="tenant-header-login"
                    className="max-w-md flex-1"
                    type={showToken ? 'text' : 'password'}
                    placeholder="粘贴 tenant API key（登录）"
                    value={draft}
                    onChange={(e) => setDraft(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') void onLogin();
                    }}
                    autoComplete="off"
                  />
                  <Button
                    id="tenant-header-login-submit"
                    size="sm"
                    onClick={() => void onLogin()}
                    disabled={submitting}
                  >
                    {submitting ? '登录中…' : '登录'}
                  </Button>
                  <Button size="sm" variant="ghost" onClick={() => setShowToken((v) => !v)}>
                    {showToken ? '隐藏' : '显示'}
                  </Button>
                </>
              )}
              {adminSession && (
                <span className="whitespace-nowrap text-sm">
                  <code className="rounded bg-muted px-1 text-xs">Admin</code> 已登录
                </span>
              )}
              {tenantSession && (
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => void onLogout('tenant')}
                >
                  退出 Tenant
                </Button>
              )}
              {adminSession && (
                <Button size="sm" variant="outline" onClick={() => void onLogout('admin')}>
                  退出 Admin
                </Button>
              )}
              {tenantSession && adminSession && (
                <Button size="sm" variant="ghost" onClick={() => void onLogout('all')}>
                  全部退出
                </Button>
              )}
            </>
          )}
          {loginError && <span className="text-xs text-red-600">{loginError}</span>}
          {logoutError && <span className="text-xs text-red-600">{logoutError}</span>}
        </header>
        <main className="flex-1 p-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
