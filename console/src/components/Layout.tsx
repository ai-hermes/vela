import { useState } from 'react';
import { NavLink, Outlet } from 'react-router-dom';
import { Bot, FlaskConical, KeyRound, ListChecks, ShieldCheck } from 'lucide-react';
import { useAuthStore } from '../stores/auth';
import { Button } from './ui/button';
import { Input } from './ui/input';
import { cn } from '../lib/utils';

const NAV_ITEMS = [
  { to: '/', label: 'Playground', icon: FlaskConical, end: true },
  { to: '/requests', label: 'Requests', icon: ListChecks, end: false },
  { to: '/agents', label: 'Agents', icon: Bot, end: false },
  { to: '/admin', label: 'Admin', icon: ShieldCheck, end: false },
];

export function Layout() {
  const token = useAuthStore((s) => s.token);
  const setToken = useAuthStore((s) => s.setToken);
  const clearToken = useAuthStore((s) => s.clearToken);
  const [draft, setDraft] = useState(token);
  const [saved, setSaved] = useState(false);
  const [showToken, setShowToken] = useState(false);

  const save = () => {
    setToken(draft);
    setSaved(true);
    window.setTimeout(() => setSaved(false), 1500);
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
          Tenant token 保存在 sessionStorage，关闭标签页即清除。
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex h-14 items-center gap-3 border-b bg-background px-4">
          <KeyRound className="h-4 w-4 text-muted-foreground" />
          <span className="whitespace-nowrap text-sm font-medium">Tenant token</span>
          <Input
            className="max-w-md flex-1"
            type={showToken ? 'text' : 'password'}
            placeholder="粘贴 tenant API key（sessionStorage）"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') save();
            }}
          />
          <Button size="sm" onClick={save}>
            保存
          </Button>
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              setDraft('');
              clearToken();
            }}
            disabled={!token && !draft}
          >
            清除
          </Button>
          <Button size="sm" variant="ghost" onClick={() => setShowToken((v) => !v)}>
            {showToken ? '隐藏' : '显示'}
          </Button>
          {saved && <span className="text-xs text-emerald-600">已保存</span>}
          {!token && <span className="text-xs text-amber-600">未配置 token</span>}
        </header>
        <main className="flex-1 p-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
