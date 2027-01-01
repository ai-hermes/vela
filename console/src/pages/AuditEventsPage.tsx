import { AuditEventsPanel } from '../audit/AuditEventsPanel.js';
import { TokenRequired } from '../components/TokenRequired.js';
import { useAuthStore } from '../stores/auth.js';

export function AuditEventsPage() {
  const loading = useAuthStore((state) => state.loading);
  const tenantId = useAuthStore((state) => state.tenantSession?.tenantId);

  if (loading) {
    return <p role="status" className="text-sm text-muted-foreground">正在恢复会话…</p>;
  }

  if (!tenantId) {
    return <TokenRequired hint="登录后可查看该租户的审计事件。" />;
  }

  return <AuditEventsPanel key={tenantId} />;
}
