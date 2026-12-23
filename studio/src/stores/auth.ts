import { create } from 'zustand';
import {
  ApiError,
  fetchSession,
  loginAdmin as loginAdminRequest,
  loginTenant as loginTenantRequest,
  logoutRequest,
  setCSRFTokens,
  setUnauthorizedHandler,
} from '../api/client.ts';
import type { AdminSession, LogoutScope, TenantSession } from '../api/types.ts';

function syncCSRFTokens(tenant: TenantSession | null, admin: AdminSession | null): void {
  setCSRFTokens({ tenant: tenant?.csrfToken ?? null, admin: admin?.csrfToken ?? null });
}

interface AuthState {
  oidc: boolean;
  displayName: string | null;
  email: string | null;
  tenantSession: TenantSession | null;
  adminSession: AdminSession | null;
  loading: boolean;
  /** 控制面是否可达（/auth/session 成功返回）。不可达时显示连接错误。 */
  backendReachable: boolean;
  refreshSession: () => Promise<void>;
  loginTenant: (apiKey: string) => Promise<void>;
  loginAdmin: (adminToken: string) => Promise<void>;
  logout: (scope?: LogoutScope) => Promise<void>;
}

let refreshInFlight: Promise<void> | null = null;

export const useAuthStore = create<AuthState>((set, get) => ({
  oidc: false,
  displayName: null,
  email: null,
  tenantSession: null,
  adminSession: null,
  loading: true,
  backendReachable: false,

  refreshSession: () => {
    if (refreshInFlight) return refreshInFlight;
    set({ loading: true });
    refreshInFlight = (async () => {
      try {
        const response = await fetchSession();
        const tenant = response.tenant ?? null;
        const admin = response.admin ?? null;
        syncCSRFTokens(tenant, admin);
        set({ oidc: response.authentication === 'oidc', displayName: response.user?.displayName ?? null, email: response.user?.email ?? null, tenantSession: tenant, adminSession: admin, loading: false, backendReachable: true });
      } catch {
        // 控制面不可达或代理未配置：显示连接失败，不清空已有内存会话。
        set({ loading: false, backendReachable: false });
      }
    })().finally(() => {
      refreshInFlight = null;
    });
    return refreshInFlight;
  },

  loginTenant: async (apiKey) => {
    const trimmed = apiKey.trim();
    if (!trimmed) throw new ApiError(401, 'unauthorized');
    const response = await loginTenantRequest(trimmed);
    const session: TenantSession = {
      tenantId: response.tenantId,
      csrfToken: response.csrfToken,
      expiresAt: response.expiresAt,
    };
    syncCSRFTokens(session, get().adminSession);
    set({ tenantSession: session, backendReachable: true });
  },

  loginAdmin: async (adminToken) => {
    const trimmed = adminToken.trim();
    if (!trimmed) throw new ApiError(401, 'unauthorized');
    const response = await loginAdminRequest(trimmed);
    const session: AdminSession = {
      csrfToken: response.csrfToken,
      expiresAt: response.expiresAt,
    };
    syncCSRFTokens(get().tenantSession, session);
    set({ adminSession: session, backendReachable: true });
  },

  logout: async (scope = 'all') => {
    const { tenantSession, adminSession } = get();
    const csrfToken =
      scope === 'tenant'
        ? tenantSession?.csrfToken
        : scope === 'admin'
          ? adminSession?.csrfToken
          : (tenantSession?.csrfToken ?? adminSession?.csrfToken);
    await logoutRequest(scope, csrfToken ?? null);
    const nextTenant = scope === 'tenant' || scope === 'all' ? null : tenantSession;
    const nextAdmin = scope === 'admin' || scope === 'all' ? null : adminSession;
    syncCSRFTokens(nextTenant, nextAdmin);
    set({ tenantSession: nextTenant, adminSession: nextAdmin });
  },
}));

setUnauthorizedHandler((scope) => {
  const state = useAuthStore.getState();
  const tenant = scope === 'tenant' ? null : state.tenantSession;
  const admin = scope === 'admin' ? null : state.adminSession;
  syncCSRFTokens(tenant, admin);
  useAuthStore.setState({ tenantSession: tenant, adminSession: admin });
});
