import { create } from 'zustand';

const TENANT_TOKEN_KEY = 'vela.tenantToken';
const ADMIN_TOKEN_KEY = 'vela.adminToken';

function readSession(key: string): string {
  try {
    return sessionStorage.getItem(key) ?? '';
  } catch {
    return '';
  }
}

function writeSession(key: string, value: string): void {
  try {
    if (value) sessionStorage.setItem(key, value);
    else sessionStorage.removeItem(key);
  } catch {
    // sessionStorage may be unavailable (private mode); keep in-memory state.
  }
}

interface AuthState {
  token: string;
  adminToken: string;
  setToken: (token: string) => void;
  clearToken: () => void;
  setAdminToken: (token: string) => void;
  clearAdminToken: () => void;
}

export const useAuthStore = create<AuthState>((set) => ({
  token: readSession(TENANT_TOKEN_KEY),
  adminToken: readSession(ADMIN_TOKEN_KEY),
  setToken: (token) => {
    const trimmed = token.trim();
    writeSession(TENANT_TOKEN_KEY, trimmed);
    set({ token: trimmed });
  },
  clearToken: () => {
    writeSession(TENANT_TOKEN_KEY, '');
    set({ token: '' });
  },
  setAdminToken: (token) => {
    const trimmed = token.trim();
    writeSession(ADMIN_TOKEN_KEY, trimmed);
    set({ adminToken: trimmed });
  },
  clearAdminToken: () => {
    writeSession(ADMIN_TOKEN_KEY, '');
    set({ adminToken: '' });
  },
}));
