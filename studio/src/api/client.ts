import type {
  AdminLoginResponse,
  AgentListResponse,
  LogoutScope,
  RequestListQuery,
  RequestListResponse,
  RequestResponse,
  SessionStatusResponse,
  SubmitRequestInput,
  SubmitRequestResponse,
  TenantLoginResponse,
  TenantQuotaResponse,
} from './types';

/**
 * 控制面 HTTP 客户端。
 * - 浏览器同源调用（开发走 Vite `/api` 代理），cookie 会话 + CSRF 头。
 * - 控制面不发 CORS 头，所以 base 固定为同源 `/api`。
 */
export const API_BASE = '/api';

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

export type AuthScope = 'tenant' | 'admin' | 'none';
type CSRFScope = 'tenant' | 'admin';

// CSRF token 只放内存；cookie 是 HttpOnly，JS 读不到。
const csrfTokens: Record<CSRFScope, string | null> = { tenant: null, admin: null };

export function setCSRFTokens(tokens: { tenant?: string | null; admin?: string | null }): void {
  if (tokens.tenant !== undefined) csrfTokens.tenant = tokens.tenant ?? null;
  if (tokens.admin !== undefined) csrfTokens.admin = tokens.admin ?? null;
}

export function getCSRFToken(scope: CSRFScope): string | null {
  return csrfTokens[scope];
}

let unauthorizedHandler: ((scope: CSRFScope) => void) | null = null;

/** cookie 会话收到 401 时回调（清空本地会话状态）。 */
export function setUnauthorizedHandler(handler: ((scope: CSRFScope) => void) | null): void {
  unauthorizedHandler = handler;
}

export interface RequestOptions {
  method?: string;
  auth?: AuthScope;
  csrfToken?: string | null;
  body?: unknown;
  query?: Record<string, string | number | undefined | null>;
  signal?: AbortSignal;
}

/** 控制面 JSON 调用统一超时（默认 10s），避免代理/隧道挂起时整个初始化被拖死 */
const CLIENT_TIMEOUT_MS = 10_000;

function isWriteMethod(method: string): boolean {
  const upper = method.toUpperCase();
  return upper !== 'GET' && upper !== 'HEAD' && upper !== 'OPTIONS';
}

function buildUrl(path: string, query?: RequestOptions['query']): string {
  const params = new URLSearchParams();
  if (query) {
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined && value !== null && value !== '') {
        params.set(key, String(value));
      }
    }
  }
  const qs = params.toString();
  return `${API_BASE}${path}${qs ? `?${qs}` : ''}`;
}

export async function apiFetch<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const method = options.method ?? 'GET';
  const auth = options.auth ?? 'none';
  const headers: Record<string, string> = { Accept: 'application/json' };
  let body: string | undefined;
  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
    body = JSON.stringify(options.body);
  }
  if (isWriteMethod(method)) {
    const csrfToken =
      options.csrfToken !== undefined
        ? options.csrfToken
        : auth !== 'none'
          ? csrfTokens[auth]
          : null;
    if (csrfToken) headers['X-CSRF-Token'] = csrfToken;
  }

  let response: Response;
  try {
    const signal = options.signal
      ? AbortSignal.any([options.signal, AbortSignal.timeout(CLIENT_TIMEOUT_MS)])
      : AbortSignal.timeout(CLIENT_TIMEOUT_MS);
    response = await fetch(buildUrl(path, options.query), {
      method,
      headers,
      body,
      signal,
      cache: 'no-store',
      credentials: 'include',
    });
  } catch (error) {
    if (error instanceof DOMException && error.name === 'AbortError') throw error;
    throw new ApiError(
      0,
      `无法连接控制面（${error instanceof Error ? error.message : String(error)}）`,
    );
  }

  if (response.status === 204) return undefined as T;

  const text = await response.text();
  let payload: unknown;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = undefined;
    }
  }

  if (!response.ok) {
    if (response.status === 401 && auth !== 'none') unauthorizedHandler?.(auth);
    const message =
      payload &&
      typeof payload === 'object' &&
      'error' in payload &&
      typeof (payload as { error?: unknown }).error === 'string'
        ? (payload as { error: string }).error
        : text || `HTTP ${response.status}`;
    throw new ApiError(response.status, message);
  }

  if (!text) throw new ApiError(response.status, '服务端返回了空响应');
  if (payload === undefined) throw new ApiError(response.status, '服务端返回了非 JSON 响应');
  return payload as T;
}

/* ------------------------------- 会话 ------------------------------- */

export function fetchSession(): Promise<SessionStatusResponse> {
  return apiFetch<SessionStatusResponse>('/auth/session', { auth: 'none' });
}

export function loginTenant(apiKey: string): Promise<TenantLoginResponse> {
  return apiFetch<TenantLoginResponse>('/auth/tenant/login', {
    method: 'POST',
    auth: 'none',
    body: { apiKey },
  });
}

export function loginAdmin(adminToken: string): Promise<AdminLoginResponse> {
  return apiFetch<AdminLoginResponse>('/auth/admin/login', {
    method: 'POST',
    auth: 'none',
    body: { adminToken },
  });
}

export function logoutRequest(scope: LogoutScope, csrfToken?: string | null): Promise<void> {
  return apiFetch<void>('/auth/logout', {
    method: 'POST',
    auth: 'none',
    csrfToken: csrfToken ?? null,
    body: { scope },
  });
}

/* ------------------------------- 业务 ------------------------------- */

export function listAgents(): Promise<AgentListResponse> {
  return apiFetch<AgentListResponse>('/v1/agents', { auth: 'tenant' });
}

export function submitRequest(
  agentId: string,
  input: SubmitRequestInput,
): Promise<SubmitRequestResponse> {
  const body: SubmitRequestInput = { prompt: input.prompt };
  if (input.aggregateId) body.aggregateId = input.aggregateId;
  if (input.requestId) body.requestId = input.requestId;
  return apiFetch<SubmitRequestResponse>(`/v1/agents/${encodeURIComponent(agentId)}/requests`, {
    method: 'POST',
    auth: 'tenant',
    body,
  });
}

export function getRequest(id: string): Promise<RequestResponse> {
  return apiFetch<RequestResponse>(`/v1/requests/${encodeURIComponent(id)}`, { auth: 'tenant' });
}

export function listRequests(query: RequestListQuery = {}): Promise<RequestListResponse> {
  return apiFetch<RequestListResponse>('/v1/requests', {
    auth: 'tenant',
    query: {
      agentId: query.agentId,
      status: query.status,
      aggregateId: query.aggregateId,
      limit: query.limit,
      cursor: query.cursor,
    },
  });
}

export function getTenantQuota(): Promise<TenantQuotaResponse> {
  return apiFetch<TenantQuotaResponse>('/v1/quota', { auth: 'tenant' });
}

/** Download via the Studio BFF; the tenant credential and presigned URL stay server-side. */
export async function downloadProducedArtifact(
  requestId: string,
  artifactId: string,
  filename: string,
): Promise<void> {
  const response = await fetch(
    `${API_BASE}/studio/artifacts/produced/${encodeURIComponent(requestId)}/${encodeURIComponent(artifactId)}/download`,
    { credentials: 'include', cache: 'no-store' },
  );
  if (!response.ok) {
    const payload = await response.json().catch(() => null) as { error?: unknown } | null;
    throw new ApiError(response.status, typeof payload?.error === 'string' ? payload.error : `HTTP ${response.status}`);
  }

  const href = URL.createObjectURL(await response.blob());
  const anchor = document.createElement('a');
  anchor.href = href;
  anchor.download = filename;
  anchor.click();
  setTimeout(() => URL.revokeObjectURL(href), 1000);
}
