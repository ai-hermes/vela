import type {
  AdminLoginResponse,
  AggregateBindingActionResponse,
  AggregateBindingListResponse,
  AgentListResponse,
  AgentResponse,
  APIKeysResponse,
  ArtifactDownloadIntentResponse,
  CallbackDeliveryListQuery,
  CallbackDeliveryListResponse,
  CallbackDeliveryResponse,
  CancelRequestResponse,
  CreateTenantResponse,
  IssueKeyResponse,
  LogoutScope,
  RegisterAgentInput,
  RegisterAgentResponse,
  RequestCapabilitiesResponse,
  RequestListQuery,
  RequestListResponse,
  RequestResponse,
  SessionStatusResponse,
  SubmitRequestInput,
  SubmitRequestInputBody,
  SubmitRequestInputResponse,
  SubmitRequestResponse,
  TenantQuotaPatch,
  TenantQuotaResponse,
  TenantsResponse,
  TenantLoginResponse,
  ToolCallListQuery,
  ToolCallPage,
} from './types.ts';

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

// Session CSRF tokens are held in memory only; the cookie itself is HttpOnly
// and never readable from JavaScript.
const csrfTokens: Record<CSRFScope, string | null> = { tenant: null, admin: null };

export function setCSRFTokens(tokens: { tenant?: string | null; admin?: string | null }): void {
  if (tokens.tenant !== undefined) csrfTokens.tenant = tokens.tenant ?? null;
  if (tokens.admin !== undefined) csrfTokens.admin = tokens.admin ?? null;
}

export function getCSRFToken(scope: CSRFScope): string | null {
  return csrfTokens[scope];
}

let unauthorizedHandler: ((scope: CSRFScope) => void) | null = null;

/** Registers the store callback invoked when a cookie session gets a 401. */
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
    if (csrfToken) {
      headers['X-CSRF-Token'] = csrfToken;
    }
  }

  let response: Response;
  try {
    response = await fetch(buildUrl(path, options.query), {
      method,
      headers,
      body,
      signal: options.signal,
      cache: 'no-store',
      credentials: 'include',
    });
  } catch (error) {
    if (error instanceof DOMException && error.name === 'AbortError') throw error;
    throw new ApiError(0, `无法连接控制面（${error instanceof Error ? error.message : String(error)}）`);
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const text = await response.text();
  let payload: unknown = undefined;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = undefined;
    }
  }

  if (!response.ok) {
    if (response.status === 401 && auth !== 'none') {
      // The server rejected the cookie session: clear local state once so
      // pages prompt for login instead of retrying in a loop.
      unauthorizedHandler?.(auth);
    }
    const message =
      payload && typeof payload === 'object' && 'error' in payload && typeof payload.error === 'string'
        ? payload.error
        : text || `HTTP ${response.status}`;
    throw new ApiError(response.status, message);
  }

  if (!text) {
    throw new ApiError(response.status, '服务端返回了空响应');
  }
  if (payload === undefined) {
    throw new ApiError(response.status, '服务端返回了非 JSON 响应');
  }
  return payload as T;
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

export function fetchSession(): Promise<SessionStatusResponse> {
  return apiFetch<SessionStatusResponse>('/auth/session', { auth: 'none' });
}

export function logoutRequest(scope: LogoutScope, csrfToken?: string | null): Promise<void> {
  return apiFetch<void>('/auth/logout', {
    method: 'POST',
    auth: 'none',
    csrfToken: csrfToken ?? null,
    body: { scope },
  });
}

export function listAgents(): Promise<AgentListResponse> {
  return apiFetch<AgentListResponse>('/v1/agents', { auth: 'tenant' });
}

export function submitRequest(
  agentId: string,
  input: SubmitRequestInput,
): Promise<SubmitRequestResponse> {
  const body: SubmitRequestInput = { prompt: input.prompt };
  if (input.aggregateId !== undefined && input.aggregateId !== '') {
    body.aggregateId = input.aggregateId;
  }
  if (input.requestId !== undefined && input.requestId !== '') {
    body.requestId = input.requestId;
  }
  return apiFetch<SubmitRequestResponse>(`/v1/agents/${encodeURIComponent(agentId)}/requests`, {
    method: 'POST',
    auth: 'tenant',
    body,
  });
}

export function getRequest(id: string): Promise<RequestResponse> {
  return apiFetch<RequestResponse>(`/v1/requests/${encodeURIComponent(id)}`, { auth: 'tenant' });
}

/**
 * Issue a short-lived presigned download URL for one uploaded artifact. The
 * control plane returns an origin-relative path; resolve it against the
 * console's `/api` proxy before downloading it.
 */
export function getArtifactDownloadURL(id: string): Promise<ArtifactDownloadIntentResponse> {
  return apiFetch<ArtifactDownloadIntentResponse>(
    `/v1/artifacts/${encodeURIComponent(id)}/download-url`,
    { auth: 'tenant' },
  );
}

/**
 * Cooperatively cancel an admitted request (Runtime Protocol v2 §3). The
 * server returns the current request plus the runtime's neutral cancel state;
 * the terminal failed/unanswered state is observed asynchronously by refreshing
 * the request. An unsubmitted request returns 409, an unsupported runtime 501,
 * and an unavailable Actor 503.
 */
export function cancelRequest(
  id: string,
  reason?: string,
): Promise<CancelRequestResponse> {
  const body = reason !== undefined ? { reason } : {};
  return apiFetch<CancelRequestResponse>(`/v1/requests/${encodeURIComponent(id)}/cancel`, {
    method: 'POST',
    auth: 'tenant',
    body,
  });
}

/**
 * Create a random idempotency key for one pending-input action attempt. Retries
 * of the same action payload reuse the key so the control plane/runtime dedupe
 * it; changing the action payload generates a new key.
 */
export function createIdempotencyKey(): string {
  const cryptoApi = globalThis.crypto;
  if (cryptoApi && typeof cryptoApi.randomUUID === 'function') {
    return cryptoApi.randomUUID();
  }
  if (cryptoApi && typeof cryptoApi.getRandomValues === 'function') {
    const bytes = new Uint8Array(16);
    cryptoApi.getRandomValues(bytes);
    return Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  }
  return `input-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

/**
 * Submit an approval/reject/clarification decision for one pending input
 * (`POST /v1/requests/:id/input`). Cookie sessions get `X-CSRF-Token` via
 * `apiFetch` (bearer keys are unaffected); the server returns `202` with the
 * wait `inputId` and, when the Actor is waking, `delivery:"queued"`.
 */
export function submitRequestInput(
  id: string,
  body: SubmitRequestInputBody,
): Promise<SubmitRequestInputResponse> {
  const requestBody: SubmitRequestInputBody = {
    idempotencyKey: body.idempotencyKey,
    ...(body.target !== undefined ? { target: body.target } : {}),
    kind: body.kind,
    payload: body.payload,
  };
  return apiFetch<SubmitRequestInputResponse>(
    `/v1/requests/${encodeURIComponent(id)}/input`,
    {
      method: 'POST',
      auth: 'tenant',
      body: requestBody,
    },
  );
}

/** Fetch the pinned Actor's static capabilities so actions can gate on `features.cancel`. */
export function getRequestCapabilities(
  id: string,
  signal?: AbortSignal,
): Promise<RequestCapabilitiesResponse> {
  return apiFetch<RequestCapabilitiesResponse>(
    `/v1/requests/${encodeURIComponent(id)}/capabilities`,
    { auth: 'tenant', signal },
  );
}

export function listRequests(query: RequestListQuery = {}, signal?: AbortSignal): Promise<RequestListResponse> {
  return apiFetch<RequestListResponse>('/v1/requests', {
    auth: 'tenant',
    signal,
    query: {
      agentId: query.agentId,
      status: query.status,
      aggregateId: query.aggregateId,
      parentRequestId: query.parentRequestId,
      limit: query.limit,
      cursor: query.cursor,
    },
  });
}

/**
 * One page of tool-call history for a request, via the tenant cookie session
 * (same auth scope as `getRequest`). `limit` defaults to 50 server-side and
 * must be within 1..200; `cursor` is opaque and forwarded as-is. The request
 * not existing yields 404, an unavailable runtime/actor yields 503, and an
 * un-dispatched request yields an empty page with `nextCursor: null`.
 */
export function listRequestTools(
  requestId: string,
  query: ToolCallListQuery = {},
  signal?: AbortSignal,
): Promise<ToolCallPage> {
  return apiFetch<ToolCallPage>(`/v1/requests/${encodeURIComponent(requestId)}/tools`, {
    auth: 'tenant',
    query: { limit: query.limit, cursor: query.cursor },
    signal,
  });
}

export function listTenants(): Promise<TenantsResponse> {
  return apiFetch<TenantsResponse>('/admin/v1/tenants', { auth: 'admin' });
}

export function listApiKeys(tenantId: string): Promise<APIKeysResponse> {
  return apiFetch<APIKeysResponse>(`/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys`, {
    auth: 'admin',
  });
}

export function createTenant(id: string): Promise<CreateTenantResponse> {
  return apiFetch<CreateTenantResponse>('/admin/v1/tenants', {
    method: 'POST',
    auth: 'admin',
    body: { id },
  });
}

export function issueKey(tenantId: string): Promise<IssueKeyResponse> {
  return apiFetch<IssueKeyResponse>(`/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys`, {
    method: 'POST',
    auth: 'admin',
  });
}

export function revokeKey(tenantId: string, keyId: string): Promise<void> {
  return apiFetch<void>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys/${encodeURIComponent(keyId)}`,
    {
      method: 'DELETE',
      auth: 'admin',
    },
  );
}

export function getTenantQuota(tenantId: string): Promise<TenantQuotaResponse> {
  return apiFetch<TenantQuotaResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/quota`,
    { auth: 'admin' },
  );
}

export function updateTenantQuota(
  tenantId: string,
  patch: TenantQuotaPatch,
): Promise<TenantQuotaResponse> {
  return apiFetch<TenantQuotaResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/quota`,
    { method: 'PUT', auth: 'admin', body: patch },
  );
}

export function listAggregateBindings(
  tenantId: string,
  agentId: string,
): Promise<AggregateBindingListResponse> {
  return apiFetch<AggregateBindingListResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/aggregate-bindings`,
    { auth: 'admin' },
  );
}

export function patchAgentEnabled(
  tenantId: string,
  agentId: string,
  enabled: boolean,
): Promise<AgentResponse> {
  return apiFetch<AgentResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}`,
    {
      method: 'PATCH',
      auth: 'admin',
      body: { enabled },
    },
  );
}


function aggregateBindingPath(
  tenantId: string,
  agentId: string,
  aggregateId: string,
): string {
  return `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/aggregate-bindings/${encodeURIComponent(aggregateId)}`;
}

export function suspendAggregateBinding(
  tenantId: string,
  agentId: string,
  aggregateId: string,
): Promise<AggregateBindingActionResponse> {
  return apiFetch<AggregateBindingActionResponse>(
    `${aggregateBindingPath(tenantId, agentId, aggregateId)}/suspend`,
    { method: 'POST', auth: 'admin' },
  );
}

export function resumeAggregateBinding(
  tenantId: string,
  agentId: string,
  aggregateId: string,
): Promise<AggregateBindingActionResponse> {
  return apiFetch<AggregateBindingActionResponse>(
    `${aggregateBindingPath(tenantId, agentId, aggregateId)}/resume`,
    { method: 'POST', auth: 'admin' },
  );
}

export function retireAggregateBinding(
  tenantId: string,
  agentId: string,
  aggregateId: string,
): Promise<AggregateBindingActionResponse> {
  return apiFetch<AggregateBindingActionResponse>(
    `${aggregateBindingPath(tenantId, agentId, aggregateId)}/retire`,
    { method: 'POST', auth: 'admin' },
  );
}

export function resetAggregateBinding(
  tenantId: string,
  agentId: string,
  aggregateId: string,
): Promise<AggregateBindingActionResponse> {
  return apiFetch<AggregateBindingActionResponse>(
    `${aggregateBindingPath(tenantId, agentId, aggregateId)}/reset`,
    { method: 'POST', auth: 'admin' },
  );
}

export function registerAgent(
  tenantId: string,
  input: RegisterAgentInput,
): Promise<RegisterAgentResponse> {
  const body: RegisterAgentInput = {
    name: input.name,
    clusterId: input.clusterId,
    atespace: input.atespace,
    credentialRef: input.credentialRef,
    isDefault: input.isDefault,
    isolationPolicy: input.isolationPolicy,
  };
  if (input.actorName) body.actorName = input.actorName;
  return apiFetch<RegisterAgentResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents`,
    { method: 'POST', auth: 'admin', body },
  );
}

function callbackDeliveryQuery(query: CallbackDeliveryListQuery): Record<string, string | number | undefined> {
  return {
    status: query.status || undefined,
    event: query.event || undefined,
    requestId: query.requestId?.trim() || undefined,
    endpointId: query.endpointId?.trim() || undefined,
    limit: query.limit,
    cursor: query.cursor,
  };
}

export function listCallbackDeliveries(
  query: CallbackDeliveryListQuery = {},
): Promise<CallbackDeliveryListResponse> {
  return apiFetch<CallbackDeliveryListResponse>('/v1/callback-deliveries', {
    auth: 'tenant',
    query: callbackDeliveryQuery(query),
  });
}

export function redriveCallbackDelivery(id: string): Promise<CallbackDeliveryResponse> {
  return apiFetch<CallbackDeliveryResponse>(
    `/v1/callback-deliveries/${encodeURIComponent(id)}/redrive`,
    { method: 'POST', auth: 'tenant' },
  );
}

export function listAdminCallbackDeliveries(
  tenantId: string,
  query: CallbackDeliveryListQuery = {},
): Promise<CallbackDeliveryListResponse> {
  return apiFetch<CallbackDeliveryListResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/callback-deliveries`,
    { auth: 'admin', query: callbackDeliveryQuery(query) },
  );
}

export function redriveAdminCallbackDelivery(
  tenantId: string,
  id: string,
): Promise<CallbackDeliveryResponse> {
  return apiFetch<CallbackDeliveryResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/callback-deliveries/${encodeURIComponent(id)}/redrive`,
    { method: 'POST', auth: 'admin' },
  );
}
