import type {
  AggregateBindingListResponse,
  AgentListResponse,
  AgentResponse,
  APIKeysResponse,
  CreateTenantResponse,
  IssueKeyResponse,
  RequestListQuery,
  RequestListResponse,
  RequestResponse,
  SubmitRequestInput,
  SubmitRequestResponse,
  TenantsResponse,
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

export interface RequestOptions {
  method?: string;
  token?: string;
  body?: unknown;
  query?: Record<string, string | number | undefined | null>;
  signal?: AbortSignal;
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
  const headers: Record<string, string> = { Accept: 'application/json' };
  if (options.token) {
    headers.Authorization = `Bearer ${options.token}`;
  }
  let body: string | undefined;
  if (options.body !== undefined) {
    headers['Content-Type'] = 'application/json';
    body = JSON.stringify(options.body);
  }

  let response: Response;
  try {
    response = await fetch(buildUrl(path, options.query), {
      method: options.method ?? 'GET',
      headers,
      body,
      signal: options.signal,
      cache: 'no-store',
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

export function listAgents(token: string): Promise<AgentListResponse> {
  return apiFetch<AgentListResponse>('/v1/agents', { token });
}

export function submitRequest(
  token: string,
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
    token,
    body,
  });
}

export function getRequest(token: string, id: string): Promise<RequestResponse> {
  return apiFetch<RequestResponse>(`/v1/requests/${encodeURIComponent(id)}`, { token });
}

export function listRequests(token: string, query: RequestListQuery = {}): Promise<RequestListResponse> {
  return apiFetch<RequestListResponse>('/v1/requests', {
    token,
    query: {
      agentId: query.agentId,
      status: query.status,
      aggregateId: query.aggregateId,
      limit: query.limit,
      cursor: query.cursor,
    },
  });
}

export function listTenants(adminToken: string): Promise<TenantsResponse> {
  return apiFetch<TenantsResponse>('/admin/v1/tenants', { token: adminToken });
}

export function listApiKeys(adminToken: string, tenantId: string): Promise<APIKeysResponse> {
  return apiFetch<APIKeysResponse>(`/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys`, {
    token: adminToken,
  });
}

export function createTenant(adminToken: string, id: string): Promise<CreateTenantResponse> {
  return apiFetch<CreateTenantResponse>('/admin/v1/tenants', {
    method: 'POST',
    token: adminToken,
    body: { id },
  });
}

export function issueKey(adminToken: string, tenantId: string): Promise<IssueKeyResponse> {
  return apiFetch<IssueKeyResponse>(`/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys`, {
    method: 'POST',
    token: adminToken,
  });
}

export function revokeKey(adminToken: string, tenantId: string, keyId: string): Promise<void> {
  return apiFetch<void>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/api-keys/${encodeURIComponent(keyId)}`,
    {
      method: 'DELETE',
      token: adminToken,
    },
  );
}

export function listAggregateBindings(
  adminToken: string,
  tenantId: string,
  agentId: string,
): Promise<AggregateBindingListResponse> {
  return apiFetch<AggregateBindingListResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/aggregate-bindings`,
    { token: adminToken },
  );
}

export function patchAgentEnabled(
  adminToken: string,
  tenantId: string,
  agentId: string,
  enabled: boolean,
): Promise<AgentResponse> {
  return apiFetch<AgentResponse>(
    `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}`,
    {
      method: 'PATCH',
      token: adminToken,
      body: { enabled },
    },
  );
}
