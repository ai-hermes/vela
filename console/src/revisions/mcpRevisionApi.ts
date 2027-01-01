import { API_BASE, ApiError, apiFetch, getCSRFToken } from '../api/client.js';

interface McpServer {
  transport: 'http';
  url: string;
  auth?: { credentialRef: string; audience?: never } | { audience: string; credentialRef?: never };
  timeoutMs?: number;
  maxRetries?: 0 | 1;
}

export interface McpRevision {
  tenantId: string;
  agentId: string;
  revisionId: string;
  status: 'draft' | 'pending_approval' | 'active' | 'rejected' | 'archived';
  activatedAt?: string | null;
  /** Immediate source revision for a restored copy; absent on regular revisions. */
  restoredFrom?: string | null;
  config: { mcpServers?: Record<string, McpServer> };
}

/** Admin GET `/config-revisions` (paginated, newest first; capped at 100 rows). */
export async function listMcpRevisions(
  tenantId: string,
  agentId: string,
  signal?: AbortSignal,
): Promise<McpRevision[]> {
  const revisionsPath = `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/config-revisions`;
  const payload = await apiFetch<{ revisions?: unknown }>(revisionsPath, {
    auth: 'admin',
    query: { limit: 100 },
    signal,
  });
  if (!Array.isArray(payload.revisions)) throw new Error('Missing config revisions list');
  return payload.revisions as McpRevision[];
}

export function describeMcpRevisionsError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) return '管理员会话已失效，请重新登录。';
    if (error.status === 403) return '当前管理员会话没有查看该 Agent config revisions 的权限。';
    if (error.status === 404) return 'Agent 不存在或不属于该租户（404）。';
    if (error.status === 503) return 'config revisions 暂不可用，请稍后重试。';
    return `加载 config revisions 失败（HTTP ${error.status}）。`;
  }
  return '加载 config revisions 失败，请重试。';
}

type RestoreSource = Pick<McpRevision, 'tenantId' | 'agentId' | 'revisionId'>;
type RestoreStatus = Exclude<McpRevision['status'], 'draft'>;
export type RestoreResult =
  | { kind: 'revision'; revisionId: string; status: RestoreStatus }
  | { kind: 'unavailable'; copyCreated: boolean };

const uuidV4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const memoryKeys = new Map<string, string>();

async function restoreSlot(path: string, csrfToken: string): Promise<string> {
  // Persist only the idempotency key, with the admin session fingerprint as its namespace.
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(csrfToken));
  const session = [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('');
  return `vela:restore:${session}:${path}`;
}

function restoreKey(slot: string): string {
  const cached = memoryKeys.get(slot);
  if (cached) return cached;

  let key: string = crypto.randomUUID();
  try {
    const stored = sessionStorage.getItem(slot);
    if (stored && uuidV4.test(stored)) key = stored;
    else sessionStorage.setItem(slot, key);
  } catch {
    // Preserve retries in memory when browser policy blocks storage.
  }
  memoryKeys.set(slot, key);
  return key;
}

function forgetRestoreKey(slot: string): void {
  memoryKeys.delete(slot);
  try {
    sessionStorage.removeItem(slot);
  } catch {
    // Ignore storage failures; the in-memory key is already discarded.
  }
}

export async function restoreMcpRevision(source: RestoreSource): Promise<RestoreResult> {
  const csrfToken = getCSRFToken('admin');
  if (!csrfToken) throw new ApiError(401, 'Admin session required');

  const { tenantId, agentId, revisionId } = source;
  const revisionsPath = `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/config-revisions`;
  const path = `${revisionsPath}/${encodeURIComponent(revisionId)}/restore`;
  const slot = await restoreSlot(path, csrfToken);
  const key = restoreKey(slot);
  if (getCSRFToken('admin') !== csrfToken) throw new ApiError(401, 'Admin session changed');

  const response = await fetch(`${API_BASE}${path}`, {
    method: 'POST',
    credentials: 'include',
    cache: 'no-store',
    redirect: 'error',
    // Allow the control plane's default five-minute bundle publication timeout to elapse.
    signal: AbortSignal.timeout(360_000),
    headers: { Accept: 'application/json', 'X-CSRF-Token': csrfToken, 'Idempotency-Key': key },
  });

  if (response.status === 503) {
    // The current control plane returns 503 {"error":"operation unavailable"} without
    // Location, and baseline restore always yields pending_approval. This Location
    // branch is unreachable today; it is kept for the materialization-failure contract
    // that returns a committed copy with Location (docs/revision-mcp-restore.md §2.3).
    const prefix = `${revisionsPath}/`;
    const location = response.headers.get('Location') ?? '';
    const copyCreated = location.startsWith(prefix) && /^rev_[0-9a-f]{32}$/.test(location.slice(prefix.length));
    return { kind: 'unavailable', copyCreated };
  }
  if (!response.ok) throw new ApiError(response.status, 'Restore request failed');

  const payload = await response.json() as { revision?: { revisionId?: unknown; status?: unknown } } | null;
  const revision = payload?.revision;
  if (typeof revision?.revisionId !== 'string' || !revision.revisionId) {
    throw new Error('Missing restored revision ID');
  }
  const { status } = revision;
  if (status !== 'active' && status !== 'pending_approval' && status !== 'rejected' && status !== 'archived') {
    throw new Error('Unexpected restored revision status');
  }
  if (status === 'rejected' || status === 'archived') {
    // A rejected or archived copy can never activate again; replaying the same key
    // would only return it forever. A new key is a new operation (spec §2.1).
    forgetRestoreKey(slot);
  }
  return { kind: 'revision', revisionId: revision.revisionId, status };
}
