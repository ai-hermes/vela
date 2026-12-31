import { API_BASE, ApiError, getCSRFToken } from '../api/client.js';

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
  config: { mcpServers?: Record<string, McpServer> };
}

type RestoreSource = Pick<McpRevision, 'tenantId' | 'agentId' | 'revisionId'>;
type RestoreStatus = Exclude<McpRevision['status'], 'draft'>;
export type RestoreResult =
  | { kind: 'revision'; revisionId: string; status: RestoreStatus }
  | { kind: 'unavailable'; copyCreated: boolean };

const uuidV4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const memoryKeys = new Map<string, string>();

async function restoreKey(path: string, csrfToken: string): Promise<string> {
  // Persist only the idempotency key, with the admin session fingerprint as its namespace.
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(csrfToken));
  const session = [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('');
  const slot = `vela:restore:${session}:${path}`;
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

export async function restoreMcpRevision(source: RestoreSource): Promise<RestoreResult> {
  const csrfToken = getCSRFToken('admin');
  if (!csrfToken) throw new ApiError(401, 'Admin session required');

  const { tenantId, agentId, revisionId } = source;
  const revisionsPath = `/admin/v1/tenants/${encodeURIComponent(tenantId)}/agents/${encodeURIComponent(agentId)}/config-revisions`;
  const path = `${revisionsPath}/${encodeURIComponent(revisionId)}/restore`;
  const key = await restoreKey(path, csrfToken);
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
  return { kind: 'revision', revisionId: revision.revisionId, status };
}
