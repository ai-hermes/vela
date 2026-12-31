import { ApiError, apiFetch } from '../api/client.js';

export interface AuditEventsQuery {
  cursor?: string;
  limit?: number;
}

type MetadataValue = string | number | boolean | null | string[];
type MetadataReader = (value: unknown) => MetadataValue | undefined;

const text = (value: unknown) => typeof value === 'string' && value !== '' ? value : undefined;
const count = (value: unknown) =>
  typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
const bool = (value: unknown) => typeof value === 'boolean' ? value : undefined;
const nullableText = (value: unknown) => value === null ? null : text(value);

function enumValue<const T extends string>(...allowed: T[]) {
  return (value: unknown) => allowed.find((option) => option === value);
}

const readActor = enumValue('admin', 'tenant', 'system', 'runtime');
const readOutcome = enumValue('success', 'failure', 'denied');
const readChangedField = enumValue('maxConcurrent', 'rpm', 'dailyTokens');

const tenantChange = { affectedRequests: count, changed: bool };
const aggregateChange = { agentId: text, aggregateId: text, affectedRequests: count };
const policyDecision = {
  requestId: text,
  policyDecisionId: text,
  decision: enumValue('allow', 'deny', 'pending'),
};

const metadataReaders = {
  'tenant.suspend': tenantChange,
  'tenant.resume': tenantChange,
  'aggregate.emergency_stop': {
    ...aggregateChange,
    action: enumValue('stop', 'retry', 'force_reset', 'orphan_cleanup'),
  },
  'aggregate.reset': { ...aggregateChange, action: enumValue('force_reset') },
  'tenant_quota.update': {
    changedFields: (value: unknown) => Array.isArray(value)
      ? value.map(readChangedField).filter((field) => field !== undefined)
      : undefined,
  },
  'config_revision.activate': { agentId: text, revisionId: text },
  'request.policy': policyDecision,
  'policy.decision.resolve': policyDecision,
  'tool.settled': {
    requestId: text,
    callId: text,
    name: enumValue('read', 'write', 'edit', 'bash', 'codemode', 'tool_search', 'echo'),
    endedAt: nullableText,
    status: enumValue('done', 'blocked', 'error', 'aborted', 'interrupted', 'unavailable'),
  },
  'tool.audit_gap': {
    requestId: text,
    reasonCode: enumValue('unsupported', 'source_lost', 'not_collected', 'source_changed', 'journal_gap', 'capacity_exhausted'),
  },
} satisfies Record<string, Record<string, MetadataReader>>;

type AuditEventType = keyof typeof metadataReaders;

export interface AuditEvent {
  id: string;
  occurredAt: string | null;
  eventType: AuditEventType;
  outcome: NonNullable<ReturnType<typeof readOutcome>>;
  actorType: NonNullable<ReturnType<typeof readActor>>;
  agentId?: string;
  requestId?: string;
  metadata: Record<string, MetadataValue>;
}

export interface AuditEventsPage {
  items: AuditEvent[];
  nextCursor: string | null;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isAuditEventType(value: unknown): value is AuditEventType {
  return typeof value === 'string' && Object.hasOwn(metadataReaders, value);
}

function projectAuditEvent(value: unknown): AuditEvent | undefined {
  if (!isRecord(value) || !isAuditEventType(value.event)) return;
  const { event: eventType, attrs } = value;
  const id = text(value.id);
  const actorType = readActor(value.actor);
  const outcome = readOutcome(value.result);
  if (!id || !actorType || !outcome) return;

  const metadata: AuditEvent['metadata'] = {};
  let agentId: string | undefined;
  let requestId: string | undefined;
  if (isRecord(attrs)) {
    for (const [key, read] of Object.entries(metadataReaders[eventType])) {
      const safeValue = read(attrs[key]);
      if (safeValue === undefined) continue;
      if (key === 'agentId') agentId = text(safeValue);
      else if (key === 'requestId') requestId = text(safeValue);
      else metadata[key] = safeValue;
    }
  }

  return { id, occurredAt: text(value.occurredAt) ?? null, eventType, outcome, actorType, agentId, requestId, metadata };
}

export async function listAuditEvents(
  { cursor, limit }: AuditEventsQuery = {},
  signal?: AbortSignal,
): Promise<AuditEventsPage> {
  const response = await apiFetch<unknown>('/v1/audit-events', {
    auth: 'tenant',
    query: { cursor, limit },
    signal,
  });
  if (!isRecord(response) || !Array.isArray(response.items)) {
    throw new Error('Invalid audit events response');
  }
  return {
    items: response.items.map(projectAuditEvent).filter((item) => item !== undefined),
    nextCursor: text(response.nextCursor) ?? null,
  };
}

export function describeAuditEventsError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) return '租户会话已失效，请重新登录。';
    if (error.status === 403) return '当前租户会话没有查看审计事件的权限。';
    if (error.status === 503 && error.message === 'audit events are disabled') {
      return '持久审计未启用。';
    }
    if (error.status === 503) return '审计事件暂不可用，请稍后重试。';
    if (error.status === 400 && error.message === 'invalid cursor') {
      return '分页游标已失效，请返回第一页。';
    }
  }
  return '加载审计事件失败，请重试。';
}
