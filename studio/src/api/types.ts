/**
 * Vela control-plane 类型（docs/api-contract.md v2 的子集，Vela Studio 用到的部分）。
 */

export type RequestStatus = 'queued' | 'admitted' | 'completed' | 'failed';

export interface VelaAgent {
  id: string;
  tenantId: string;
  name: string;
  enabled: boolean;
  isDefault: boolean;
  isolationPolicy?: 'shared' | 'dedicated';
  createdAt: string;
}

export interface AgentListResponse {
  agents: VelaAgent[];
}

export interface Answer {
  text: string;
  provider?: string;
  model?: string;
}

export type FailureKind = 'unanswered' | 'unknown_submission' | 'actor_failed';

export interface Failure {
  kind: FailureKind;
  reason?: string;
}

/** Tenant-scoped artifact metadata (docs/artifacts.md §1). */
export interface Artifact {
  id: string;
  name?: string;
  mediaType?: string;
  size?: number;
  uri: string;
  state: string;
  expiresAt?: string;
  [key: string]: unknown;
}

/** One `{artifact, ref}` item in a request's `producedArtifacts` list. */
export interface ProducedArtifact {
  artifact: Artifact;
  ref: { uri: string; name?: string; [key: string]: unknown };
}

export interface VelaRequest {
  id: string;
  tenantId: string;
  agentId: string;
  harnessId: string;
  requestId: string;
  aggregateId: string;
  promptHash: string;
  promptPreview: string;
  promptTruncated: boolean;
  /** 仅 GET /v1/requests/:id 返回 */
  prompt?: string;
  status: RequestStatus;
  actorSubmissionId?: number;
  answer?: Answer;
  failure?: Failure;
  result?: unknown;
  lastError?: string;
  /** Imported Agent outputs in publication order; present on terminal request detail/SSE. */
  producedArtifacts?: ProducedArtifact[];
  createdAt: string;
  updatedAt: string;
}

export interface RequestResponse {
  request: VelaRequest;
}

export interface RequestListResponse {
  items: VelaRequest[];
  nextCursor: string | null;
}

export interface TenantQuotaResponse {
  effective: { maxConcurrent: number; rpm: number; dailyTokens: number };
  usage: { concurrent: number; rpm: number; dailyTokens: number; day: string };
}

export interface SubmitRequestInput {
  prompt: string;
  aggregateId?: string;
  requestId?: string;
}

export interface SubmitRequestResponse {
  request: VelaRequest;
  created: boolean;
}

export interface RequestListQuery {
  agentId?: string;
  status?: RequestStatus | '';
  aggregateId?: string;
  limit?: number;
  cursor?: string;
}

export interface ProgressTool {
  callId: string;
  name: string;
  status: 'pending' | 'running' | 'sleeping' | 'waiting' | 'done' | string;
  output?: string;
  droppedBytes?: number;
  droppedLines?: number;
  elapsedMs?: number;
}

export interface ProgressSnapshot {
  seq: number;
  submissionId: number;
  state: 'running' | 'waiting' | string;
  thinking: string;
  text: string;
  tools: ProgressTool[];
  updatedAt: string;
}

export interface TenantSession {
  tenantId: string;
  csrfToken: string;
  expiresAt: string;
}

export interface AdminSession {
  csrfToken: string;
  expiresAt: string;
}

export interface SessionStatusResponse {
  authentication?: 'oidc';
  loginUrl?: string;
  user?: { displayName: string; email?: string } | null;
  tenant: TenantSession | null;
  admin: AdminSession | null;
}

export interface TenantLoginResponse extends TenantSession {
  kind: 'tenant';
}

export interface AdminLoginResponse extends AdminSession {
  kind: 'admin';
}

export type LogoutScope = 'tenant' | 'admin' | 'all';

export const REQUEST_STATUSES: RequestStatus[] = ['queued', 'admitted', 'completed', 'failed'];

export function isTerminalStatus(status: string | undefined): boolean {
  return status === 'completed' || status === 'failed';
}

/** DNS-1123 label：aggregateId 的合法格式 */
export const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

export function isValidAggregateId(value: string): boolean {
  return AGGREGATE_ID_PATTERN.test(value);
}
