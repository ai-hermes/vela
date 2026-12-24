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

/** Known pendingInputs kinds; unknown values from newer runtimes degrade to read-only. */
export type PendingInputKind =
  | 'tool_approval'
  | 'clarification'
  | 'subagent_call'
  | 'event'
  | 'custom'
  | (string & {});

/**
 * Reason a queued wait decision was later rejected by the runtime. The control
 * plane may expose either a plain message string or a structured object; the
 * UI renders both defensively.
 */
export type PendingInputLastRejection =
  | string
  | {
      message?: string;
      reason?: string;
      error?: string;
      code?: string;
      [key: string]: unknown;
    };

/**
 * One open control-plane wait displayed as a pending input card
 * (docs/control-plane-waits.md §7). Display fields mirror the runtime
 * `pendingInputs[]` element; `deadlineAt`, `lastRejection` and
 * `childRequestId` are control-plane additions.
 */
export interface PendingInput {
  id: string;
  kind: PendingInputKind;
  callId?: string | null;
  name?: string;
  arguments?: unknown;
  summary?: string | null;
  createdAt?: string | number | null;
  expiresAt?: string | number | null;
  /** Control-plane deadline (RFC 3339 timestamp). */
  deadlineAt?: string | null;
  lastRejection?: PendingInputLastRejection | null;
  /** Sub-request created for a `subagent_call` wait. */
  childRequestId?: string | null;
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
  /** Additive: true while the request has at least one open wait (status stays admitted). */
  waiting?: boolean;
  /** Additive: open submission_input waits; detail/SSE only (list responses carry `waiting`). */
  pendingInputs?: PendingInput[];
  /** Additive: parent request for a request spawned by a `subagent_call` wait. */
  parentRequestId?: string | null;
  callbackUrl?: string;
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

export interface SubmitRequestInput {
  prompt: string;
  aggregateId?: string;
  requestId?: string;
}

export interface SubmitRequestResponse {
  request: VelaRequest;
  created: boolean;
}

/** Runtime Protocol v2 neutral cancel outcome. */
export type CancelState = 'aborted' | 'already_placed' | 'settled';

/** `POST /v1/requests/:id/cancel` response: current request plus cancel state. */
export interface CancelRequestResponse {
  request: VelaRequest;
  cancel: {
    state: CancelState;
  };
}

/** Tenant input kinds accepted by `POST /v1/requests/:id/input` (result/error are internal). */
export type RequestInputKind = 'approve' | 'reject' | 'message';

/** Strict body for `POST /v1/requests/:id/input` (docs/runtime-protocol-v2.md §4.2). */
export interface SubmitRequestInputBody {
  idempotencyKey: string;
  target?: string;
  kind: RequestInputKind;
  payload: Record<string, unknown>;
}

/**
 * `POST /v1/requests/:id/input` response. `202` echoes the requestId and wait
 * (`inputId`) accepted by the control plane; `delivery:"queued"` means the
 * Actor was waking/unreachable and a later rejection appears as
 * `pendingInputs[].lastRejection`.
 */
export interface SubmitRequestInputResponse {
  requestId?: string;
  submissionId?: number;
  inputId?: string;
  waitId?: string;
  accepted?: boolean;
  delivery?: 'queued' | 'delivered' | string;
  createdSubmissionId?: number;
  request?: VelaRequest;
}

/** Static runtime `/capabilities` subset used by capability-gated Studio actions. */
export interface RuntimeCapabilities {
  protocolVersion?: string;
  harness?: string;
  features?: {
    cancel?: boolean | 'cooperative' | 'abort' | string;
    approvals?: boolean | 'live' | 'live+decisions' | string;
    toolCallHistory?: boolean | string | Record<string, unknown> | null;
    [key: string]: unknown;
  };
}

/** Runtime Protocol v1 `ToolCallRecord` as returned by `GET /v1/requests/:id/tools`. */
export interface ToolCallRecord {
  callId: string;
  name: string;
  kind?: 'model' | 'nested' | string;
  parentCallId?: string | null;
  status: string;
  isError?: boolean;
  error?: string | null;
  arguments?: Record<string, unknown>;
  output?: unknown;
  details?: Record<string, unknown> | null;
  structuredOutput?: unknown;
  diagnostics?: Array<{ severity?: string; message?: string; code?: string; [key: string]: unknown }>;
  usage?: Record<string, unknown> | null;
  startedAt?: number;
  endedAt?: number | null;
  durationMs?: number | null;
  truncated?: boolean;
  originalBytes?: number;
  adapter?: unknown;
  [key: string]: unknown;
}

/** `GET /v1/requests/:id/tools` response. */
export interface RequestToolsResponse {
  tools: ToolCallRecord[];
  nextCursor: string | null;
}

/** `GET /v1/requests/:id/capabilities` response. */
export interface RequestCapabilitiesResponse {
  capabilities: RuntimeCapabilities;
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
