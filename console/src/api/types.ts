export type RequestStatus = 'queued' | 'admitted' | 'completed' | 'failed';

export type IsolationPolicy = 'shared' | 'dedicated';

export interface Agent {
  id: string;
  tenantId: string;
  name: string;
  enabled: boolean;
  isDefault: boolean;
  /** Missing/unknown values are treated as `shared` by the UI. */
  isolationPolicy?: IsolationPolicy;
  createdAt: string;
}

export type AggregateBindingState =
  | 'provisioning'
  | 'active'
  | 'suspended'
  | 'deleting'
  | 'failed'
  | 'retired';

/** Dedicated actor binding for one aggregate of a dedicated Agent. */
export interface AggregateBinding {
  tenantId: string;
  agentId: string;
  aggregateId: string;
  state: AggregateBindingState;
  actorName: string;
  /** Dedicated actor generation, starting at 1. */
  generation?: number;
  actorUid?: string;
  bindingId?: string;
  harnessId?: string;
  lastActivityAt?: string;
  lastError?: string;
  createdAt: string;
  updatedAt: string;
}

export interface AggregateBindingListResponse {
  aggregateBindings: AggregateBinding[];
}

export interface AggregateBindingActionResponse {
  aggregateBinding: AggregateBinding;
}

export interface AgentBinding {
  id: string;
  tenantId: string;
  agentId: string;
  aggregateId?: string;
  clusterId: string;
  atespace: string;
  actorName: string;
  actorUid: string;
  harnessId: string;
  credentialRef: string;
}

export interface RegisterAgentInput {
  name: string;
  clusterId?: string;
  atespace?: string;
  actorName?: string;
  credentialRef?: string;
  isDefault?: boolean;
  isolationPolicy?: IsolationPolicy;
}

export interface RegisterAgentResponse {
  agent: Agent;
  binding: AgentBinding;
}

export interface AgentListResponse {
  agents: Agent[];
}

export interface AgentResponse {
  agent: Agent;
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

/** Control-plane Request object (docs/api-contract.md §2). */
export interface Request {
  id: string;
  tenantId: string;
  agentId: string;
  harnessId: string;
  requestId: string;
  aggregateId: string;
  promptHash: string;
  promptPreview: string;
  promptTruncated: boolean;
  /** Present only in GET /v1/requests/:id. */
  prompt?: string;
  status: RequestStatus;
  actorSubmissionId?: number;
  answer?: Answer;
  failure?: Failure;
  /** Raw Actor JSON, diagnostics only. Never parsed by the UI. */
  result?: unknown;
  lastError?: string;
  createdAt: string;
  updatedAt: string;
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

export interface RequestResponse {
  request: Request;
}

/** Runtime Protocol v2 neutral cancel outcome. */
export type CancelState = 'aborted' | 'already_placed' | 'settled';

/** `POST /v1/requests/:id/cancel` response: current request plus cancel state. */
export interface CancelRequestResponse {
  request: Request;
  cancel: {
    state: CancelState;
  };
}

/** Static runtime `/capabilities` subset used by capability-gated Console actions. */
export interface RuntimeCapabilities {
  protocolVersion?: string;
  harness?: string;
  features?: {
    cancel?: boolean | 'cooperative' | 'abort' | string;
    [key: string]: unknown;
  };
}

/** `GET /v1/requests/:id/capabilities` response. */
export interface RequestCapabilitiesResponse {
  capabilities: RuntimeCapabilities;
}

/**
 * Tool-call history (Runtime Protocol v1), returned by
 * `GET /v1/requests/:id/tools`. The control plane only owns request lookup,
 * auth and `limit` validation; records and `nextCursor` are forwarded verbatim.
 *
 * These records are a **historical, persisted view**: unlike the live
 * `ProgressTool` snapshot from the SSE stream, they survive a page refresh and
 * are served by the Actor's tool-history endpoint. The two are complementary
 * (live progress vs. durable history) and must not be de-duplicated against
 * each other.
 *
 * Optional fields mark optional runtime capabilities: a harness that does not
 * expose a given field simply omits it (`isError`, `error`, `truncated`, ...).
 * Complex payloads (`arguments` / `output` / `details` / ...) are opaque JSON
 * owned by the runtime and are never parsed by the UI beyond pretty-printing
 * and best-effort text extraction.
 */
export interface ToolCallRecord {
  callId: string;
  name: string;
  /** `model` (direct tool call) or `nested` (sub-call spawned by a tool). */
  kind?: string;
  /** Set for `nested` calls; `null`/absent for top-level calls. */
  parentCallId?: string | null;
  /**
   * Runtime-owned lifecycle value. Known values include `pending`, `running`,
   * `done`, `error`, `blocked`, `interrupted`, `aborted`, `unavailable`; new
   * values must degrade gracefully (outline badge) rather than break the UI.
   */
  status: string;
  isError?: boolean;
  error?: string | null;
  /** Opaque JSON: tool input arguments. */
  arguments?: unknown;
  /** Opaque JSON: typically an array of `{type, ...}` output parts. */
  output?: unknown;
  /** Opaque JSON: runtime-specific details (e.g. `exitCode`). */
  details?: unknown;
  structuredOutput?: unknown;
  diagnostics?: unknown;
  usage?: unknown;
  startedAt?: number;
  endedAt?: number;
  durationMs?: number;
  /** Present-and-true only when the runtime truncated the output. */
  truncated?: boolean;
  /** Size of the original output before truncation, when known. */
  originalBytes?: number;
  /** Adapter identity; diagnostics only, never interpreted by the UI. */
  adapter?: unknown;
}

/** One page of tool-call history. `nextCursor` is opaque to the console. */
export interface ToolCallPage {
  tools: ToolCallRecord[];
  nextCursor: string | null;
}

/** Query for `GET /v1/requests/:id/tools` (limit default 50, range 1..200). */
export interface ToolCallListQuery {
  limit?: number;
  cursor?: string;
}

export interface RequestListResponse {
  items: Request[];
  nextCursor: string | null;
}

export interface SubmitRequestInput {
  prompt: string;
  aggregateId?: string;
  requestId?: string;
}

export interface SubmitRequestResponse {
  request: Request;
  created: boolean;
}

export interface RequestListQuery {
  agentId?: string;
  status?: RequestStatus | '';
  aggregateId?: string;
  limit?: number;
  cursor?: string;
}

export interface Tenant {
  id: string;
  createdAt: string;
}

export interface TenantsResponse {
  tenants: Tenant[];
}

export interface APIKey {
  id: string;
  tenantId: string;
  createdAt: string;
  revokedAt?: string | null;
}

export interface APIKeysResponse {
  keys: APIKey[];
}

export interface IssueKeyResponse {
  id: string;
  tenantId: string;
  key: string;
}

export interface CreateTenantResponse {
  id: string;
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

export const TERMINAL_STATUSES: RequestStatus[] = ['completed', 'failed'];

export function isTerminalStatus(status: string | undefined): boolean {
  return status === 'completed' || status === 'failed';
}

export const AGGREGATE_ID_PATTERN = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/;

export function isValidAggregateId(value: string): boolean {
  return AGGREGATE_ID_PATTERN.test(value);
}
