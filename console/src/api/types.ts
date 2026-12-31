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

/** Tenant-scoped artifact metadata (docs/artifacts.md §1). */
export interface Artifact {
  id: string;
  tenantId: string;
  name?: string;
  mediaType?: string;
  size?: number;
  digest?: string;
  /** Stable opaque `vela-artifact://` reference; not directly fetchable. */
  uri: string;
  state: string;
  source: string;
  requestId?: string;
  expiresAt?: string;
  createdAt: string;
  updatedAt: string;
  uploadExpiresAt: string;
  uploadedAt?: string;
  deletedAt?: string;
}

/** Runtime Protocol v2 §7.2 artifact reference. */
export interface ArtifactRef {
  uri: string;
  mediaType?: string;
  name?: string;
  size?: number;
  digest?: string;
}

/** One `{artifact, ref}` item in a request's `producedArtifacts` list. */
export interface ProducedArtifact {
  artifact: Artifact;
  ref: ArtifactRef;
}

/** `GET /v1/artifacts/:id/download-url` response. */
export interface ArtifactDownloadIntentResponse {
  artifact: Artifact;
  ref: ArtifactRef;
  download: {
    /** Control-plane-origin-relative presigned path, e.g. `/v1/artifacts/download/<token>`. */
    url: string;
    method: string;
    expiresAt: string;
  };
}

/** Known pendingInputs kinds; unknown values from newer runtimes degrade to read-only. */
export type PendingInputKind =
  | 'tool_approval'
  | 'tool_recovery'
  | 'clarification'
  | 'budget'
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

export interface RunBudgetLimit {
  readonly maxTokens?: number;
  readonly maxCostNanoUsd?: number;
}

export interface RunBudgetCharge {
  readonly tokens?: number;
  readonly costNanoUsd?: number;
}

/** Optional budget projection shared by GET detail and SSE `request` frames. */
export interface RunBudgetSnapshot {
  readonly limit: RunBudgetLimit;
  readonly charged: RunBudgetCharge;
  readonly costCoverageIncomplete?: boolean;
}

/** Display arguments for an open `kind: "budget"` wait. Minima are absolute limits. */
export interface RunBudgetWait {
  readonly dimensions: readonly (keyof RunBudgetCharge)[];
  readonly limit: RunBudgetLimit;
  readonly ceiling: RunBudgetLimit;
  readonly minimum: RunBudgetLimit;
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
  /** Additive: true while the request has at least one open wait (status stays admitted). */
  waiting?: boolean;
  /** Additive: open submission_input waits; detail/SSE only (list responses carry `waiting`). */
  pendingInputs?: PendingInput[];
  runBudget?: RunBudgetSnapshot;
  /** Additive: parent request for a request spawned by a `subagent_call` wait. */
  parentRequestId?: string | null;
  /** Own observed input plus output tokens, when available in child listings. */
  tokensUsed?: number;
  /** Additive (D3c/D3d): imported outputs in runtime publication order; detail/terminal SSE only. */
  producedArtifacts?: ProducedArtifact[];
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
  /** Wait id echoed by the control plane (newer responses also expose `inputId`). */
  waitId?: string;
  accepted?: boolean;
  delivery?: 'queued' | 'delivered' | string;
  createdSubmissionId?: number;
  /** Additive convenience when the control plane includes the refreshed request. */
  request?: Request;
}

/** Static runtime `/capabilities` subset used by capability-gated Console actions. */
export interface RuntimeCapabilities {
  protocolVersion?: string;
  harness?: string;
  features?: {
    cancel?: boolean | 'cooperative' | 'abort' | string;
    approvals?: boolean | 'live' | 'live+decisions' | string;
    runBudget?: false | 'fail' | 'fail+pending';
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
  parentRequestId?: string;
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

/** Effective quota values; 0 disables that dimension. */
export interface TenantQuotaLimits {
  maxConcurrent: number;
  rpm: number;
  dailyTokens: number;
}

/** Per-tenant overrides; null means "use the global default". */
export interface TenantQuotaOverrides {
  maxConcurrent: number | null;
  rpm: number | null;
  dailyTokens: number | null;
}

/** Point-in-time usage snapshot (dailyTokens is for the UTC day in `day`). */
export interface TenantQuotaUsage {
  concurrent: number;
  rpm: number;
  dailyTokens: number;
  day: string;
}

export interface TenantQuotaResponse {
  effective: TenantQuotaLimits;
  overrides: TenantQuotaOverrides;
  usage: TenantQuotaUsage;
}

/** Partial override update; omitted fields stay unchanged and null resets one. */
export interface TenantQuotaPatch {
  maxConcurrent?: number | null;
  rpm?: number | null;
  dailyTokens?: number | null;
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


export type CallbackDeliveryStatus = 'pending' | 'delivering' | 'delivered' | 'dead';
export type CallbackDeliveryEvent =
  | 'request.completed'
  | 'request.failed'
  | 'request.waiting';

/** Safe callback delivery record (docs/callbacks.md §6.3); never includes payload. */
export interface CallbackDelivery {
  id: string;
  endpointId: string | null;
  requestId: string;
  event: CallbackDeliveryEvent;
  status: CallbackDeliveryStatus;
  attempts: number;
  lastError: string | null;
  lastStatusCode: number | null;
  createdAt: string;
  deliveredAt: string | null;
  deadAt: string | null;
}

export interface CallbackDeliveryListQuery {
  status?: CallbackDeliveryStatus | '';
  event?: CallbackDeliveryEvent | '';
  requestId?: string;
  endpointId?: string;
  limit?: number;
  cursor?: string;
}

export interface CallbackDeliveryListResponse {
  items: CallbackDelivery[];
  nextCursor: string | null;
}

export interface CallbackDeliveryResponse {
  delivery: CallbackDelivery;
}

export const CALLBACK_DELIVERY_STATUSES: CallbackDeliveryStatus[] = [
  'pending',
  'delivering',
  'delivered',
  'dead',
];

export const CALLBACK_DELIVERY_EVENTS: CallbackDeliveryEvent[] = [
  'request.completed',
  'request.failed',
  'request.waiting',
];
