import { ApiError, createIdempotencyKey } from '../api/client.ts';
import type {
  PendingInput,
  PendingInputKind,
  PendingInputLastRejection,
  RequestInputKind,
  RuntimeCapabilities,
  SubmitRequestInputBody,
  SubmitRequestInputResponse,
} from '../api/types.ts';

/**
 * Pending-input decision helpers (pure functions, adapted from Console).
 * Mirrors docs/api-contract.md `POST /v1/requests/:id/input` semantics:
 * - approve: `{}` or `{arguments: object}`
 * - reject: `{reason?: string}`
 * - message: `{text: string, mode?: "steer"|"followUp"|"reject"}`
 */

export interface PendingInputKindMeta {
  label: string;
  variant: 'default' | 'secondary' | 'outline' | 'destructive';
  tone?: 'warning';
}

const KIND_META: Record<string, PendingInputKindMeta> = {
  tool_approval: { label: '工具审批', variant: 'outline', tone: 'warning' },
  clarification: { label: '需要澄清', variant: 'secondary' },
  subagent_call: { label: '子 Agent 调用', variant: 'outline' },
  event: { label: '等待事件', variant: 'outline' },
  custom: { label: '自定义输入', variant: 'outline' },
};

export function pendingInputKindMeta(kind: PendingInputKind | string | undefined): PendingInputKindMeta {
  const value = typeof kind === 'string' && kind !== '' ? kind : 'custom';
  return KIND_META[value] ?? { label: value, variant: 'outline' };
}

/** Input actions Studio is allowed to offer for a pending kind. */
export function pendingInputAvailableActions(kind: PendingInputKind | string | undefined): RequestInputKind[] {
  switch (kind) {
    case 'tool_approval':
      return ['approve', 'reject'];
    case 'clarification':
      return ['message'];
    default:
      return [];
  }
}

export function isActionablePendingKind(kind: PendingInputKind | string | undefined): boolean {
  return pendingInputAvailableActions(kind).length > 0;
}

export type PendingInputCardMode = 'actions' | 'read-only';

/**
 * Only `features.approvals === "live+decisions"` enables decision controls;
 * missing/failed capabilities and `"live"` (live visibility only) fail closed.
 */
export function pendingInputCardMode(
  kind: PendingInputKind | string | undefined,
  decisionsEnabled: boolean,
): PendingInputCardMode {
  return decisionsEnabled && isActionablePendingKind(kind) ? 'actions' : 'read-only';
}

export function pendingInputReadOnlyHint(
  kind: PendingInputKind | string | undefined,
  decisionsEnabled: boolean,
): string {
  if (kind === 'tool_approval' || kind === 'clarification') {
    if (!decisionsEnabled) {
      return '当前运行时未开启决策操作（需要 features.approvals = "live+decisions"），该待处理项仅作只读展示。';
    }
  }
  switch (kind) {
    case 'subagent_call':
      return '子 Agent 调用由控制面在子请求完成后自动解决，仅作只读展示。';
    case 'event':
      return '事件等待由事件源或超时自动解决，仅作只读展示。';
    default:
      return '该待处理输入类型不提供操作，仅作只读展示。';
  }
}

export function isApprovalsDecisionsEnabled(
  capabilities: RuntimeCapabilities | null | undefined,
): boolean {
  return capabilities?.features?.approvals === 'live+decisions';
}

export interface PendingInputsCapabilityIdentitySource {
  requestId?: string;
  agentId?: string;
  aggregateId?: string;
}

/** Identity that can change which pinned runtime capabilities apply to a pending-input block. */
export function pendingInputsCapabilityIdentity(
  block: PendingInputsCapabilityIdentitySource,
): string {
  return [block.requestId ?? '', block.agentId ?? '', block.aggregateId ?? ''].join('|');
}

export interface CapabilityLoadToken {
  key: string;
  seq: number;
}

export interface CapabilityLoadGuard {
  /** Start a new capability lookup for `key`; only the returned token may apply its result. */
  next(key: string): CapabilityLoadToken;
  /** True only for the latest lookup token. */
  isCurrent(token: CapabilityLoadToken): boolean;
  /** Invalidate any in-flight lookup (unmount/identity change). */
  invalidate(): void;
}

/** Guards async capability lookups against stale/out-of-order responses. */
export function createCapabilityLoadGuard(): CapabilityLoadGuard {
  let seq = 0;
  let activeKey = '';
  let activeSeq = 0;
  return {
    next(key) {
      seq += 1;
      activeKey = key;
      activeSeq = seq;
      return { key, seq };
    },
    isCurrent(token) {
      return token.seq === activeSeq && token.key === activeKey;
    },
    invalidate() {
      seq += 1;
      activeKey = '';
      activeSeq = seq;
    },
  };
}

export function shouldShowWaitingIndicator(
  request: { waiting?: boolean; pendingInputs?: PendingInput[] } | null | undefined,
): boolean {
  if (!request) return false;
  if (request.waiting === true) return true;
  return Array.isArray(request.pendingInputs) && request.pendingInputs.length > 0;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function safeJsonText(value: unknown): string {
  if (value === undefined) return '';
  try {
    const text = JSON.stringify(value, null, 2);
    return text === undefined ? String(value) : text;
  } catch {
    return String(value);
  }
}

export function boundedJsonText(
  value: unknown,
  maxChars = 4096,
): { text: string; truncated: boolean } {
  const text = safeJsonText(value);
  if (text.length <= maxChars) return { text, truncated: false };
  return { text: `${text.slice(0, maxChars)}…`, truncated: true };
}

export function argumentsEditorText(value: unknown): string {
  return safeJsonText(isPlainRecord(value) ? value : {});
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((entry) => canonicalJson(entry)).join(',')}]`;
  }
  if (isPlainRecord(value)) {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`)
      .join(',')}}`;
  }
  const encoded = JSON.stringify(value);
  return encoded === undefined ? 'null' : encoded;
}

export type ParsedToolArguments =
  | { ok: true; changed: boolean; arguments?: Record<string, unknown> }
  | { ok: false; error: string };

/**
 * Validate the "approve with modified arguments" textarea. The editor must
 * hold a JSON object; unchanged JSON (key order/whitespace-insensitive) is
 * treated as an ordinary approve with no arguments payload.
 */
export function parseToolArgumentsEditor(text: string, original: unknown): ParsedToolArguments {
  const trimmed = text.trim();
  if (!trimmed) {
    return { ok: false, error: '参数不能为空，必须是 JSON 对象' };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    return { ok: false, error: `参数不是合法 JSON：${detail}` };
  }
  if (!isPlainRecord(parsed)) {
    return { ok: false, error: '参数必须是 JSON 对象（不能是数组、字符串或 null）' };
  }
  const originalObject = isPlainRecord(original) ? original : {};
  const changed = canonicalJson(parsed) !== canonicalJson(originalObject);
  if (!changed) return { ok: true, changed: false };
  return { ok: true, changed: true, arguments: parsed };
}

export interface ToolApprovalEditorState {
  parsed: ParsedToolArguments;
  modified: boolean;
  approveLabel: string;
  modifiedHint: string | null;
}

export function toolApprovalEditorState(
  editorText: string,
  original: unknown,
): ToolApprovalEditorState {
  const parsed = parseToolArgumentsEditor(editorText, original);
  const modified = parsed.ok && parsed.changed;
  return {
    parsed,
    modified,
    approveLabel: modified ? '批准并应用修改' : '批准',
    modifiedHint: modified
      ? '参数已修改：点击“批准并应用修改”将提交修改后的参数。'
      : null,
  };
}

export interface PendingInputAction {
  input: PendingInput;
  target: string;
  kind: RequestInputKind;
  payload: Record<string, unknown>;
}

export type ActionBuildResult =
  | { ok: true; action: PendingInputAction }
  | { ok: false; error: string };

export function buildToolApproveAction(input: PendingInput, editorText: string): ActionBuildResult {
  const parsed = parseToolArgumentsEditor(editorText, input.arguments);
  if (!parsed.ok) return parsed;
  const payload = parsed.changed && parsed.arguments ? { arguments: parsed.arguments } : {};
  return {
    ok: true,
    action: { input, target: input.id, kind: 'approve', payload },
  };
}

export function buildToolRejectAction(input: PendingInput, reason = ''): PendingInputAction {
  const trimmed = reason.trim();
  return {
    input,
    target: input.id,
    kind: 'reject',
    payload: trimmed ? { reason: trimmed } : {},
  };
}

export function buildClarificationMessageAction(input: PendingInput, text: string): ActionBuildResult {
  const trimmed = text.trim();
  if (!trimmed) {
    return { ok: false, error: '请输入澄清回复内容（不能为空）' };
  }
  return {
    ok: true,
    action: { input, target: input.id, kind: 'message', payload: { text: trimmed } },
  };
}

export function pendingInputActionSignature(
  action: Pick<PendingInputAction, 'target' | 'kind' | 'payload'>,
): string {
  return canonicalJson({
    target: action.target,
    kind: action.kind,
    payload: action.payload,
  });
}

export interface IdempotencyKeyState {
  signature: string;
  key: string;
}

/** Reuse the same key for a retry of the identical action payload; rotate otherwise. */
export function nextIdempotencyKeyState(
  previous: IdempotencyKeyState | null,
  signature: string,
  generate: () => string = createIdempotencyKey,
): IdempotencyKeyState {
  if (previous && previous.signature === signature) return previous;
  return { signature, key: generate() };
}

export function describeInputActionError(error: unknown): string {
  if (error instanceof ApiError) {
    const message = error.message || `HTTP ${error.status}`;
    switch (error.status) {
      case 0:
        return `网络错误：${message}`;
      case 400:
        return `输入无效（400）：${message}`;
      case 403:
        return `无权提交该输入（403）：${message}`;
      case 404:
        return `待处理项或请求不存在（404）：${message}。已刷新请求详情。`;
      case 409:
        return `操作冲突（409）：${message}。待处理项可能已被解决或已过期，已刷新请求详情。`;
      case 413:
        return `提交内容过大（413）：${message}`;
      default:
        return `提交失败（${error.status}）：${message}`;
    }
  }
  const message = error instanceof Error ? error.message : String(error);
  return `提交失败：${message}`;
}

export function describeInputSuccess(response: SubmitRequestInputResponse): string {
  if (response.delivery === 'queued') {
    return '决策已排队（delivery: queued），Actor 唤醒后投递；若运行时拒绝会在卡片中显示原因。';
  }
  const inputId = response.inputId ? `（inputId: ${response.inputId}）` : '';
  return `输入已提交${inputId}。`;
}

export interface PendingInputActionOutcome {
  ok: boolean;
  queued: boolean;
  conflict: boolean;
  error?: string;
  notice?: string;
  shouldRefresh: boolean;
  refreshed: boolean;
  keyState: IdempotencyKeyState | null;
  response?: SubmitRequestInputResponse;
}

export interface SubmitPendingInputActionOptions {
  action: PendingInputAction;
  keyState: IdempotencyKeyState | null;
  submit: (body: SubmitRequestInputBody) => Promise<SubmitRequestInputResponse>;
  refresh?: () => Promise<void> | void;
  generateKey?: () => string;
}

async function tryRefresh(refresh: (() => Promise<void> | void) | undefined): Promise<boolean> {
  if (!refresh) return false;
  try {
    await refresh();
    return true;
  } catch {
    return false;
  }
}

/**
 * Run one pending-input submission with action-scoped idempotency key reuse.
 * Refreshes the request on success and on 409/404 (resolved/expired/conflict);
 * non-idempotent failures keep the key so the same action can be retried.
 */
export async function submitPendingInputAction(
  options: SubmitPendingInputActionOptions,
): Promise<PendingInputActionOutcome> {
  const signature = pendingInputActionSignature(options.action);
  const keyState = nextIdempotencyKeyState(
    options.keyState,
    signature,
    options.generateKey,
  );
  const body: SubmitRequestInputBody = {
    idempotencyKey: keyState.key,
    target: options.action.target,
    kind: options.action.kind,
    payload: options.action.payload,
  };
  try {
    const response = await options.submit(body);
    const refreshed = await tryRefresh(options.refresh);
    return {
      ok: true,
      queued: response.delivery === 'queued',
      conflict: false,
      notice: describeInputSuccess(response),
      shouldRefresh: true,
      refreshed,
      keyState: null,
      response,
    };
  } catch (error) {
    const status = error instanceof ApiError ? error.status : undefined;
    const conflict = status === 409;
    const shouldRefresh = status === 409 || status === 404;
    const refreshed = shouldRefresh ? await tryRefresh(options.refresh) : false;
    return {
      ok: false,
      queued: false,
      conflict,
      error: describeInputActionError(error),
      shouldRefresh,
      refreshed,
      keyState: shouldRefresh ? null : keyState,
    };
  }
}

export function formatLastRejection(value: PendingInputLastRejection | null | undefined): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string') {
    const trimmed = value.trim();
    return trimmed || null;
  }
  if (isPlainRecord(value)) {
    const pick = (key: string): string => {
      const candidate = value[key];
      return typeof candidate === 'string' ? candidate.trim() : '';
    };
    const message = pick('message') || pick('reason') || pick('error');
    const code = pick('code');
    if (message && code) return `${code}: ${message}`;
    if (message) return message;
    if (code) return code;
    const text = safeJsonText(value);
    return text && text !== '{}' ? text : null;
  }
  const text = String(value).trim();
  return text || null;
}

export interface PendingDeadlineInfo {
  iso: string;
  timestamp: string;
  countdown: string;
  expired: boolean;
}

function timestampMs(value: string | number | null | undefined): number | null {
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null;
  }
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  if (/^\d+$/.test(trimmed)) {
    const numeric = Number(trimmed);
    return Number.isFinite(numeric) ? numeric : null;
  }
  const parsed = Date.parse(trimmed);
  return Number.isNaN(parsed) ? null : parsed;
}

export function formatDeadlineCountdown(deadlineMs: number, now = Date.now()): string {
  const diff = deadlineMs - now;
  if (diff <= 0) return '已过期';
  const totalSeconds = Math.ceil(diff / 1000);
  if (totalSeconds < 60) return `剩余 ${totalSeconds} 秒`;
  const totalMinutes = Math.floor(totalSeconds / 60);
  if (totalMinutes < 60) return `剩余 ${totalMinutes} 分钟`;
  const totalHours = Math.floor(totalMinutes / 60);
  if (totalHours < 24) {
    const minutes = totalMinutes % 60;
    return minutes > 0 ? `剩余 ${totalHours} 小时 ${minutes} 分钟` : `剩余 ${totalHours} 小时`;
  }
  const days = Math.floor(totalHours / 24);
  const hours = totalHours % 24;
  return hours > 0 ? `剩余 ${days} 天 ${hours} 小时` : `剩余 ${days} 天`;
}

export function pendingDeadlineInfo(
  input: Pick<PendingInput, 'deadlineAt' | 'expiresAt'>,
  now = Date.now(),
): PendingDeadlineInfo | null {
  const deadlineMs = timestampMs(input.deadlineAt) ?? timestampMs(input.expiresAt);
  if (deadlineMs === null) return null;
  const iso = new Date(deadlineMs).toISOString();
  return {
    iso,
    timestamp: iso,
    countdown: formatDeadlineCountdown(deadlineMs, now),
    expired: deadlineMs <= now,
  };
}
