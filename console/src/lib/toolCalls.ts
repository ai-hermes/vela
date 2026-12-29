import { ApiError } from '../api/client.ts';
import type { ToolCallRecord } from '../api/types.ts';

export type ToolBadgeVariant =
  | 'default'
  | 'secondary'
  | 'outline'
  | 'success'
  | 'warning'
  | 'destructive';

export interface ToolStatusMeta {
  label: string;
  variant: ToolBadgeVariant;
}

/**
 * Badge text/variant per Runtime Protocol v1 tool status. Unknown statuses
 * degrade to an outline badge with their raw label so a newer runtime never
 * breaks the console.
 */
const STATUS_META: Record<string, ToolStatusMeta> = {
  pending: { label: 'pending', variant: 'outline' },
  running: { label: 'running', variant: 'secondary' },
  sleeping: { label: 'sleeping', variant: 'outline' },
  waiting: { label: 'waiting', variant: 'warning' },
  done: { label: 'done', variant: 'success' },
  error: { label: 'error', variant: 'destructive' },
  blocked: { label: 'blocked', variant: 'warning' },
  interrupted: { label: 'interrupted', variant: 'warning' },
  aborted: { label: 'aborted', variant: 'outline' },
  unavailable: { label: 'unavailable', variant: 'outline' },
};

export function toolStatusMeta(status: string | undefined): ToolStatusMeta {
  if (!status) return { label: 'unknown', variant: 'outline' };
  return STATUS_META[status] ?? { label: status, variant: 'outline' };
}

export function toolKindMeta(kind: string | undefined): ToolStatusMeta {
  if (kind === 'nested') return { label: 'nested', variant: 'outline' };
  if (kind === 'model') return { label: 'model', variant: 'secondary' };
  return { label: kind || 'unknown', variant: 'outline' };
}

export interface ToolOutputSummary {
  /** Concatenated text parts (newline-joined, preserving embedded newlines). */
  text: string;
  /** Number of image-ish parts, rendered as a placeholder only. */
  images: number;
  /** Types of any other non-text parts we could not render. */
  otherParts: string[];
}

function joinTextParts(parts: string[]): string {
  let result = '';
  for (const part of parts) {
    if (!result) {
      result = part;
      continue;
    }
    if (result.endsWith('\n') || part.startsWith('\n')) result += part;
    else result += `\n${part}`;
  }
  return result;
}

/**
 * Best-effort extraction from the opaque runtime `output` value. Handles a
 * bare string, an array of `{type:'text', text}` parts, and unknown part
 * types (images get counted for a placeholder). Never throws.
 */
export function summarizeToolOutput(output: unknown): ToolOutputSummary {
  const textParts: string[] = [];
  const summary: ToolOutputSummary = { text: '', images: 0, otherParts: [] };

  const pushPart = (part: unknown): void => {
    if (typeof part === 'string') {
      textParts.push(part);
      return;
    }
    if (!part || typeof part !== 'object') {
      if (part !== null && part !== undefined) textParts.push(String(part));
      return;
    }
    const record = part as Record<string, unknown>;
    const type = typeof record.type === 'string' ? record.type : '';
    if (type === 'text') {
      if (typeof record.text === 'string') textParts.push(record.text);
      else if (record.text !== undefined) textParts.push(String(record.text));
      return;
    }
    if (type === 'image' || type === 'input_image' || type === 'output_image') {
      summary.images += 1;
      return;
    }
    if (type) {
      summary.otherParts.push(type);
      return;
    }
    if (typeof record.text === 'string') textParts.push(record.text);
  };

  if (Array.isArray(output)) {
    for (const part of output) pushPart(part);
  } else if (output !== undefined && output !== null) {
    pushPart(output);
  }

  summary.text = joinTextParts(textParts);
  return summary;
}

/** Pretty-print opaque JSON; falls back to `String(value)` when it is not JSON-safe. */
export function safeJsonPretty(value: unknown): string {
  if (value === undefined) return '';
  try {
    const text = JSON.stringify(value, null, 2);
    return text === undefined ? String(value) : text;
  } catch {
    return String(value);
  }
}

/** Truncation banner text for a record, or `null` when nothing was truncated. */
export function truncatedNotice(
  record: Pick<ToolCallRecord, 'truncated' | 'originalBytes'>,
): string | null {
  if (!record.truncated) return null;
  if (typeof record.originalBytes === 'number' && record.originalBytes >= 0) {
    return `输出已被运行时截断，仅展示前面的内容（原始大小约 ${record.originalBytes} 字节）。`;
  }
  return '输出已被运行时截断，仅展示前面的内容。';
}

export interface ToolDiagnostic {
  severity?: string;
  message?: string;
  code?: string;
}

export const SUBAGENT_REJECTION_CODES = [
  'forbidden', 'cycle', 'depth_exceeded', 'budget_exceeded', 'quota_exceeded',
] as const;

export type SubagentRejectionCode = (typeof SUBAGENT_REJECTION_CODES)[number];

export interface RejectedSubagentCall {
  callId: string;
  agent: string;
  code: SubagentRejectionCode;
  message: string;
}

const SUBAGENT_REJECTION_CODE_SET = new Set<string>(SUBAGENT_REJECTION_CODES);

function isSubagentRejectionCode(value: string): value is SubagentRejectionCode {
  return SUBAGENT_REJECTION_CODE_SET.has(value);
}

type CodeMessage = { code: SubagentRejectionCode; message: string };

function parseCodeMessage(value: unknown): CodeMessage | null {
  if (typeof value === 'string') {
    const text = value.trim();
    if (!text) return null;
    if (text.startsWith('{') || text.startsWith('[')) {
      try {
        return parseCodeMessage(JSON.parse(text) as unknown);
      } catch {
        // Not JSON; fall through to the `code: message` wire shape.
      }
    }
    const separator = text.indexOf(':');
    const rawCode = (separator >= 0 ? text.slice(0, separator) : text).trim();
    if (!isSubagentRejectionCode(rawCode)) return null;
    return { code: rawCode, message: separator >= 0 ? text.slice(separator + 1).trim() : '' };
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  const nested = record.error === undefined ? null : parseCodeMessage(record.error);
  if (nested) return nested;
  const rawCode = typeof record.code === 'string' ? record.code.trim() : '';
  if (!isSubagentRejectionCode(rawCode)) return null;
  return { code: rawCode, message: typeof record.message === 'string' ? record.message.trim() : '' };
}

/**
 * Recognize a `call_agent` failure that was rejected before a child request
 * existed. Runtime adapters emit the same control-plane error in three wire
 * shapes: pi-durable diagnostics, OpenAI Agents JSON output, and LangGraph
 * `code: message` text.
 */
export function extractRejectedSubagentCall(
  record: ToolCallRecord,
): RejectedSubagentCall | null {
  if (record.name !== 'call_agent') return null;
  if (record.isError !== true && record.status !== 'error') return null;

  const candidates: CodeMessage[] = [];
  for (const diagnostic of extractDiagnostics(record.diagnostics)) {
    const rawCode = typeof diagnostic.code === 'string' ? diagnostic.code.trim() : '';
    if (!isSubagentRejectionCode(rawCode)) continue;
    candidates.push({
      code: rawCode,
      message: typeof diagnostic.message === 'string' ? diagnostic.message.trim() : '',
    });
  }
  const fromError = parseCodeMessage(record.error);
  if (fromError) candidates.push(fromError);
  const fromOutput = parseCodeMessage(summarizeToolOutput(record.output).text);
  if (fromOutput) candidates.push(fromOutput);

  const primary = candidates[0];
  if (!primary) return null;
  const message =
    candidates.find((candidate) => candidate.code === primary.code && candidate.message)?.message ??
    primary.message;
  const rawAgent = record.arguments && typeof record.arguments === 'object' && !Array.isArray(record.arguments)
    ? (record.arguments as Record<string, unknown>).agent
    : undefined;
  const agent = typeof rawAgent === 'string' && rawAgent.trim() ? rawAgent.trim() : 'call_agent';
  return { callId: record.callId, agent, code: primary.code, message };
}

/** Extract unique pre-dispatch rejections from the parent's `/tools` records. */
export function extractRejectedSubagentCalls(
  records: readonly ToolCallRecord[],
): RejectedSubagentCall[] {
  const seen = new Set<string>();
  const rejected: RejectedSubagentCall[] = [];
  for (const record of records) {
    const item = extractRejectedSubagentCall(record);
    if (!item || seen.has(item.callId)) continue;
    seen.add(item.callId);
    rejected.push(item);
  }
  return rejected;
}

/** Extract `{severity,message,code}` diagnostics from the opaque runtime value. */
export function extractDiagnostics(value: unknown): ToolDiagnostic[] {
  if (!Array.isArray(value)) return [];
  const out: ToolDiagnostic[] = [];
  for (const item of value) {
    if (!item || typeof item !== 'object') continue;
    const record = item as Record<string, unknown>;
    const diagnostic: ToolDiagnostic = {};
    if (typeof record.severity === 'string') diagnostic.severity = record.severity;
    if (typeof record.message === 'string') diagnostic.message = record.message;
    if (typeof record.code === 'string') diagnostic.code = record.code;
    if (diagnostic.severity || diagnostic.message || diagnostic.code) out.push(diagnostic);
  }
  return out;
}

/** `details.fullOutputPath`, when present. It points at an Actor-local, volatile file. */
export function fullOutputPath(record: Pick<ToolCallRecord, 'details'>): string | null {
  const { details } = record;
  if (!details || typeof details !== 'object' || Array.isArray(details)) return null;
  const value = (details as Record<string, unknown>).fullOutputPath;
  return typeof value === 'string' && value ? value : null;
}

function definedEntries(record: ToolCallRecord): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(record)) {
    if (value !== undefined) out[key] = value;
  }
  return out;
}

/**
 * Append a page of records, de-duplicating by `callId`. First-seen order is
 * preserved; a later record for the same `callId` merges over the earlier one
 * (only defined fields win) rather than appearing twice.
 */
export function mergeToolCalls(
  existing: ToolCallRecord[],
  incoming: ToolCallRecord[],
): ToolCallRecord[] {
  const byId = new Map<string, ToolCallRecord>();
  for (const record of existing) byId.set(record.callId, record);
  for (const record of incoming) {
    const previous = byId.get(record.callId);
    byId.set(record.callId, previous ? { ...previous, ...definedEntries(record) } : record);
  }
  return [...byId.values()];
}

/** Human-readable error message for the request tool-history endpoint. */
export function describeToolCallsError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401 || error.status === 403) {
      return `工具调用记录加载失败：会话无效或未授权（${error.status}），请重新登录。`;
    }
    if (error.status === 404) {
      return '工具调用记录加载失败：请求不存在（404），可能已被删除。';
    }
    if (error.status === 503) {
      return '工具调用记录暂不可用（503）：Actor 未就绪、已重建或历史已丢失，请稍后重试。';
    }
    return `工具调用记录加载失败（HTTP ${error.status}）：${error.message}`;
  }
  const message = error instanceof Error ? error.message : String(error);
  return `工具调用记录加载失败：${message}`;
}
