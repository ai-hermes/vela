import type { RuntimeCapabilities, ToolCallRecord } from '../api/types.ts';

/**
 * Runtime capabilities declare measured behaviour: absent/false means tool history is unsupported.
 * The v1 contract normally uses a boolean (or `"history"` / `"live+history"` channel value); some
 * consumers also expose an object descriptor (`enabled` / `supported` / `available` / `versions`).
 * Accept only explicit support — never treat an unknown or empty object as enabled.
 */
export function isCapabilityEnabled(value: unknown): boolean {
  if (value === true) return true;
  if (typeof value === 'string') {
    return value === 'history' || value === 'live+history' || value === 'supported';
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const descriptor = value as Record<string, unknown>;
  if (typeof descriptor.enabled === 'boolean') return descriptor.enabled;
  if (typeof descriptor.supported === 'boolean') return descriptor.supported;
  if (typeof descriptor.available === 'boolean') return descriptor.available;
  if (Array.isArray(descriptor.versions)) return descriptor.versions.length > 0;
  if (typeof descriptor.status === 'string') {
    const status = descriptor.status.toLowerCase();
    return status === 'enabled' || status === 'supported' || status === 'available';
  }
  return false;
}

export function isToolHistorySupported(capabilities: RuntimeCapabilities | null | undefined): boolean {
  return isCapabilityEnabled(capabilities?.features?.toolCallHistory);
}

export function toolStatusLabel(status: string): string {
  const labels: Record<string, string> = {
    pending: '等待中',
    running: '执行中',
    sleeping: '休眠',
    waiting: '排队',
    done: '完成',
    error: '失败',
    blocked: '阻塞',
    interrupted: '中断',
    aborted: '已取消',
    unavailable: '不可用',
  };
  return labels[status] ?? status;
}

/** Model-visible output in v1 is a list of `{type:"text",text}` entries; tolerate other shapes. */
export function toolOutputText(output: unknown): string {
  if (output === null || output === undefined) return '';
  if (typeof output === 'string') return output;
  if (Array.isArray(output)) {
    return output
      .map((item) => {
        if (item && typeof item === 'object' && (item as { type?: unknown }).type === 'text') {
          const text = (item as { text?: unknown }).text;
          return typeof text === 'string' ? text : JSON.stringify(item);
        }
        return typeof item === 'string' ? item : JSON.stringify(item);
      })
      .join('\n');
  }
  try {
    return JSON.stringify(output, null, 2);
  } catch {
    return String(output);
  }
}

export function formatJson(value: unknown): string {
  if (value === null || value === undefined) return '';
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function toolDurationLabel(tool: ToolCallRecord): string | null {
  if (typeof tool.durationMs === 'number' && Number.isFinite(tool.durationMs)) {
    return formatDuration(tool.durationMs);
  }
  if (
    typeof tool.startedAt === 'number' &&
    typeof tool.endedAt === 'number' &&
    Number.isFinite(tool.startedAt) &&
    Number.isFinite(tool.endedAt) &&
    tool.endedAt >= tool.startedAt
  ) {
    return formatDuration(tool.endedAt - tool.startedAt);
  }
  return null;
}

function formatDuration(ms: number): string {
  if (ms >= 60_000) return `${(ms / 60_000).toFixed(1)}m`;
  if (ms >= 1000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.max(0, Math.round(ms))}ms`;
}

/** Human-readable explanation for a tool-history endpoint failure, kept honest about unsupported states. */
export function toolHistoryErrorMessage(status: number, message: string): string {
  if (status === 503) return `当前 Actor 运行时未提供工具历史（503：${message || 'tool history is unavailable'}）。`;
  if (status === 409) return `Actor harness 与 Agent 注册的 harnessAdapter 不一致（409：${message}）。`;
  if (status === 404) return '请求不存在或无权访问。';
  if (status === 401 || status === 403) return '登录状态无效或无权访问该请求。';
  return `加载工具记录失败：${message || `HTTP ${status}`}`;
}
