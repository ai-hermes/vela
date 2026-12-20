import { ApiError } from './client.ts';
import { isTerminalStatus, type ProgressSnapshot, type VelaRequest } from './types.ts';
import { parseSSE } from './sse-parser.ts';

export { parseSSE };
export type { SSEEvent } from './sse-parser.ts';

export interface StreamRequestEventsOptions {
  requestId: string;
  lastEventId?: string;
  signal?: AbortSignal;
  baseUrl?: string;
  onEvent: (request: VelaRequest, eventId?: string) => void;
  onProgress?: (progress: ProgressSnapshot) => void;
  fetchImpl?: typeof fetch;
}

/**
 * 用 fetch + cookie 会话跟随请求的 SSE 流（EventSource 无法显式发 Last-Event-ID）。
 * GET 不需要 CSRF。请求进入终态或流关闭时 resolve。
 */
export async function streamRequestEvents(options: StreamRequestEventsOptions): Promise<void> {
  const base = options.baseUrl ?? '/api';
  const doFetch = options.fetchImpl ?? fetch;
  const headers: Record<string, string> = {
    Accept: 'text/event-stream',
    'Cache-Control': 'no-cache',
  };
  if (options.lastEventId) headers['Last-Event-ID'] = options.lastEventId;

  const response = await doFetch(
    `${base}/v1/requests/${encodeURIComponent(options.requestId)}/events`,
    {
      method: 'GET',
      headers,
      signal: options.signal,
      cache: 'no-store',
      credentials: 'include',
    },
  );

  if (!response.ok) {
    let message = `HTTP ${response.status}`;
    try {
      const text = await response.text();
      if (text) {
        const parsed = JSON.parse(text) as { error?: string };
        if (parsed && typeof parsed.error === 'string') message = parsed.error;
      }
    } catch {
      // 保留 HTTP 状态信息
    }
    throw new ApiError(response.status, message);
  }
  if (!response.body) throw new ApiError(response.status, 'SSE 响应没有可读流');

  let lastSeq = -1;
  for await (const event of parseSSE(response.body)) {
    if (event.event === 'progress') {
      if (!options.onProgress) continue;
      let progress: ProgressSnapshot;
      try {
        progress = JSON.parse(event.data) as ProgressSnapshot;
      } catch {
        continue;
      }
      if (!Number.isInteger(progress.seq) || progress.seq <= lastSeq) continue;
      lastSeq = progress.seq;
      options.onProgress(progress);
      continue;
    }
    if (event.event !== 'request') continue;
    let request: VelaRequest;
    try {
      request = JSON.parse(event.data) as VelaRequest;
    } catch {
      throw new ApiError(response.status, 'SSE 帧数据不是合法 JSON');
    }
    options.onEvent(request, event.id);
    if (isTerminalStatus(request.status)) return;
  }
}
