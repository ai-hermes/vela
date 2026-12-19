import { ApiError } from './client.ts';
import type { ProgressSnapshot, Request } from './types.ts';
import { isTerminalStatus } from './types.ts';

export interface SSEEvent {
  event: string;
  data: string;
  id?: string;
}

/**
 * Incremental SSE parser (WHATWG event-stream framing) over a byte stream.
 * Supports chunk boundaries anywhere, CRLF/LF/CR line endings, comments,
 * multi-line data fields, and `id:` tracking.
 */
export async function* parseSSE(
  stream: ReadableStream<Uint8Array> | AsyncIterable<Uint8Array | string>,
): AsyncGenerator<SSEEvent> {
  const decoder = new TextDecoder();
  let buffer = '';
  let eventName = '';
  let dataLines: string[] = [];
  let lastEventId: string | undefined;

  const dispatch = (): SSEEvent | undefined => {
    if (dataLines.length === 0) {
      eventName = '';
      return undefined;
    }
    const event: SSEEvent = {
      event: eventName || 'message',
      data: dataLines.join('\n'),
      id: lastEventId,
    };
    eventName = '';
    dataLines = [];
    return event;
  };

  const processLine = (line: string): SSEEvent | undefined => {
    if (line === '') {
      return dispatch();
    }
    if (line.startsWith(':')) {
      return undefined; // comment / keepalive
    }
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? '' : line.slice(colon + 1);
    if (value.startsWith(' ')) value = value.slice(1);

    switch (field) {
      case 'event':
        eventName = value;
        break;
      case 'data':
        dataLines.push(value);
        break;
      case 'id':
        if (!value.includes('\0')) lastEventId = value;
        break;
      case 'retry':
        break;
      default:
        break;
    }
    return undefined;
  };

  for await (const chunk of stream as AsyncIterable<Uint8Array | string>) {
    buffer += typeof chunk === 'string' ? chunk : decoder.decode(chunk, { stream: true });

    for (;;) {
      let idx = -1;
      let sepLen = 0;
      for (let i = 0; i < buffer.length; i += 1) {
        const ch = buffer[i];
        if (ch === '\n') {
          idx = i;
          sepLen = 1;
          break;
        }
        if (ch === '\r') {
          if (i === buffer.length - 1) {
            // Could be the first half of CRLF; wait for the next chunk.
            idx = -1;
            sepLen = 0;
            break;
          }
          idx = i;
          sepLen = buffer[i + 1] === '\n' ? 2 : 1;
          break;
        }
      }
      if (idx === -1) break;
      const line = buffer.slice(0, idx);
      buffer = buffer.slice(idx + sepLen);
      const event = processLine(line);
      if (event) yield event;
    }
  }

  buffer += decoder.decode();
  if (buffer.length > 0) {
    for (const line of buffer.split(/\r\n|\r|\n/)) {
      const event = processLine(line);
      if (event) yield event;
    }
  }
  // Flush a final event even if the stream ended without a trailing blank line.
  const trailing = dispatch();
  if (trailing) yield trailing;
}

export interface StreamRequestEventsOptions {
  requestId: string;
  lastEventId?: string;
  signal?: AbortSignal;
  baseUrl?: string;
  onEvent: (request: Request, eventId?: string) => void;
  onProgress?: (progress: ProgressSnapshot) => void;
  fetchImpl?: typeof fetch;
}

/**
 * Follow a request's SSE stream using fetch and the browser cookie session
 * (EventSource cannot send custom headers such as Last-Event-ID). GET needs
 * no CSRF token. Resolves when the request reaches a terminal status or the
 * stream closes.
 */
export async function streamRequestEvents(options: StreamRequestEventsOptions): Promise<void> {
  const base = options.baseUrl ?? '/api';
  const doFetch = options.fetchImpl ?? fetch;
  const headers: Record<string, string> = {
    Accept: 'text/event-stream',
    'Cache-Control': 'no-cache',
  };
  if (options.lastEventId) {
    headers['Last-Event-ID'] = options.lastEventId;
  }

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
      // keep HTTP status message
    }
    throw new ApiError(response.status, message);
  }
  if (!response.body) {
    throw new ApiError(response.status, 'SSE 响应没有可读流');
  }

  for await (const event of parseSSE(response.body)) {
    if (event.event === 'progress') {
      if (!options.onProgress) continue;
      let progress: ProgressSnapshot;
      try {
        progress = JSON.parse(event.data) as ProgressSnapshot;
      } catch {
        continue;
      }
      options.onProgress(progress);
      continue;
    }
    if (event.event !== 'request') continue;
    let request: Request;
    try {
      request = JSON.parse(event.data) as Request;
    } catch {
      throw new ApiError(response.status, 'SSE 帧数据不是合法 JSON');
    }
    options.onEvent(request, event.id);
    if (isTerminalStatus(request.status)) {
      return;
    }
  }
}
