/**
 * 增量 SSE 解析器（WHATWG event-stream 帧格式），无运行时依赖，便于单测。
 * 支持任意 chunk 边界、CRLF/LF/CR 换行、注释（keepalive）、多行 data 与 id 跟踪。
 */

export interface SSEEvent {
  event: string;
  data: string;
  id?: string;
}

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
    if (line === '') return dispatch();
    if (line.startsWith(':')) return undefined; // 注释 / keepalive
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
          if (i === buffer.length - 1) break; // 可能是 CRLF 的前半，等下一个 chunk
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
  const trailing = dispatch();
  if (trailing) yield trailing;
}
