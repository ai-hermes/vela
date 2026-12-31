import assert from 'node:assert/strict';
import test from 'node:test';
import { ApiError } from '../src/api/client.ts';
import { parseSSE, streamRequestEvents, type SSEEvent } from '../src/api/sse.ts';
import type { ProgressSnapshot, Request } from '../src/api/types.ts';

function streamFromChunks(chunks: Array<string | Uint8Array>): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(typeof chunk === 'string' ? encoder.encode(chunk) : chunk);
      }
      controller.close();
    },
  });
}

async function collect(stream: ReadableStream<Uint8Array> | AsyncIterable<string>): Promise<SSEEvent[]> {
  const events: SSEEvent[] = [];
  for await (const event of parseSSE(stream)) events.push(event);
  return events;
}

test('parseSSE parses frames split across chunk boundaries and ignores comments', async () => {
  const payload = [
    ': keepalive\r\n',
    'event: request\r\n',
    'id: 1-queued\r\n',
    'data: {"status":"queued"}\r\n',
    '\r\n',
    'event: request\n',
    'id: 2-completed\n',
    'data: {"status":\n',
    'data: "completed"}\n',
    '\n',
  ].join('');

  // Split in awkward places, including in the middle of CRLF and JSON.
  const chunks: string[] = [];
  for (let i = 0; i < payload.length; i += 7) chunks.push(payload.slice(i, i + 7));
  const events = await collect(streamFromChunks(chunks));

  assert.equal(events.length, 2);
  assert.deepEqual(events[0], {
    event: 'request',
    id: '1-queued',
    data: '{"status":"queued"}',
  });
  assert.deepEqual(events[1], {
    event: 'request',
    id: '2-completed',
    data: '{"status":\n"completed"}',
  });
});

test('parseSSE handles LF-only and multi-byte UTF-8 across chunks', async () => {
  const encoder = new TextEncoder();
  const bytes = encoder.encode('event: request\ndata: {"text":"你好"}\n\n');
  const chunks = [bytes.slice(0, 25), bytes.slice(25)];
  const events = await collect(streamFromChunks(chunks));
  assert.equal(events.length, 1);
  assert.equal(events[0].event, 'request');
  assert.equal(events[0].data, '{"text":"你好"}');
});

test('parseSSE defaults event name to message and accepts async string iterables', async () => {
  async function* source() {
    yield 'data: hello\n\n';
  }
  const events = await collect(source());
  assert.deepEqual(events, [{ event: 'message', id: undefined, data: 'hello' }]);
});

function makeRequest(overrides: Partial<Request> = {}): Request {
  return {
    id: 'req-1',
    tenantId: 't1',
    agentId: 'a1',
    harnessId: 'h1',
    requestId: 'client-1',
    aggregateId: 'default',
    promptHash: 'abc',
    promptPreview: 'hi',
    promptTruncated: false,
    status: 'queued',
    createdAt: '2026-12-17T00:00:00Z',
    updatedAt: '2026-12-17T00:00:00Z',
    ...overrides,
  };
}

test('streamRequestEvents sends cookie credentials, stops at terminal status, and supports Last-Event-ID', async () => {
  const queued = makeRequest({ status: 'queued' });
  const completed = makeRequest({ status: 'completed', answer: { text: 'ok' } });
  const body = streamFromChunks([
    `event: request\nid: 1-queued\ndata: ${JSON.stringify(queued)}\n\n`,
    `event: request\nid: 2-completed\ndata: ${JSON.stringify(completed)}\n\n`,
    // This frame should never be consumed because the stream stops at terminal status.
    `event: request\nid: 3-extra\ndata: ${JSON.stringify(makeRequest({ status: 'admitted' }))}\n\n`,
  ]);

  let capturedUrl = '';
  let capturedHeaders: Record<string, string> = {};
  let capturedCredentials: RequestCredentials | undefined;
  const fakeFetch: typeof fetch = async (input, init) => {
    capturedUrl = String(input);
    capturedHeaders = (init?.headers ?? {}) as Record<string, string>;
    capturedCredentials = init?.credentials;
    return new Response(body, {
      status: 200,
      headers: { 'Content-Type': 'text/event-stream' },
    });
  };

  const seen: string[] = [];
  await streamRequestEvents({
    requestId: 'req-1',
    lastEventId: '0-queued',
    baseUrl: '/api',
    fetchImpl: fakeFetch,
    onEvent: (request) => seen.push(request.status),
  });

  assert.equal(capturedUrl, '/api/v1/requests/req-1/events');
  assert.equal(capturedCredentials, 'include');
  assert.equal(capturedHeaders.Authorization, undefined);
  assert.equal(capturedHeaders['Last-Event-ID'], '0-queued');
  assert.equal(capturedHeaders.Accept, 'text/event-stream');
  assert.deepEqual(seen, ['queued', 'completed']);
});

test('streamRequestEvents preserves budget data and wait rejections in request snapshots', async () => {
  const queued = makeRequest();
  const waiting = makeRequest({
    status: 'admitted',
    runBudget: { limit: { maxTokens: 500 }, charged: { tokens: 480, costNanoUsd: 1 }, costCoverageIncomplete: true },
    pendingInputs: [{ id: 'budget-1', kind: 'budget', lastRejection: 'limit rejected' }],
  });
  const exhausted = makeRequest({
    status: 'failed',
    runBudget: waiting.runBudget,
    failure: { kind: 'unanswered', reason: 'budget_exhausted' },
  });
  const snapshots = [queued, waiting, exhausted];
  const seen: Request[] = [];
  await streamRequestEvents({
    requestId: 'req-1',
    fetchImpl: async () => new Response(
      snapshots.map((request) => `event: request\ndata: ${JSON.stringify(request)}\n\n`).join(''),
    ),
    onEvent: (request) => seen.push(request),
  });
  assert.deepEqual(seen, snapshots);
});

test('streamRequestEvents throws ApiError on non-2xx responses', async () => {
  const fakeFetch: typeof fetch = async () =>
    new Response(JSON.stringify({ error: 'unauthorized' }), {
      status: 401,
      headers: { 'Content-Type': 'application/json' },
    });

  await assert.rejects(
    streamRequestEvents({
      requestId: 'req-1',
      fetchImpl: fakeFetch,
      onEvent: () => {},
    }),
    (error: unknown) => {
      assert.ok(error instanceof ApiError);
      assert.equal(error.status, 401);
      assert.equal(error.message, 'unauthorized');
      return true;
    },
  );
});


function makeProgress(seq: number, overrides: Partial<ProgressSnapshot> = {}): ProgressSnapshot {
  return {
    seq,
    submissionId: 139,
    state: 'running',
    thinking: '',
    text: '',
    tools: [],
    updatedAt: '2026-12-19T00:00:00.000Z',
    ...overrides,
  };
}

test('streamRequestEvents handles progress frames without invoking onEvent', async () => {
  const queued = makeRequest({ status: 'queued' });
  const admitted = makeRequest({ status: 'admitted' });
  const completed = makeRequest({ status: 'completed', answer: { text: 'done' } });
  const progress = makeProgress(3, {
    thinking: 'thinking...',
    text: 'partial',
    tools: [{ callId: 'call-1', name: 'text_length', status: 'running', elapsedMs: 812 }],
  });

  const body = streamFromChunks([
    `event: request\nid: 1-queued\ndata: ${JSON.stringify(queued)}\n\n`,
    `event: progress\ndata: ${JSON.stringify(progress)}\n\n`,
    `event: request\nid: 2-admitted\ndata: ${JSON.stringify(admitted)}\n\n`,
    `event: request\nid: 3-completed\ndata: ${JSON.stringify(completed)}\n\n`,
    `event: progress\ndata: ${JSON.stringify(makeProgress(4))}\n\n`,
  ]);

  const fakeFetch: typeof fetch = async () =>
    new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } });

  const requestEvents: string[] = [];
  const progressEvents: ProgressSnapshot[] = [];
  await streamRequestEvents({
    requestId: 'req-1',
    fetchImpl: fakeFetch,
    onEvent: (request) => requestEvents.push(request.status),
    onProgress: (p) => progressEvents.push(p),
  });

  assert.deepEqual(requestEvents, ['queued', 'admitted', 'completed']);
  assert.deepEqual(progressEvents, [progress]);
});

test('streamRequestEvents preserves mixed progress/request order and ignores unknown events', async () => {
  const queued = makeRequest({ status: 'queued' });
  const completed = makeRequest({ status: 'completed', answer: { text: 'ok' } });
  const progress1 = makeProgress(1, { text: 'a' });
  const progress2 = makeProgress(2, { text: 'ab' });

  const body = streamFromChunks([
    `event: request\nid: 1-queued\ndata: ${JSON.stringify(queued)}\n\n`,
    `event: progress\ndata: ${JSON.stringify(progress1)}\n\n`,
    `event: unknown\ndata: ignore-me\n\n`,
    `event: progress\ndata: ${JSON.stringify(progress2)}\n\n`,
    `event: request\nid: 2-completed\ndata: ${JSON.stringify(completed)}\n\n`,
  ]);

  const fakeFetch: typeof fetch = async () =>
    new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } });

  const order: string[] = [];
  await streamRequestEvents({
    requestId: 'req-1',
    fetchImpl: fakeFetch,
    onEvent: (request) => order.push(`request:${request.status}`),
    onProgress: (p) => order.push(`progress:${p.seq}`),
  });

  assert.deepEqual(order, ['request:queued', 'progress:1', 'progress:2', 'request:completed']);
});
