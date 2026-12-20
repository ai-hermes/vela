import assert from 'node:assert/strict';
import { test } from 'node:test';
import { streamRequestEvents } from '../src/api/sse.ts';

function streamFetch(frames: string[]): typeof fetch {
  return (async () => new Response(new ReadableStream({ start(controller) {
    for (const frame of frames) controller.enqueue(new TextEncoder().encode(frame));
    controller.close();
  }}), { headers: { 'content-type': 'text/event-stream' } })) as typeof fetch;
}

const progress = (seq: number, text: string) => `event: progress\ndata: ${JSON.stringify({seq, text, thinking: '', tools: [], state: 'running', submissionId: 1, updatedAt: ''})}\n\n`;

test('SSE ignores stale progress snapshots and terminal request is authoritative', async () => {
  const observed: string[] = [];
  await streamRequestEvents({ requestId: 'r1', fetchImpl: streamFetch([
    progress(2, 'latest'), progress(1, 'stale'), progress(2, 'duplicate'),
    'id: terminal\nevent: request\ndata: {"id":"r1","status":"completed","answer":{"text":"final"}}\n\n',
    progress(3, 'after-terminal'),
  ]), onProgress: (snapshot) => observed.push(snapshot.text), onEvent: (request) => observed.push(request.answer?.text ?? '') });
  assert.deepEqual(observed, ['latest', 'final']);
});

test('progress sequence starts fresh per connection and Last-Event-ID is sent', async () => {
  let sent: RequestInit | undefined;
  const fetchImpl = (async (_url: unknown, init?: RequestInit) => {
    sent = init;
    return streamFetch([progress(1, 'reconnected')])('unused');
  }) as typeof fetch;
  const observed: string[] = [];
  await streamRequestEvents({ requestId: 'r1', lastEventId: 'saved-event', fetchImpl,
    onEvent: () => {}, onProgress: (snapshot) => observed.push(snapshot.text) });
  assert.equal(new Headers(sent?.headers).get('Last-Event-ID'), 'saved-event');
  assert.equal(sent?.credentials, 'include');
  assert.deepEqual(observed, ['reconnected']);
});
