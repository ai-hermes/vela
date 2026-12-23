import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import type { AssistantMessage } from '../src/data/types.ts';
import { useChatStore, type StopSessionOutcome } from '../src/stores/chat.ts';

const originalFetch = globalThis.fetch;

const requestPayload = (status: string, extra: Record<string, unknown> = {}) => ({
  id: 'r-1',
  tenantId: 'vela',
  agentId: 'a-1',
  harnessId: 'h',
  requestId: 'req-1',
  aggregateId: 'chat-a',
  promptHash: 'hash',
  promptPreview: 'hello',
  promptTruncated: false,
  status,
  createdAt: '2026-01-06T13:03:00.000Z',
  updatedAt: '2026-01-06T13:04:00.000Z',
  ...extra,
});

interface ScenarioState {
  cancelCalls: Array<Record<string, unknown>>;
  aborted: boolean;
}

async function runStopScenario(
  cancelResponse: { status: number; body: unknown },
): Promise<{ outcome: StopSessionOutcome; message: AssistantMessage; state: ScenarioState }> {
  const state: ScenarioState = { cancelCalls: [], aborted: false };
  let markSseStarted: () => void = () => {};
  const sseStarted = new Promise<void>((resolve) => {
    markSseStarted = resolve;
  });

  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url, 'http://studio.local');
    const method = (init?.method ?? 'GET').toUpperCase();
    if (url.pathname === '/api/v1/agents/a-1/requests' && method === 'POST') {
      return json(202, { request: requestPayload('admitted'), created: true });
    }
    if (url.pathname === '/api/v1/requests/r-1/events' && method === 'GET') {
      const signal = init?.signal;
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(
            new TextEncoder().encode('event: request\ndata: {"id":"r-1","status":"admitted"}\n\n'),
          );
          markSseStarted();
          signal?.addEventListener('abort', () => {
            state.aborted = true;
            try {
              controller.error(new DOMException('Aborted', 'AbortError'));
            } catch {
              // stream may already be closed
            }
          });
        },
      });
      return new Response(stream, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    }
    if (url.pathname === '/api/v1/requests/r-1/cancel' && method === 'POST') {
      state.cancelCalls.push(JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>);
      return json(cancelResponse.status, cancelResponse.body);
    }
    if (url.pathname === '/api/v1/requests/r-1' && method === 'GET') {
      return json(200, { request: requestPayload('admitted') });
    }
    return json(404, { error: 'not found' });
  }) as typeof fetch;

  useChatStore.setState({
    mode: 'vela',
    ready: true,
    agents: [],
    sessions: [
      {
        id: 'chat-a',
        aggregateId: 'chat-a',
        agentId: 'a-1',
        title: 't',
        updatedAt: 'now',
        status: 'idle',
        hydrated: true,
        messages: [],
      },
    ],
    streamingSessionId: null,
    loadingSessionId: null,
    error: null,
  });

  await useChatStore.getState().sendInSession('chat-a', 'hello');
  await Promise.race([
    sseStarted,
    new Promise<never>((_, reject) => setTimeout(() => reject(new Error('SSE did not start')), 1000)),
  ]);

  const first = useChatStore.getState().stopSession('chat-a');
  const second = useChatStore.getState().stopSession('chat-a');
  const [outcome] = await Promise.all([first, second]);
  await new Promise((resolve) => setTimeout(resolve, 10));

  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  const message = session?.messages.find((item): item is AssistantMessage => item.role === 'assistant');
  assert.ok(message, 'assistant message must exist');
  return { outcome, message, state };
}

afterEach(() => {
  useChatStore.getState().abort();
  useChatStore.setState({
    agents: [],
    sessions: [],
    streamingSessionId: null,
    loadingSessionId: null,
    error: null,
  });
  globalThis.fetch = originalFetch;
});

test('stopSession calls cancel once, aborts SSE and shows accepted notice', async () => {
  const { outcome, message, state } = await runStopScenario({
    status: 202,
    body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
  });

  assert.equal(state.cancelCalls.length, 1);
  assert.equal(state.aborted, true);
  assert.equal(outcome.requested, true);
  assert.equal(outcome.state, 'aborted');
  assert.equal(outcome.error, undefined);

  const notice = message.blocks.find(
    (block) => block.type === 'notice' && block.id === 'cancel-accepted',
  );
  assert.ok(notice && notice.type === 'notice');
  assert.match(notice.text, /已请求取消/);
  assert.equal(message.blocks.some((block) => block.type === 'notice' && block.id === 'cancel-error'), false);
});

test('stopSession handles already_placed and settled without error', async () => {
  const already = await runStopScenario({
    status: 202,
    body: { request: requestPayload('admitted'), cancel: { state: 'already_placed' } },
  });
  assert.equal(already.outcome.error, undefined);
  assert.equal(already.outcome.state, 'already_placed');
  const notice = already.message.blocks.find(
    (block) => block.type === 'notice' && block.id === 'cancel-accepted',
  );
  assert.ok(notice && notice.type === 'notice');
  assert.match(notice.text, /already_placed/);

  useChatStore.getState().abort();
  useChatStore.setState({ sessions: [] });

  const settled = await runStopScenario({
    status: 200,
    body: {
      request: requestPayload('failed', {
        failure: { kind: 'unanswered', reason: 'aborted' },
      }),
      cancel: { state: 'settled' },
    },
  });
  assert.equal(settled.outcome.error, undefined);
  assert.equal(settled.outcome.state, 'settled');
  const failure = settled.message.blocks.find((block) => block.type === 'failure');
  assert.ok(failure && failure.type === 'failure');
  assert.equal(failure.reason, 'aborted');
  assert.equal(
    settled.message.blocks.some((block) => block.type === 'notice' && block.id === 'cancel-error'),
    false,
  );
});

test('stopSession surfaces real cancel failures without failing silently', async () => {
  const { outcome, message, state } = await runStopScenario({
    status: 503,
    body: { error: 'cancel is unavailable' },
  });

  assert.equal(state.aborted, true);
  assert.equal(outcome.requested, true);
  assert.match(outcome.error ?? '', /cancel is unavailable/);
  assert.match(outcome.error ?? '', /503/);
  const notice = message.blocks.find(
    (block) => block.type === 'notice' && block.id === 'cancel-error',
  );
  assert.ok(notice && notice.type === 'notice');
  assert.equal(notice.tone, 'warning');
  assert.match(notice.text, /取消失败/);
});
