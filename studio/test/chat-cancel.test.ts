import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import type { AssistantMessage } from '../src/data/types.ts';
import { isCancelSupported } from '../src/data/capabilities.ts';
import {
  CANCEL_POLL_DELAYS_MS,
  CANCEL_SETTLE_POLL_INTERVAL_MS,
  cancelPollDelayMs,
  useChatStore,
  type StopSessionOutcome,
} from '../src/stores/chat.ts';

const originalFetch = globalThis.fetch;
// Capture real timers before any test installs node:test mock timers.
const realSetTimeout = globalThis.setTimeout;
const realSetImmediate = globalThis.setImmediate;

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
  capabilityCalls: number;
  detailCalls: number;
  aborted: boolean;
}

interface ScenarioOptions {
  cancelResponse: { status: number; body: unknown };
  capabilities?: { status: number; body: unknown } | 'network-error';
  requestDetail?: () => { status: number; body: unknown };
  waitAfterStopMs?: number;
}

async function waitUntil(predicate: () => boolean, timeoutMs = 1000): Promise<void> {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error('condition not met in time');
    await new Promise((resolve) => realSetTimeout(resolve, 5));
  }
}

async function flushAsync(rounds = 6): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await new Promise<void>((resolve) => realSetImmediate(resolve));
  }
}

async function runStopScenario(
  options: ScenarioOptions,
): Promise<{ outcome: StopSessionOutcome; message: AssistantMessage; state: ScenarioState }> {
  const state: ScenarioState = { cancelCalls: [], capabilityCalls: 0, detailCalls: 0, aborted: false };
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
    if (url.pathname === '/api/v1/requests/r-1/capabilities' && method === 'GET') {
      state.capabilityCalls += 1;
      const capabilities = options.capabilities ?? {
        status: 200,
        body: { capabilities: { protocolVersion: '2', features: { cancel: 'cooperative' } } },
      };
      if (capabilities === 'network-error') throw new TypeError('network down');
      return json(capabilities.status, capabilities.body);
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
      return json(options.cancelResponse.status, options.cancelResponse.body);
    }
    if (url.pathname === '/api/v1/requests/r-1' && method === 'GET') {
      state.detailCalls += 1;
      const detail = options.requestDetail?.() ?? { status: 200, body: { request: requestPayload('admitted') } };
      return json(detail.status, detail.body);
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
    requestCancelSupport: {},
  });

  await useChatStore.getState().sendInSession('chat-a', 'hello');
  await Promise.race([
    sseStarted,
    new Promise<never>((_, reject) => realSetTimeout(() => reject(new Error('SSE did not start')), 1000)),
  ]);
  await waitUntil(() => typeof useChatStore.getState().requestCancelSupport['r-1'] === 'boolean');

  const first = useChatStore.getState().stopSession('chat-a');
  const second = useChatStore.getState().stopSession('chat-a');
  const [outcome] = await Promise.all([first, second]);
  await new Promise((resolve) => realSetTimeout(resolve, options.waitAfterStopMs ?? 10));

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
    requestCancelSupport: {},
  });
  globalThis.fetch = originalFetch;
});

test('cancel capability requires explicit runtime support and fails closed', () => {
  assert.equal(isCancelSupported({ features: { cancel: true } }), true);
  assert.equal(isCancelSupported({ features: { cancel: 'cooperative' } }), true);
  assert.equal(isCancelSupported({ features: { cancel: 'abort' } }), true);
  assert.equal(isCancelSupported({ features: { cancel: false } }), false);
  assert.equal(isCancelSupported({ features: { cancel: 'unknown' } }), false);
  assert.equal(isCancelSupported({ features: {} }), false);
  assert.equal(isCancelSupported({}), false);
  assert.equal(isCancelSupported(null), false);
  assert.equal(isCancelSupported(undefined), false);

  assert.ok(cancelPollDelayMs(0) !== null && cancelPollDelayMs(0)! > 0);
  assert.ok(cancelPollDelayMs(1)! >= cancelPollDelayMs(0)!);
  assert.equal(cancelPollDelayMs(5), null);
  assert.equal(cancelPollDelayMs(-1), null);
});

test('stopSession calls cancel once, aborts SSE after acceptance and shows accepted notice', async () => {
  const { outcome, message, state } = await runStopScenario({
    capabilities: { status: 200, body: { capabilities: { features: { cancel: true } } } },
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
    },
  });

  assert.equal(state.capabilityCalls, 1);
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
  assert.equal(useChatStore.getState().requestCancelSupport['r-1'], true);
  // Cancellation accepted (202): locally no longer generating, so stop button is gone
  // and the session is not stuck in "running".
  assert.equal(message.status, 'done');
  assert.notEqual(useChatStore.getState().streamingSessionId, 'chat-a');
  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  assert.equal(session?.status, 'idle');
});

test('stopSession fails closed when runtime cancels=false or capabilities are unavailable', async () => {
  const unsupported = await runStopScenario({
    capabilities: { status: 200, body: { capabilities: { features: { cancel: false } } } },
    cancelResponse: { status: 202, body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } } },
  });
  assert.equal(unsupported.state.cancelCalls.length, 0);
  assert.equal(unsupported.state.aborted, false);
  assert.equal(unsupported.outcome.requested, false);
  assert.match(unsupported.outcome.error ?? '', /未声明 cancel 能力/);
  assert.equal(unsupported.message.status, 'streaming');
  assert.equal(useChatStore.getState().requestCancelSupport['r-1'], false);
  assert.equal(
    unsupported.message.blocks.some((block) => block.type === 'notice' && block.id.startsWith('cancel-')),
    false,
  );

  useChatStore.getState().abort();
  useChatStore.setState({ sessions: [], streamingSessionId: null, requestCancelSupport: {} });

  const unavailable = await runStopScenario({
    capabilities: { status: 503, body: { error: 'capabilities are unavailable' } },
    cancelResponse: { status: 202, body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } } },
  });
  assert.equal(unavailable.state.cancelCalls.length, 0);
  assert.equal(unavailable.outcome.requested, false);
  assert.equal(useChatStore.getState().requestCancelSupport['r-1'], false);

  useChatStore.getState().abort();
  useChatStore.setState({ sessions: [], streamingSessionId: null, requestCancelSupport: {} });

  const network = await runStopScenario({
    capabilities: 'network-error',
    cancelResponse: { status: 202, body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } } },
  });
  assert.equal(network.state.cancelCalls.length, 0);
  assert.equal(network.outcome.requested, false);
  assert.equal(useChatStore.getState().requestCancelSupport['r-1'], false);
});

test('stopSession handles already_placed and settled (HTTP 200 terminal) without error', async () => {
  const already = await runStopScenario({
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'already_placed' } },
    },
  });
  assert.equal(already.outcome.error, undefined);
  assert.equal(already.outcome.state, 'already_placed');
  const notice = already.message.blocks.find(
    (block) => block.type === 'notice' && block.id === 'cancel-accepted',
  );
  assert.ok(notice && notice.type === 'notice');
  assert.match(notice.text, /already_placed/);

  useChatStore.getState().abort();
  useChatStore.setState({ sessions: [], streamingSessionId: null, requestCancelSupport: {} });

  const settled = await runStopScenario({
    cancelResponse: {
      status: 200,
      body: {
        request: requestPayload('failed', {
          failure: { kind: 'unanswered', reason: 'aborted' },
        }),
        cancel: { state: 'settled' },
      },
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

  useChatStore.getState().abort();
  useChatStore.setState({ sessions: [], streamingSessionId: null, requestCancelSupport: {} });

  const settledShortCircuit = await runStopScenario({
    cancelResponse: { status: 200, body: { cancel: { state: 'settled' } } },
    requestDetail: () => ({
      status: 200,
      body: {
        request: requestPayload('failed', { failure: { kind: 'unanswered', reason: 'aborted' } }),
      },
    }),
  });
  assert.equal(settledShortCircuit.outcome.state, 'settled');
  assert.equal(settledShortCircuit.state.detailCalls, 1);
  assert.ok(settledShortCircuit.message.blocks.some((block) => block.type === 'failure'));
});

test('stopSession does not abort or mark done before cancel fails; keeps stream coherent', async () => {
  const { outcome, message, state } = await runStopScenario({
    cancelResponse: {
      status: 503,
      body: { error: 'cancel is unavailable' },
    },
  });

  assert.equal(state.aborted, false, 'failed cancel must not abort the SSE stream');
  assert.equal(message.status, 'streaming', 'failed cancel must not mark the turn done');
  assert.equal(outcome.requested, true);
  assert.match(outcome.error ?? '', /cancel is unavailable/);
  assert.match(outcome.error ?? '', /503/);
  const notice = message.blocks.find(
    (block) => block.type === 'notice' && block.id === 'cancel-error',
  );
  assert.ok(notice && notice.type === 'notice');
  assert.equal(notice.tone, 'warning');
  assert.match(notice.text, /取消失败/);
  assert.equal(message.blocks.some((block) => block.type === 'notice' && block.id === 'cancel-pending'), false);
});

test('stopSession polling handles cancel accepted that still completes', async () => {
  const { outcome, state } = await runStopScenario({
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
    },
    requestDetail: () => ({
      status: 200,
      body: {
        request: requestPayload('completed', { answer: { text: '最终完成' } }),
      },
    }),
    waitAfterStopMs: 30,
  });

  assert.equal(outcome.state, 'aborted');
  assert.ok(state.detailCalls >= 1);
  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  assert.ok(session);
  assert.equal(session.status, 'idle');
  const message = session.messages.find((item): item is AssistantMessage => item.role === 'assistant');
  assert.ok(message);
  const answer = message.blocks.find((block) => block.type === 'answer');
  assert.ok(answer && answer.type === 'answer');
  assert.equal(answer.markdown, '最终完成');
});

test('stopSession polls after 202 accepted until a terminal state updates the session', async () => {
  let detailCount = 0;
  const { outcome, state } = await runStopScenario({
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
    },
    requestDetail: () => {
      detailCount += 1;
      if (detailCount === 1) {
        return { status: 200, body: { request: requestPayload('admitted') } };
      }
      return {
        status: 200,
        body: {
          request: requestPayload('failed', { failure: { kind: 'unanswered', reason: 'aborted' } }),
        },
      };
    },
    waitAfterStopMs: 650,
  });

  assert.equal(outcome.state, 'aborted');
  assert.ok(state.detailCalls >= 2, 'must poll GET /v1/requests/:id after 202 accepted');
  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  assert.ok(session);
  const message = session.messages.find((item): item is AssistantMessage => item.role === 'assistant');
  assert.ok(message);
  assert.equal(session.status, 'failed');
  assert.equal(message.status, 'done');
  const failure = message.blocks.find((block) => block.type === 'failure');
  assert.ok(failure && failure.type === 'failure');
  assert.equal(
    message.blocks.some((block) => block.type === 'notice' && block.id === 'cancel-accepted'),
    false,
  );
});

test('stopSessionPolling cancels pending async cancel polling (session switch/unmount cleanup)', async () => {
  const { state } = await runStopScenario({
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
    },
  });
  assert.equal(state.detailCalls, 1, 'first poll is immediate');
  useChatStore.getState().stopSessionPolling('chat-a');
  await new Promise((resolve) => setTimeout(resolve, 600));
  assert.equal(state.detailCalls, 1, 'no further polls after cleanup');

  // Even if polling is cleaned up before a terminal snapshot, the UI stays in a
  // coherent cancelled state (not streaming, no stop button).
  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  assert.ok(session);
  assert.equal(session.status, 'idle');
  assert.notEqual(useChatStore.getState().streamingSessionId, 'chat-a');
  const message = session.messages.find((item): item is AssistantMessage => item.role === 'assistant');
  assert.ok(message);
  assert.equal(message.status, 'done');
  assert.ok(
    message.blocks.some((block) => block.type === 'notice' && block.id === 'cancel-accepted'),
    'cancelled UI state remains visible',
  );
});

test('cooperative cancel beyond the fast poll window never regresses to streaming and applies terminal state', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });

  const observedStatuses: string[] = [];
  const observedSessionStatuses: string[] = [];
  const observedStreamingSessionIds: Array<string | null> = [];
  let detailCount = 0;

  const inspect = () => {
    const store = useChatStore.getState();
    const session = store.sessions.find((item) => item.id === 'chat-a');
    const message = session?.messages.find(
      (item): item is AssistantMessage => item.role === 'assistant',
    );
    if (message) observedStatuses.push(message.status);
    if (session) observedSessionStatuses.push(session.status);
    observedStreamingSessionIds.push(store.streamingSessionId);
  };

  const { state } = await runStopScenario({
    cancelResponse: {
      status: 202,
      body: { request: requestPayload('admitted'), cancel: { state: 'aborted' } },
    },
    requestDetail: () => {
      detailCount += 1;
      inspect();
      if (detailCount === 8) {
        return {
          status: 200,
          body: {
            request: requestPayload('completed', { answer: { text: '取消后最终完成' } }),
          },
        };
      }
      return { status: 200, body: { request: requestPayload('admitted') } };
    },
    waitAfterStopMs: 0,
  });

  // Let the immediate post-202 poll settle.
  await flushAsync();
  assert.equal(detailCount, 1);

  // 5 fast backoff delays = 12.5s (old window), then two regular fallback ticks.
  // Terminal snapshot arrives at t=16.5s, beyond the previous ~12.5s cutoff.
  let logicalElapsedMs = 0;
  const ticks = [...CANCEL_POLL_DELAYS_MS, CANCEL_SETTLE_POLL_INTERVAL_MS, CANCEL_SETTLE_POLL_INTERVAL_MS];
  for (const delay of ticks) {
    t.mock.timers.tick(delay);
    logicalElapsedMs += delay;
    await flushAsync();

    const store = useChatStore.getState();
    const session = store.sessions.find((item) => item.id === 'chat-a');
    const message = session?.messages.find(
      (item): item is AssistantMessage => item.role === 'assistant',
    );
    assert.ok(message);
    assert.equal(message.status, 'done', `must not return to streaming at ${logicalElapsedMs}ms`);
    assert.equal(session?.status, 'idle', `session must not show running at ${logicalElapsedMs}ms`);
    assert.notEqual(store.streamingSessionId, 'chat-a', 'stop button must not be shown');
    const cancelSupported = session?.messages.some(
      (item) =>
        item.role === 'assistant' &&
        item.status === 'streaming' &&
        item.requestId !== undefined &&
        store.requestCancelSupport[item.requestId] === true,
    );
    assert.equal(cancelSupported, false, 'stop action must not be offered during cancel polling');
  }

  assert.ok(logicalElapsedMs > 12500, 'terminal snapshot must land beyond the old 12.5s window');
  assert.equal(state.detailCalls, 8);
  assert.ok(observedStatuses.length >= 8);
  assert.deepEqual(
    observedStatuses,
    observedStatuses.map(() => 'done'),
    'every non-terminal cancel snapshot must preserve the cancelled (done) presentation',
  );
  assert.deepEqual(
    observedSessionStatuses,
    observedSessionStatuses.map(() => 'idle'),
    'session must not regress to running while observing cooperative cancel',
  );
  assert.ok(observedStreamingSessionIds.every((id) => id !== 'chat-a'));

  const session = useChatStore.getState().sessions.find((item) => item.id === 'chat-a');
  assert.ok(session);
  assert.equal(session.status, 'idle');
  const message = session.messages.find((item): item is AssistantMessage => item.role === 'assistant');
  assert.ok(message);
  assert.equal(message.status, 'done');
  const answer = message.blocks.find((block) => block.type === 'answer');
  assert.ok(answer && answer.type === 'answer');
  assert.equal(answer.markdown, '取消后最终完成');
  assert.equal(
    message.blocks.some((block) => block.type === 'notice' && block.id.startsWith('cancel-')),
    false,
    'terminal state clears the cancel notice',
  );
});
