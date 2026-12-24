import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { getRequestTools, setCSRFTokens } from '../src/api/client.ts';
import {
  formatJson,
  isCapabilityEnabled,
  isToolHistorySupported,
  toolDurationLabel,
  toolHistoryErrorMessage,
  toolOutputText,
  toolStatusLabel,
} from '../src/data/tools.ts';

const originalFetch = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = originalFetch;
  setCSRFTokens({ tenant: null, admin: null });
});

test('tool history capability must be explicitly declared', () => {
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: true } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: false } }), false);
  assert.equal(isToolHistorySupported({ features: {} }), false);
  assert.equal(isToolHistorySupported(null), false);
  assert.equal(isToolHistorySupported(undefined), false);

  // Contract channel strings that explicitly carry retained history.
  assert.equal(isCapabilityEnabled('history'), true);
  assert.equal(isCapabilityEnabled('live+history'), true);
  assert.equal(isCapabilityEnabled('live'), false);
  assert.equal(isCapabilityEnabled('none'), false);

  // Object descriptors: only explicit support counts; empty/unknown objects fail closed.
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { enabled: true } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { enabled: true, versions: ['v1'] } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { supported: true } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { available: true } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { versions: ['v1'] } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { status: 'supported' } } }), true);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { enabled: false } } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { enabled: false, versions: ['v1'] } } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { supported: false } } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { versions: [] } } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: { status: 'disabled' } } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: {} } }), false);
  assert.equal(isToolHistorySupported({ features: { toolCallHistory: null } }), false);
});

test('tool output formatting handles v1 text arrays and opaque shapes', () => {
  assert.equal(toolOutputText([{ type: 'text', text: 'line 1' }, { type: 'text', text: 'line 2' }]), 'line 1\nline 2');
  assert.equal(toolOutputText('plain'), 'plain');
  assert.equal(toolOutputText({ type: 'image' }), '{\n  "type": "image"\n}');
  assert.equal(toolOutputText(null), '');
  assert.equal(formatJson({ a: 1 }), '{\n  "a": 1\n}');
  assert.equal(toolStatusLabel('done'), '完成');
  assert.equal(toolStatusLabel('custom_status'), 'custom_status');
});

test('tool duration uses durationMs or falls back to timestamps', () => {
  assert.equal(toolDurationLabel({ callId: 'c', name: 'bash', status: 'done', durationMs: 1500 }), '1.5s');
  assert.equal(
    toolDurationLabel({ callId: 'c', name: 'bash', status: 'done', startedAt: 1000, endedAt: 1250 }),
    '250ms',
  );
  assert.equal(toolDurationLabel({ callId: 'c', name: 'bash', status: 'running' }), null);
});

test('tool history errors explain unsupported runtime without faking empty data', () => {
  assert.match(toolHistoryErrorMessage(503, 'tool history is unavailable'), /未提供工具历史/);
  assert.match(toolHistoryErrorMessage(409, 'actor harness does not match'), /harness/);
  assert.match(toolHistoryErrorMessage(404, 'request not found'), /无权访问/);
  assert.match(toolHistoryErrorMessage(500, 'boom'), /加载工具记录失败/);
});

test('getRequestTools GETs the real tools endpoint with tenant auth (no CSRF)', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const calls: { url: string; method: string; csrf: string | null; credentials?: RequestCredentials }[] = [];
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      url: typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
      method: (init?.method ?? 'GET').toUpperCase(),
      csrf: new Headers(init?.headers).get('x-csrf-token'),
      credentials: init?.credentials,
    });
    return new Response(
      JSON.stringify({ tools: [{ callId: 'c1', name: 'bash', status: 'done' }], nextCursor: 'next' }),
      { status: 200, headers: { 'content-type': 'application/json' } },
    );
  }) as typeof fetch;

  const result = await getRequestTools('r/1', { limit: 25, cursor: 'abc' });
  assert.equal(result.tools[0].name, 'bash');
  assert.equal(result.nextCursor, 'next');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].method, 'GET');
  assert.equal(calls[0].url, '/api/v1/requests/r%2F1/tools?limit=25&cursor=abc');
  assert.equal(calls[0].csrf, null);
  assert.equal(calls[0].credentials, 'include');
});
