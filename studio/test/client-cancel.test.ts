import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import {
  cancelRequest,
  getRequestCapabilities,
  setCSRFTokens,
  submitRequestInput,
} from '../src/api/client.ts';

const originalFetch = globalThis.fetch;

interface Captured {
  url: string;
  method: string;
  headers: Headers;
  body?: string;
  credentials?: RequestCredentials;
}

function stubFetch(responseBody: unknown, status = 202): { calls: Captured[]; fetchImpl: typeof fetch } {
  const calls: Captured[] = [];
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      url: typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
      method: (init?.method ?? 'GET').toUpperCase(),
      headers: new Headers(init?.headers),
      body: init?.body === undefined ? undefined : String(init.body),
      credentials: init?.credentials,
    });
    return new Response(JSON.stringify(responseBody), {
      status,
      headers: { 'content-type': 'application/json' },
    });
  }) as typeof fetch;
  return { calls, fetchImpl };
}

afterEach(() => {
  globalThis.fetch = originalFetch;
  setCSRFTokens({ tenant: null, admin: null });
});

test('cancelRequest POSTs to the cancel endpoint with tenant CSRF and credentials', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const { calls, fetchImpl } = stubFetch(
    { request: { id: 'r-1', status: 'admitted' }, cancel: { state: 'aborted' } },
    202,
  );
  globalThis.fetch = fetchImpl;

  const response = await cancelRequest('r-1');

  assert.equal(response.cancel.state, 'aborted');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].method, 'POST');
  assert.equal(calls[0].url, '/api/v1/requests/r-1/cancel');
  assert.equal(calls[0].credentials, 'include');
  assert.equal(calls[0].headers.get('x-csrf-token'), 'csrf-tenant');
  assert.deepEqual(JSON.parse(calls[0].body ?? '{}'), {});
});

test('cancelRequest sends optional reason and encodes the request id', async () => {
  const { calls, fetchImpl } = stubFetch(
    { request: { id: 'r/2', status: 'failed' }, cancel: { state: 'settled' } },
    200,
  );
  globalThis.fetch = fetchImpl;

  await cancelRequest('r/2', '用户停止');

  assert.equal(calls[0].url, '/api/v1/requests/r%2F2/cancel');
  assert.deepEqual(JSON.parse(calls[0].body ?? '{}'), { reason: '用户停止' });
});

test('submitRequestInput POSTs the strict /input body', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const { calls, fetchImpl } = stubFetch(
    { requestId: 'r-1', inputId: 'w-1', waitId: 'w-1', accepted: true, delivery: 'queued' },
    202,
  );
  globalThis.fetch = fetchImpl;

  const response = await submitRequestInput('r-1', {
    idempotencyKey: 'key-1',
    target: 'w-1',
    kind: 'approve',
    payload: {},
  });

  assert.equal(response.delivery, 'queued');
  assert.equal(calls[0].method, 'POST');
  assert.equal(calls[0].url, '/api/v1/requests/r-1/input');
  assert.equal(calls[0].headers.get('x-csrf-token'), 'csrf-tenant');
  assert.deepEqual(JSON.parse(calls[0].body ?? '{}'), {
    idempotencyKey: 'key-1',
    target: 'w-1',
    kind: 'approve',
    payload: {},
  });
});

test('getRequestCapabilities GETs the capabilities endpoint without CSRF', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const { calls, fetchImpl } = stubFetch(
    { capabilities: { protocolVersion: '2', features: { approvals: 'live+decisions' } } },
    200,
  );
  globalThis.fetch = fetchImpl;

  const response = await getRequestCapabilities('r-1');

  assert.equal(response.capabilities.features?.approvals, 'live+decisions');
  assert.equal(calls[0].method, 'GET');
  assert.equal(calls[0].url, '/api/v1/requests/r-1/capabilities');
  assert.equal(calls[0].headers.get('x-csrf-token'), null);
});
