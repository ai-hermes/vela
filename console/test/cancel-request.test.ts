import assert from 'node:assert/strict';
import test from 'node:test';
import { ApiError, cancelRequest, getRequestCapabilities, setCSRFTokens } from '../src/api/client.ts';
import type { CancelRequestResponse } from '../src/api/types.ts';

async function withFetchStub<T>(stub: typeof fetch, fn: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch;
  globalThis.fetch = stub;
  try {
    return await fn();
  } finally {
    globalThis.fetch = original;
  }
}

test('cancelRequest posts to the tenant cancel endpoint with CSRF and optional reason', async () => {
  const payload: CancelRequestResponse = {
    request: {
      id: 'req-1',
      tenantId: 'tenant-1',
      agentId: 'agent-1',
      harnessId: 'harness-1',
      requestId: 'request-1',
      aggregateId: 'default',
      promptHash: 'hash',
      promptPreview: 'hello',
      promptTruncated: false,
      status: 'admitted',
      actorSubmissionId: 41,
      createdAt: '2026-12-21T00:00:00Z',
      updatedAt: '2026-12-21T00:00:00Z',
    },
    cancel: { state: 'aborted' },
  };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(payload), {
      status: 202,
      headers: { 'Content-Type': 'application/json' },
    });
  };

  setCSRFTokens({ tenant: 'csrf-token-1' });
  try {
    const result = await withFetchStub(fakeFetch, async () => {
      const first = await cancelRequest('req/1');
      const second = await cancelRequest('req/1', 'user asked');
      return { first, second };
    });

    assert.deepEqual(result.first, payload);
    assert.deepEqual(result.second, payload);
    assert.equal(calls[0].url, '/api/v1/requests/req%2F1/cancel');
    assert.equal(calls[1].url, '/api/v1/requests/req%2F1/cancel');
    for (const call of calls) {
      assert.equal(call.init?.method, 'POST');
      assert.equal(call.init?.credentials, 'include');
      const headers = (call.init?.headers ?? {}) as Record<string, string>;
      assert.equal(headers.Authorization, undefined);
      assert.equal(headers['X-CSRF-Token'], 'csrf-token-1');
      assert.equal(headers.Accept, 'application/json');
      assert.equal(headers['Content-Type'], 'application/json');
    }
    assert.equal(calls[0].init?.body, '{}');
    assert.equal(calls[1].init?.body, JSON.stringify({ reason: 'user asked' }));
  } finally {
    setCSRFTokens({ tenant: null });
  }
});

test('getRequestCapabilities fetches the pinned Actor capabilities for capability-gated actions', async () => {
  const payload = {
    capabilities: {
      protocolVersion: '2',
      harness: 'pi-durable',
      features: { cancel: 'cooperative' },
    },
  };
  const calls: Array<{ url: string; init: RequestInit | undefined }> = [];
  const fakeFetch: typeof fetch = async (input, init) => {
    calls.push({ url: String(input), init });
    return new Response(JSON.stringify(payload), {
      status: 200,
      headers: { 'Content-Type': 'application/json' },
    });
  };
  const result = await withFetchStub(fakeFetch, () => getRequestCapabilities('req/1'));
  assert.deepEqual(result, payload);
  assert.equal(calls[0].url, '/api/v1/requests/req%2F1/capabilities');
  assert.equal(calls[0].init?.method, 'GET');
  assert.equal(calls[0].init?.credentials, 'include');
  const headers = (calls[0].init?.headers ?? {}) as Record<string, string>;
  assert.equal(headers.Authorization, undefined);
  assert.equal(headers['X-CSRF-Token'], undefined);
});

test('cancelRequest surfaces 409, 501 and 503 as ApiError with the server message', async () => {
  for (const [status, message] of [
    [409, 'request has not been submitted to an actor'],
    [501, 'cancel is not supported'],
    [503, 'cancel is unavailable'],
  ] as const) {
    const fakeFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ error: message }), {
        status,
        headers: { 'Content-Type': 'application/json' },
      });
    await assert.rejects(
      withFetchStub(fakeFetch, () => cancelRequest('req-1')),
      (error: unknown) => {
        assert.ok(error instanceof ApiError);
        assert.equal(error.status, status);
        assert.equal(error.message, message);
        return true;
      },
    );
  }
});
