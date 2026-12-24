import assert from 'node:assert/strict';
import { afterEach, test } from 'node:test';
import { setCSRFTokens } from '../src/api/client.ts';
import { studioApi } from '../src/api/studio.ts';

const originalFetch = globalThis.fetch;

interface Captured {
  url: string;
  method: string;
  headers: Headers;
  credentials?: RequestCredentials;
}

function stubFetch(responseBody: unknown, status = 200, init?: ResponseInit): { calls: Captured[]; fetchImpl: typeof fetch } {
  const calls: Captured[] = [];
  const fetchImpl = (async (input: RequestInfo | URL, requestInit?: RequestInit) => {
    calls.push({
      url: typeof input === 'string' ? input : input instanceof URL ? input.href : input.url,
      method: (requestInit?.method ?? 'GET').toUpperCase(),
      headers: new Headers(requestInit?.headers),
      credentials: requestInit?.credentials,
    });
    return new Response(JSON.stringify(responseBody), {
      status,
      headers: { 'content-type': 'application/json' },
      ...init,
    });
  }) as typeof fetch;
  return { calls, fetchImpl };
}

afterEach(() => {
  globalThis.fetch = originalFetch;
  setCSRFTokens({ tenant: null, admin: null });
});

test('BFF JSON writes send the tenant CSRF token and credentials', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const { calls, fetchImpl } = stubFetch({ task: { id: 'task-1' } });
  globalThis.fetch = fetchImpl;

  await studioApi.createTask({ name: 'daily', agentId: 'a-1', cron: '0 9 * * *', prompt: 'run' });
  await studioApi.patchTask('task-1', { status: 'paused' });
  await studioApi.deleteTask('task-1');
  await studioApi.runTask('task-1');

  assert.deepEqual(calls.map((call) => call.method), ['POST', 'PATCH', 'DELETE', 'POST']);
  for (const call of calls) {
    assert.equal(call.headers.get('x-csrf-token'), 'csrf-tenant', `${call.method} ${call.url}`);
    assert.equal(call.credentials, 'include');
  }
});

test('BFF artifact upload sends CSRF; reads do not', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const upload = stubFetch({ artifact: { id: 'art-1' }, ref: null }, 201);
  globalThis.fetch = upload.fetchImpl;

  const file = new File(['hello'], 'report.txt', { type: 'text/plain' });
  await studioApi.uploadArtifact(file);

  assert.equal(upload.calls.length, 1);
  assert.equal(upload.calls[0].method, 'POST');
  assert.equal(upload.calls[0].url, '/api/studio/artifacts?name=report.txt&mediaType=text%2Fplain');
  assert.equal(upload.calls[0].headers.get('x-csrf-token'), 'csrf-tenant');
  assert.equal(upload.calls[0].credentials, 'include');

  const list = stubFetch({ items: [], nextCursor: null });
  globalThis.fetch = list.fetchImpl;
  await studioApi.artifacts({ limit: 20 });
  assert.equal(list.calls[0].method, 'GET');
  assert.equal(list.calls[0].headers.get('x-csrf-token'), null);

  const download = stubFetch({});
  globalThis.fetch = (async (input: RequestInfo | URL, requestInit?: RequestInit) => {
    await download.fetchImpl(input, requestInit);
    return new Response(new Blob(['bytes']), {
      status: 200,
      headers: { 'content-type': 'application/octet-stream' },
    });
  }) as typeof fetch;
  await studioApi.downloadArtifact('art-1');
  assert.equal(download.calls[0].method, 'GET');
  assert.equal(download.calls[0].url, '/api/studio/artifacts/art-1/download');
  assert.equal(download.calls[0].headers.get('x-csrf-token'), null);
});

test('BFF artifact delete sends CSRF', async () => {
  setCSRFTokens({ tenant: 'csrf-tenant' });
  const { calls, fetchImpl } = stubFetch(undefined, 204);
  globalThis.fetch = fetchImpl;

  await studioApi.deleteArtifact('art-1');

  assert.equal(calls[0].method, 'DELETE');
  assert.equal(calls[0].headers.get('x-csrf-token'), 'csrf-tenant');
  assert.equal(calls[0].credentials, 'include');
});

test('BFF writes omit CSRF when no tenant token is cached', async () => {
  const { calls, fetchImpl } = stubFetch({ task: { id: 'task-1' } });
  globalThis.fetch = fetchImpl;

  await studioApi.runTask('task-1');

  assert.equal(calls[0].headers.has('x-csrf-token'), false);
});
