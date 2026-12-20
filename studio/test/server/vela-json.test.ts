import assert from 'node:assert/strict';
import { test } from 'node:test';
import { resolveTenant, velaJson, type VelaContext } from '../../server/vela.ts';

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json' } });

function recordingFetch(record: { auth: string | null; cookie: string | null; csrf: string | null }) {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const headers = new Headers(init?.headers);
    record.auth = headers.get('authorization');
    record.cookie = headers.get('cookie');
    record.csrf = headers.get('x-csrf-token');
    if (url.pathname === '/auth/session') {
      return json({ tenant: record.cookie ? { tenantId: 't-cookie', csrfToken: 'csrf-cookie' } : null });
    }
    return json({ ok: true });
  }) as typeof fetch;
}

test('velaJson prefers the server key by default', async () => {
  const record = { auth: null as string | null, cookie: null as string | null, csrf: null as string | null };
  const ctx: VelaContext = { base: 'http://vela.test', key: 'server-key', fetchImpl: recordingFetch(record) };
  await velaJson(ctx, { path: '/x', cookie: 'sess=1', csrfToken: 'csrf-1' });
  assert.equal(record.auth, 'Bearer server-key');
  assert.equal(record.cookie, null);
});

test('velaJson authMode cookie forces browser credentials even with a server key', async () => {
  const record = { auth: null as string | null, cookie: null as string | null, csrf: null as string | null };
  const ctx: VelaContext = { base: 'http://vela.test', key: 'server-key', fetchImpl: recordingFetch(record) };
  await velaJson(ctx, { path: '/x', cookie: 'sess=1', csrfToken: 'csrf-1', authMode: 'cookie' });
  assert.equal(record.auth, null);
  assert.equal(record.cookie, 'sess=1');
  assert.equal(record.csrf, 'csrf-1');
});

test('resolveTenant queries /auth/session with the cookie even when VELA_TENANT_KEY is configured', async () => {
  const calls: { path: string; auth: string | null; cookie: string | null }[] = [];
  const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    const headers = new Headers(init?.headers);
    calls.push({ path: url.pathname, auth: headers.get('authorization'), cookie: headers.get('cookie') });
    if (url.pathname === '/auth/session') {
      return json({ tenant: headers.get('cookie') ? { tenantId: 't-cookie', csrfToken: 'csrf-cookie' } : null });
    }
    return json({ ok: true });
  }) as typeof fetch;

  const tenant = await resolveTenant(
    { base: 'http://vela.test', key: 'server-key', fetchImpl },
    'vela_tenant_session=unique-cookie-authmode',
  );
  assert.deepEqual(tenant, { tenantId: 't-cookie', csrfToken: 'csrf-cookie' });
  assert.equal(calls[0]?.path, '/auth/session');
  assert.equal(calls[0]?.auth, null, 'must not use Authorization: Bearer for /auth/session');
  assert.equal(calls[0]?.cookie, 'vela_tenant_session=unique-cookie-authmode');
});

function sessionFetch(handler: (call: number) => Response): { impl: typeof fetch; calls: () => number } {
  let calls = 0;
  const impl = (async (input: RequestInfo | URL) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    if (url.pathname === '/auth/session') {
      calls += 1;
      return handler(calls);
    }
    return json({ ok: true });
  }) as typeof fetch;
  return { impl, calls: () => calls };
}

test('resolveTenant does not negative-cache a 429 and retries on the next request', async () => {
  const { impl, calls } = sessionFetch((call) =>
    call === 1
      ? json({ error: 'rate limit exceeded' }, 429)
      : json({ tenant: { tenantId: 't-retry-429', csrfToken: 'csrf-retry' } }),
  );
  const ctx: VelaContext = { base: 'http://vela.test', fetchImpl: impl };
  const cookie = 'vela_tenant_session=no-negative-cache-429';

  assert.equal(await resolveTenant(ctx, cookie), null, 'a 429 must resolve to null');
  assert.deepEqual(
    await resolveTenant(ctx, cookie),
    { tenantId: 't-retry-429', csrfToken: 'csrf-retry' },
    'the next request must retry instead of replaying the cached 429',
  );
  assert.equal(calls(), 2, 'both requests must reach /auth/session');
});

test('resolveTenant does not cache a 5xx response', async () => {
  const { impl, calls } = sessionFetch((call) =>
    call === 1
      ? json({ error: 'boom' }, 503)
      : json({ tenant: { tenantId: 't-retry-5xx', csrfToken: 'csrf-5xx' } }),
  );
  const ctx: VelaContext = { base: 'http://vela.test', fetchImpl: impl };
  const cookie = 'vela_tenant_session=no-negative-cache-5xx';

  assert.equal(await resolveTenant(ctx, cookie), null);
  assert.deepEqual(await resolveTenant(ctx, cookie), { tenantId: 't-retry-5xx', csrfToken: 'csrf-5xx' });
  assert.equal(calls(), 2);
});

test('resolveTenant does not cache a successful response without a tenant', async () => {
  const { impl, calls } = sessionFetch(() => json({ tenant: null }));
  const ctx: VelaContext = { base: 'http://vela.test', fetchImpl: impl };
  const cookie = 'vela_tenant_session=no-negative-cache-null';

  assert.equal(await resolveTenant(ctx, cookie), null);
  assert.equal(await resolveTenant(ctx, cookie), null);
  assert.equal(calls(), 2, 'a null tenant must not be cached');
});

test('resolveTenant does not cache a network failure', async () => {
  let calls = 0;
  const impl = (async (input: RequestInfo | URL) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);
    if (url.pathname === '/auth/session') {
      calls += 1;
      if (calls === 1) throw new TypeError('fetch failed');
      return json({ tenant: { tenantId: 't-after-network', csrfToken: 'csrf-net' } });
    }
    return json({ ok: true });
  }) as typeof fetch;
  const ctx: VelaContext = { base: 'http://vela.test', fetchImpl: impl };
  const cookie = 'vela_tenant_session=no-negative-cache-network';

  assert.equal(await resolveTenant(ctx, cookie), null);
  assert.deepEqual(await resolveTenant(ctx, cookie), { tenantId: 't-after-network', csrfToken: 'csrf-net' });
  assert.equal(calls, 2);
});

test('resolveTenant caches a resolved tenant for 5s', async () => {
  const { impl, calls } = sessionFetch(() => json({ tenant: { tenantId: 't-positive', csrfToken: 'csrf-positive' } }));
  const ctx: VelaContext = { base: 'http://vela.test', fetchImpl: impl };
  const cookie = 'vela_tenant_session=positive-cache';

  assert.deepEqual(await resolveTenant(ctx, cookie), { tenantId: 't-positive', csrfToken: 'csrf-positive' });
  assert.deepEqual(await resolveTenant(ctx, cookie), { tenantId: 't-positive', csrfToken: 'csrf-positive' });
  assert.equal(calls(), 1, 'a resolved tenant is cached for 5s');
});
