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
